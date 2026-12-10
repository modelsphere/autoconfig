// k8swatch.go —— reload 边车的直连集群监听模式（#92 主修复）。
//
// 背景：fsnotify 模式盯的是 kubelet 投影卷，配置传播受 kubelet 同步周期（默认 60s，最坏 90s+）
// 拖累，滚动更新时 CART/OpenResty 拿着旧配置路由到已下线副本，出现 503 黑窗。
// 本模式用 client-go informer 直连 API Server Watch 目标 ConfigMap，变更秒级可达：
// 回调里把 CM 的 key 原子写入共享 emptyDir（临时文件 + rename，同文件系统保证原子），
// 防抖合并后复用 fsnotify 模式同一套 findPID + SIGHUP 逻辑（TriggerOnce）。
//
// 两种模式互斥、缺省行为不变：不传 --k8s-configmap 就走原 fsnotify 模式（降级路径保留）。
// 启动时序：CART 启动即读配置文件、缺失即退出（cache_aware_router/src/main.rs AppConfig::load
// 失败 exit(1)），故提供 --seed-once 一次性模式跑 initContainer，在主容器启动前完成首轮全量落盘；
// 常驻 sidecar 首次 informer sync 也会全量写一遍（幂等，rename 覆盖同内容无副作用）。
package reload

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

// K8sTarget 一个被监听的 ConfigMap 及其落盘目录（共享 emptyDir 下的子目录）。
type K8sTarget struct {
	Name string // ConfigMap 名
	Dir  string // key 落盘目录
}

// ParseK8sTargets 解析 `name=dir` 形式的重复旗标值。
// ConfigMap 名是 DNS-1123（小写字母数字'-”.'),不会含 '='，'=' 作分隔符安全。
func ParseK8sTargets(specs []string) ([]K8sTarget, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("k8s-watch mode needs at least one --k8s-configmap name=dir")
	}
	targets := make([]K8sTarget, 0, len(specs))
	seen := map[string]bool{}
	for _, s := range specs {
		name, dir, ok := strings.Cut(s, "=")
		if !ok || name == "" || dir == "" {
			return nil, fmt.Errorf("bad --k8s-configmap %q: want name=dir", s)
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate --k8s-configmap name %q", name)
		}
		seen[name] = true
		targets = append(targets, K8sTarget{Name: name, Dir: filepath.Clean(dir)})
	}
	return targets, nil
}

// atomicWriteKey 把一个 key 原子写入 dir：临时文件（同目录保证同文件系统）+ fsync + rename。
// rename 在 POSIX 语义下对读者原子——正在读旧内容的进程要么见旧文件要么见新文件，不会读到半截。
func atomicWriteKey(dir, name string, data []byte) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return fmt.Errorf("tempfile in %s: %w", dir, err)
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" { // rename 成功后置空,失败时清残留
			os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write %s: %w", tmpName, err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmpName, err)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return fmt.Errorf("chmod %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		return fmt.Errorf("rename -> %s: %w", filepath.Join(dir, name), err)
	}
	tmpName = "" // 已 rename,勿删
	return nil
}

// manifestName 记账文件：持久化 written 集合，进程重启后据此继续识别「我们写过」的 key。
// 以 ".." 开头确保永不与 ConfigMap key 撞名（CM key 不允许以 ".." 开头），也不是 .conf/.yaml，
// nginx/CART 不会把它当配置读。
const manifestName = "..autoconfig-written.json"

// loadWritten 从 manifest 重建 written 集合。文件缺失或损坏都按空集合处理：
// 宁可漏删（留下孤儿文件）也不误删（把别人的挂载物当自己写的清掉）。
func loadWritten(dir string) map[string]bool {
	written := map[string]bool{}
	data, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		return written // 首次运行或读不到：空集合
	}
	var keys []string
	if err := json.Unmarshal(data, &keys); err != nil {
		log.Printf("[reload] written manifest in %s unreadable, starting empty: %v", dir, err)
		return written
	}
	for _, k := range keys {
		written[k] = true
	}
	return written
}

// saveWritten 把 written 集合原子落盘（排序后 JSON 数组，复用 atomicWriteKey 的
// temp+fsync+rename，崩溃时要么旧账要么新账，不会半截）。
func saveWritten(dir string, written map[string]bool) error {
	keys := make([]string, 0, len(written))
	for k := range written {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	data, err := json.Marshal(keys)
	if err != nil {
		return fmt.Errorf("marshal written set: %w", err)
	}
	return atomicWriteKey(dir, manifestName, data)
}

// syncConfigMap 把 CM 当前内容与落盘目录对齐：写/更新全部 key，删掉「上一轮由我们写过、
// 本轮已从 CM 消失」的文件（模型删除后其 conf key 消失，文件不删则 nginx 继续路由到死模型）。
// 只删 written 集合内的文件——目录里可能有别的挂载物/手工文件，绝不动它们。
// written 由调用方持有并跨轮传递（幂等：同内容 rename 覆盖无副作用）。
// 常驻模式经 syncConfigMapWithRetry 调用本函数；written 集合由 manifest 持久化（loadWritten/saveWritten），
// 进程重启后删除记账不丢。
func syncConfigMap(cm *corev1.ConfigMap, tgt K8sTarget, written map[string]bool) error {
	if written == nil {
		written = map[string]bool{}
	}
	current := map[string]bool{}
	for key, data := range cm.Data {
		if err := writeKeyFn(tgt.Dir, key, []byte(data)); err != nil {
			return fmt.Errorf("configmap %s key %s: %w", cm.Name, key, err)
		}
		current[key] = true
		written[key] = true
	}
	// 二进制 key（BinaryData）同样落盘，与 Data 同名冲突时 CM API 本身不允许，无需去重。
	for key, data := range cm.BinaryData {
		if err := writeKeyFn(tgt.Dir, key, data); err != nil {
			return fmt.Errorf("configmap %s binary key %s: %w", cm.Name, key, err)
		}
		current[key] = true
		written[key] = true
	}
	for key := range written {
		if !current[key] {
			if err := os.Remove(filepath.Join(tgt.Dir, key)); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove stale key %s in %s: %w", key, tgt.Dir, err)
			}
			delete(written, key)
		}
	}
	return nil
}

// writeKeyFn / sleepFn 独立成 var 便于单测注入（失败注入、免真睡）。
var (
	writeKeyFn = atomicWriteKey
	sleepFn    = time.Sleep
)

// 同步重试退避：指数从 base 翻倍到 max 封顶。var 便于单测缩短。
var (
	syncRetryBase = 500 * time.Millisecond
	syncRetryMax  = 30 * time.Second
)

// syncConfigMapWithRetry 带退避地无限重试 syncConfigMap，直到完全成功才返回。
// 阻塞 informer 的事件处理协程是有意的：同一 CM 的事件被串行化，半更新的目录
// 绝不会被发布——成功之前不 saveWritten、不 scheduleTrigger，旧磁盘状态原样保留，
// nginx/CART 继续用上一份完整配置（fail-safe：宁可旧，不可半新）。
func syncConfigMapWithRetry(cm *corev1.ConfigMap, tgt K8sTarget, written map[string]bool) error {
	backoff := syncRetryBase
	for {
		err := syncConfigMap(cm, tgt, written)
		if err == nil {
			return nil
		}
		log.Printf("[reload] k8s sync %s failed, retrying in %s: %v", cm.Name, backoff, err)
		sleepFn(backoff)
		if backoff < syncRetryMax {
			backoff *= 2
			if backoff > syncRetryMax {
				backoff = syncRetryMax
			}
		}
	}
}

// newK8sClient 构造 clientset：kubeconfig 非空用它（本地调试），否则走 in-cluster 配置
// （sidecar/initContainer 的标准姿势，依赖 ServiceAccount token）。
// 独立成 var 便于单测注入 fake clientset。
var newK8sClient = func(kubeconfig string) (kubernetes.Interface, error) {
	var restCfg *rest.Config
	var err error
	if kubeconfig != "" {
		restCfg, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubeconfig %s: %w", kubeconfig, err)
		}
	} else {
		restCfg, err = rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("in-cluster config: %w (sidecar needs a ServiceAccount token; pass --kubeconfig for local dev)", err)
		}
	}
	return kubernetes.NewForConfig(restCfg)
}

// signalFn 与 debounceWindow 独立成 var 便于单测注入（不发真信号、缩短防抖窗口）。
var (
	signalFn       = TriggerOnce
	debounceWindow = 2 * time.Second
)

// SeedOnce 一次性模式：拉取全部目标 CM，全量落盘后返回（进程退出由调用方负责）。
// 跑在 initContainer 里，赶在主容器启动前把 emptyDir 预热好，消除「主容器先启动读不到配置」
// 的竞态。幂等：重复执行结果一致。
func SeedOnce(namespace string, targets []K8sTarget, kubeconfig string) error {
	client, err := newK8sClient(kubeconfig)
	if err != nil {
		return err
	}
	for _, tgt := range targets {
		cm, err := client.CoreV1().ConfigMaps(namespace).Get(context.TODO(), tgt.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get configmap %s/%s: %w", namespace, tgt.Name, err)
		}
		written := map[string]bool{}
		if err := syncConfigMap(cm, tgt, written); err != nil {
			return err
		}
		// 记账随首轮落盘持久化：sidecar 接手后（loadWritten）删除语义无缝衔接。
		if err := saveWritten(tgt.Dir, written); err != nil {
			return fmt.Errorf("save written manifest for %s: %w", tgt.Name, err)
		}
		log.Printf("[reload] seeded configmap %s -> %s (%d keys)", tgt.Name, tgt.Dir, len(cm.Data)+len(cm.BinaryData))
	}
	return nil
}

// RunK8sWatch 直连监听模式：每个目标 CM 一个 informer，变更回调里落盘 + 共享防抖（2 秒，
// 与 fsnotify 模式一致）后发信号。多目标变更合并为一次信号；单目标最坏传播=防抖窗口+
// 信号处理时间。阻塞运行。
func RunK8sWatch(namespace string, targets []K8sTarget, procMatch, sockDir, kubeconfig string) error {
	return runK8sWatchOnce(namespace, targets, procMatch, sockDir, kubeconfig, make(chan struct{}))
}

// runK8sWatchOnce RunK8sWatch 的可测内核：stop 关闭时干净退出（RunK8sWatch 传永不关闭的通道）。
func runK8sWatchOnce(namespace string, targets []K8sTarget, procMatch, sockDir, kubeconfig string, stop <-chan struct{}) error {
	if len(targets) == 0 || procMatch == "" {
		return fmt.Errorf("k8s-watch mode needs --k8s-configmap and --process")
	}
	client, err := newK8sClient(kubeconfig)
	if err != nil {
		return err
	}

	// confDir 约定与 fsnotify 模式一致：孤儿 socket 清理只扫第一个目标的目录（路由 conf 目录）。
	confDir := targets[0].Dir

	var mu sync.Mutex
	var timer *time.Timer
	scheduleTrigger := func() {
		mu.Lock()
		defer mu.Unlock()
		if timer != nil {
			timer.Stop()
		}
		timer = time.AfterFunc(debounceWindow, func() { signalFn(procMatch, sockDir, confDir) })
	}

	// 每个 target 一份跨轮 written 集合，syncConfigMap 靠它识别「我们写过、现已消失」的 key。
	// 集合从 manifest 重建：sidecar 原地重启（OOM/崩溃/滚动）后删除记账不丢，
	// 不会留下「上一世写过、这一世不敢删」的永久孤儿配置文件。
	writtenByTarget := make([]map[string]bool, len(targets))
	for i := range writtenByTarget {
		writtenByTarget[i] = loadWritten(targets[i].Dir)
	}

	informerStop := make(chan struct{})
	defer close(informerStop)
	for i, tgt := range targets {
		lw := &cache.ListWatch{
			ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
				options.FieldSelector = "metadata.name=" + tgt.Name
				return client.CoreV1().ConfigMaps(namespace).List(context.TODO(), options)
			},
			WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
				options.FieldSelector = "metadata.name=" + tgt.Name
				return client.CoreV1().ConfigMaps(namespace).Watch(context.TODO(), options)
			},
		}
		_, informer := cache.NewIndexerInformer(lw, &corev1.ConfigMap{}, 0, cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj interface{}) {
				cm := obj.(*corev1.ConfigMap)
				if cm.Name != tgt.Name { // 双保险:field selector 由 API Server 过滤,本地/测试环境可能不生效
					return
				}
				// 完全成功才记账+发信号：半更新目录绝不发布给 nginx/CART（见 syncConfigMapWithRetry）。
				if err := syncConfigMapWithRetry(cm, targets[i], writtenByTarget[i]); err != nil {
					return // 不可达：WithRetry 无限重试
				}
				if err := saveWritten(targets[i].Dir, writtenByTarget[i]); err != nil {
					// 配置文件本身已落盘成功，记账失败只影响下次重启后的删除语义，不该拦住信号。
					log.Printf("[reload] k8s save written manifest %s: %v", targets[i].Name, err)
				}
				scheduleTrigger()
			},
			UpdateFunc: func(_, newObj interface{}) {
				cm := newObj.(*corev1.ConfigMap)
				if cm.Name != tgt.Name {
					return
				}
				if err := syncConfigMapWithRetry(cm, targets[i], writtenByTarget[i]); err != nil {
					return // 不可达：WithRetry 无限重试
				}
				if err := saveWritten(targets[i].Dir, writtenByTarget[i]); err != nil {
					log.Printf("[reload] k8s save written manifest %s: %v", targets[i].Name, err)
				}
				scheduleTrigger()
			},
			DeleteFunc: func(obj interface{}) {
				// CM 被删：清掉我们写过的全部文件，并照常发信号让主进程感知配置消失。
				for key := range writtenByTarget[i] {
					if err := os.Remove(filepath.Join(targets[i].Dir, key)); err != nil && !os.IsNotExist(err) {
						log.Printf("[reload] k8s delete %s key %s: %v", targets[i].Name, key, err)
					}
				}
				writtenByTarget[i] = map[string]bool{}
				if err := saveWritten(targets[i].Dir, writtenByTarget[i]); err != nil {
					log.Printf("[reload] k8s save written manifest %s: %v", targets[i].Name, err)
				}
				scheduleTrigger()
			},
		}, nil)
		go informer.Run(informerStop)
		if ok := cache.WaitForCacheSync(informerStop, informer.HasSynced); !ok {
			return fmt.Errorf("informer for configmap %s failed to sync", tgt.Name)
		}
		log.Printf("[reload] k8s-watch %s/%s -> %s", namespace, tgt.Name, tgt.Dir)
	}
	log.Printf("[reload] k8s-watch mode active (%d configmaps) -> SIGHUP process matching %q", len(targets), procMatch)

	<-stop // informer 在后台跑,阻塞至进程退出或测试收尾
	return nil
}
