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
//
// 一致性模型（PR #26 评审后修订）：落盘单位从「单个 key」提升为「一整轮」。
// 每轮先在目标目录的兄弟暂存目录里构建完整快照，构建成功后经两次 rename 换位到线上目录
// （线上→备份、暂存→线上，kubelet ..data 模式）；构建中途失败的轮次完全不触碰线上目录。
// 两次 rename 之间线上目录短暂不存在，读者可能见到 ENOENT，但绝不会见到半新半旧混合态。
// manifest（written 集合）随快照一起持久化在线上目录的隐藏文件里，跨轮/跨进程（seed 与
// sidecar）共享。
package reload

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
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

// manifestFile 持久化 written 集合的隐藏文件名，与 key 同目录存放。
// ConfigMap key 允许 '.'（仅 ".." 前缀被保留），".autoconfig-written" 本身就是合法 key，
// 理论上可与 manifest 冲突（届时该 key 会被 manifest 覆盖）；实际配置 key 由运维选定，
// 取这个名字的概率可忽略，不做特殊处理。
const manifestFile = ".autoconfig-written"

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

// writeKeyFn 独立成 var 便于单测注入写失败（syncConfigMap 经它落盘单个 key）。
var writeKeyFn = atomicWriteKey

// loadWritten 从 dir 读回上一轮持久化的 written 集合（manifest）。
// 文件缺失（首次落盘/目录被清空）返回空集合，不视为错误。
func loadWritten(dir string) map[string]bool {
	written := map[string]bool{}
	b, err := os.ReadFile(filepath.Join(dir, manifestFile))
	if err != nil {
		return written
	}
	for _, line := range strings.Split(string(b), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			written[line] = true
		}
	}
	return written
}

// saveWritten 把 written 集合持久化到 dir（随快照交换落盘，见 syncConfigMap）。
func saveWritten(dir string, written map[string]bool) error {
	names := make([]string, 0, len(written))
	for k := range written {
		names = append(names, k)
	}
	sortStrings(names)
	return atomicWriteKey(dir, manifestFile, []byte(strings.Join(names, "\n")))
}

// sortStrings 简单升序排序，避免为一个小排序引入 sort 包依赖差异。
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// copyEntry 把一个文件或目录原样复制到 dst（保留权限位）。
// 复制而非 rename：失败轮次要能整目录丢弃重来，线上目录里的原文件必须原地不动。
func copyEntry(src, dst string) error {
	info, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		data, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, data, info.Mode().Perm())
	}
	if err := os.MkdirAll(dst, info.Mode().Perm()); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := copyEntry(filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

// syncConfigMap 把 CM 当前内容与落盘目录对齐（PR #26 评审后修订：整轮原子交换）。
//
// 流程：先在 tgt.Dir 的兄弟暂存目录里构建本轮完整快照——写/更新全部 key、按上一轮
// manifest 删掉「我们写过、本轮已从 CM 消失」的 key、写回新 manifest；全部成功后把
// 暂存目录 rename 成线上目录（旧目录先 rename 到备份位，交换成功后删除）。
// 构建中途失败的轮次完全不触碰线上目录：读者要么见上一轮完整快照，要么见本轮完整快照，
// 失败轮次留下的暂存目录由本函数清理。
// 目录里可能有别的挂载物/手工文件——交换前把它们复制进暂存目录（复制而非搬移，
// 线上原件在交换前始终原地不动），绝不动它们。
// written 由调用方持有并跨轮传递；nil 时从线上目录的 manifest 读回（SeedOnce 与
// sandbox 重建重跑的 init 容器靠它恢复上一轮集合，避免旧 manifest 被空集合覆盖）。
// 轮内变更先落在本地副本，交换成功后才提交回调用方的 map：失败轮的内存集合与线上
// manifest 保持一致，不会把已从 CM 消失的 key 留在内存里反复当外部文件搬运。
func syncConfigMap(cm *corev1.ConfigMap, tgt K8sTarget, written map[string]bool) (err error) {
	// 轮内工作集合：优先用调用方持有的 map 复制出本地副本，交换成功后再提交回去。
	var next map[string]bool
	if written == nil {
		next = loadWritten(tgt.Dir)
	} else {
		next = make(map[string]bool, len(written))
		for k, v := range written {
			next[k] = v
		}
	}

	// 暂存目录：与线上目录同父目录（保证同一文件系统，rename 原子）。
	staging := tgt.Dir + ".staging"
	backup := tgt.Dir + ".backup"
	defer func() {
		if err != nil {
			os.RemoveAll(staging) // 失败轮次：暂存目录里只有复制物与本轮半成品，整目录丢弃
		}
	}()
	if err = os.RemoveAll(staging); err != nil {
		return fmt.Errorf("clear staging %s: %w", staging, err)
	}
	if err = os.MkdirAll(staging, 0o755); err != nil {
		return fmt.Errorf("mkdir staging %s: %w", staging, err)
	}

	// 把线上目录里非我们管理的文件复制进暂存目录（保留挂载物/手工文件）。
	if entries, err := os.ReadDir(tgt.Dir); err == nil {
		for _, e := range entries {
			if e.Name() == manifestFile {
				continue // manifest 由本轮重建
			}
			if err := copyEntry(filepath.Join(tgt.Dir, e.Name()), filepath.Join(staging, e.Name())); err != nil {
				return fmt.Errorf("carry over %s: %w", e.Name(), err)
			}
		}
	}

	current := map[string]bool{}
	for key, data := range cm.Data {
		if err := writeKeyFn(staging, key, []byte(data)); err != nil {
			return fmt.Errorf("configmap %s key %s: %w", cm.Name, key, err)
		}
		current[key] = true
		next[key] = true
	}
	// 二进制 key（BinaryData）同样落盘，与 Data 同名冲突时 CM API 本身不允许，无需去重。
	for key, data := range cm.BinaryData {
		if err := writeKeyFn(staging, key, data); err != nil {
			return fmt.Errorf("configmap %s binary key %s: %w", cm.Name, key, err)
		}
		current[key] = true
		next[key] = true
	}
	for key := range next {
		if !current[key] {
			// 只删我们写过的：暂存目录里其余文件已原样搬入，不受影响。
			if err := os.Remove(filepath.Join(staging, key)); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("remove stale key %s in staging: %w", key, err)
			}
			delete(next, key)
		}
	}

	// 新 manifest 随快照一起落盘：交换成功后它就是下一轮的上一轮集合。
	if err := saveWritten(staging, next); err != nil {
		return fmt.Errorf("save manifest: %w", err)
	}

	// 原子交换：线上目录先让位到备份位，暂存目录顶上，随后清理备份。
	// 两个 rename 都在同一文件系统内；两步之间线上目录短暂不存在，读者可能见到
	// ENOENT，但绝不会见到半新半旧的混合目录。
	if err := os.MkdirAll(filepath.Dir(tgt.Dir), 0o755); err != nil {
		return fmt.Errorf("mkdir parent of %s: %w", tgt.Dir, err)
	}
	if err := os.RemoveAll(backup); err != nil {
		return fmt.Errorf("clear backup %s: %w", backup, err)
	}
	if err := os.Rename(tgt.Dir, backup); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("move live dir aside: %w", err)
		}
		// 线上目录不存在（首次落盘）：无需让位。
	}
	if err := os.Rename(staging, tgt.Dir); err != nil {
		// 交换失败：把备份搬回去，线上目录保持上一轮状态。
		if rb := os.Rename(backup, tgt.Dir); rb != nil {
			return fmt.Errorf("swap staging in (%v) and rollback also failed (%v)", err, rb)
		}
		return fmt.Errorf("swap staging in: %w", err)
	}
	os.RemoveAll(backup) // 交换成功,清理旧快照;失败只留垃圾,不影响正确性

	// 交换成功，把轮内集合提交回调用方持有的 map（失败轮在上面已提前返回，不动它）。
	if written != nil {
		for k := range written {
			delete(written, k)
		}
		for k, v := range next {
			written[k] = v
		}
	}
	return nil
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
// 的竞态。幂等：重复执行结果一致；written 为 nil 时从线上目录 manifest 恢复上一轮集合，
// sandbox 重建重跑 init 容器不会把旧 manifest 覆盖成空集合（PR #26 评审 Blocker 2 修复）。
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
		if err := syncConfigMap(cm, tgt, nil); err != nil {
			return err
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

	// informer 停机信号与退出等待（防抖回调也纳入等待，见 scheduleTrigger）。
	// 收尾纪律：先 close(informerStop) 再 informerWg.Wait()——先发停机信号再等退出，
	// 顺序反了会死锁（等待一个永远收不到停机信号的协程）。
	informerStop := make(chan struct{})
	var informerWg sync.WaitGroup // 等全部 informer 协程与未触发防抖回调真正退出

	var mu sync.Mutex
	var timer *time.Timer
	// stopPendingTimer 停掉未触发的防抖定时器并归还其计数（Add 与回调 Done 必须配平：
	// Stop 成功=回调永不执行，须由这里 Done；Stop 失败=回调已跑或正在跑，由回调 Done）。
	stopPendingTimer := func() {
		mu.Lock()
		defer mu.Unlock()
		if timer != nil && timer.Stop() {
			informerWg.Done()
		}
	}
	scheduleTrigger := func() {
		mu.Lock()
		defer mu.Unlock()
		if timer != nil && timer.Stop() {
			informerWg.Done() // 旧定时器未触发即被替换,归还其计数
		}
		// 定时器回调纳入 informerWg：停机等待会等未触发的防抖回调跑完，
		// 保证本函数返回后不再有回调读取注入点（signalFn 等）。
		informerWg.Add(1)
		timer = time.AfterFunc(debounceWindow, func() {
			defer informerWg.Done()
			signalFn(procMatch, sockDir, confDir)
		})
	}

	// 每个 target 一份跨轮 written 集合，syncConfigMap 靠它识别「我们写过、现已消失」的 key。
	// 启动时从线上目录 manifest 恢复（sandbox 重建后 emptyDir 存活、manifest 随快照持久化）。
	writtenByTarget := make([]map[string]bool, len(targets))
	for i := range writtenByTarget {
		writtenByTarget[i] = loadWritten(targets[i].Dir)
	}

	// 先启动全部 informer（PR #26 评审第3项修复）：单个 target 的 List/Watch 失败只影响
	// 它自己的 HasSynced，不再串行阻塞后续 target 的启动与首轮落盘。
	type targetSync struct {
		name     string
		informer cache.Controller
	}
	syncs := make([]targetSync, 0, len(targets))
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
				if err := syncConfigMap(cm, targets[i], writtenByTarget[i]); err != nil {
					log.Printf("[reload] k8s sync %s: %v", cm.Name, err)
				}
				scheduleTrigger()
			},
			UpdateFunc: func(_, newObj interface{}) {
				cm := newObj.(*corev1.ConfigMap)
				if cm.Name != tgt.Name {
					return
				}
				if err := syncConfigMap(cm, targets[i], writtenByTarget[i]); err != nil {
					log.Printf("[reload] k8s sync %s: %v", cm.Name, err)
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
				scheduleTrigger()
			},
		}, nil)
		informerWg.Add(1)
		go func() {
			defer informerWg.Done()
			informer.Run(informerStop)
		}()
		syncs = append(syncs, targetSync{name: tgt.Name, informer: informer})
		log.Printf("[reload] k8s-watch %s/%s -> %s", namespace, tgt.Name, tgt.Dir)
	}

	// 统一等待各自 HasSynced：某个 target 永不 sync 只阻塞它自己的等待，其余 target
	// 的 informer 已在跑、回调照常落盘。WaitForCacheSync 返回 false 仅发生在 stop 关闭时
	// （HasSynced 本身不报错），那是进程/测试的正常收尾，返回 nil 而非错误——否则收尾
	// 与「等待 HasSynced」赛跑，测试会偶发拿到假失败。
	for _, s := range syncs {
		if ok := cache.WaitForCacheSync(stop, s.informer.HasSynced); !ok {
			close(informerStop)  // 先发停机信号
			stopPendingTimer()   // 停掉未触发的防抖定时器并归还计数
			informerWg.Wait()    // 再等 informer 退净,返回后不再有回调触碰注入点
			return nil
		}
	}
	log.Printf("[reload] k8s-watch mode active (%d configmaps) -> SIGHUP process matching %q", len(targets), procMatch)

	<-stop // informer 在后台跑,阻塞至进程退出或测试收尾
	close(informerStop)
	stopPendingTimer()
	informerWg.Wait() // 等全部 informer 协程退出,返回后不再有任何回调触碰注入点
	return nil
}
