package reload

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// ---- ParseK8sTargets ----

func TestParseK8sTargets(t *testing.T) {
	ts, err := ParseK8sTargets([]string{"routes=/cfg/openresty", "cart-workers=/cfg/cart"})
	if err != nil {
		t.Fatal(err)
	}
	if len(ts) != 2 || ts[0].Name != "routes" || ts[0].Dir != "/cfg/openresty" ||
		ts[1].Name != "cart-workers" || ts[1].Dir != "/cfg/cart" {
		t.Fatalf("unexpected targets: %+v", ts)
	}

	// 空 specs 报错
	if _, err := ParseK8sTargets(nil); err == nil {
		t.Error("empty specs should error")
	}
	// 缺 '=' 报错
	if _, err := ParseK8sTargets([]string{"routes"}); err == nil {
		t.Error("spec without = should error")
	}
	// 空名或空目录报错
	if _, err := ParseK8sTargets([]string{"=dir"}); err == nil {
		t.Error("empty name should error")
	}
	if _, err := ParseK8sTargets([]string{"name="}); err == nil {
		t.Error("empty dir should error")
	}
	// 重名报错
	if _, err := ParseK8sTargets([]string{"a=/x", "a=/y"}); err == nil {
		t.Error("duplicate name should error")
	}
}

// ---- atomicWriteKey ----

func TestAtomicWriteKey(t *testing.T) {
	dir := t.TempDir()
	if err := atomicWriteKey(dir, "a.conf", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(dir, "a.conf"))
	if string(got) != "v1" {
		t.Fatalf("got %q", got)
	}
	// 覆盖更新
	if err := atomicWriteKey(dir, "a.conf", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(filepath.Join(dir, "a.conf"))
	if string(got) != "v2" {
		t.Fatalf("got %q", got)
	}
	// 无残留临时文件
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("expected 1 file, got %d", len(entries))
	}
}

// ---- syncConfigMap:建/改/删 + 只删自己写过的 ----

func TestSyncConfigMapLifecycle(t *testing.T) {
	dir := t.TempDir()
	written := map[string]bool{}

	// 首轮:两个 key
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes"},
		Data: map[string]string{"a.conf": "A", "b.conf": "B"}}
	if err := syncConfigMap(cm, K8sTarget{Name: "routes", Dir: dir}, written); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a.conf")); err != nil {
		t.Fatal("a.conf missing")
	}

	// 目录里放一个非我们管理的文件,绝不能被误删
	if err := os.WriteFile(filepath.Join(dir, "manual.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 第二轮:a.conf 更新、b.conf 消失、新增 c.conf
	cm2 := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes"},
		Data: map[string]string{"a.conf": "A2", "c.conf": "C"}}
	if err := syncConfigMap(cm2, K8sTarget{Name: "routes", Dir: dir}, written); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(dir, "a.conf"))
	if string(got) != "A2" {
		t.Fatalf("a.conf = %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "b.conf")); !os.IsNotExist(err) {
		t.Fatal("b.conf should be removed")
	}
	if _, err := os.Stat(filepath.Join(dir, "c.conf")); err != nil {
		t.Fatal("c.conf missing")
	}
	if _, err := os.Stat(filepath.Join(dir, "manual.txt")); err != nil {
		t.Fatal("manual.txt must not be touched")
	}
}

// ---- Blocker 1:一轮中途失败,线上目录保持上一轮完整状态 ----
//
// 注入 writeKeyFn 让 b.conf 写失败:失败轮次不得触碰线上目录——a.conf 仍是旧值,
// b.conf/c.conf 仍是旧值,目录里也没有半截临时文件。修复采用「整轮先在兄弟暂存目录
// 构建好,再一次性 rename 原子交换」(kubelet ..data 模式),失败轮次只留暂存目录。
func TestSyncPersistentFailureNoSignal(t *testing.T) {
	dir := t.TempDir()

	// 首轮成功:三个 key 落盘
	cm1 := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes"},
		Data: map[string]string{"a.conf": "old", "b.conf": "old", "c.conf": "old"}}
	written := map[string]bool{}
	if err := syncConfigMap(cm1, K8sTarget{Name: "routes", Dir: dir}, written); err != nil {
		t.Fatal(err)
	}

	// 第二轮:写 b.conf 时注入失败
	origWrite := writeKeyFn
	defer func() { writeKeyFn = origWrite }()
	writeKeyFn = func(d, name string, data []byte) error {
		if name == "b.conf" {
			return fmt.Errorf("injected failure on the second key")
		}
		return atomicWriteKey(d, name, data)
	}

	cm2 := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes"},
		Data: map[string]string{"a.conf": "new", "b.conf": "new", "c.conf": "new"}}
	err := syncConfigMap(cm2, K8sTarget{Name: "routes", Dir: dir}, written)
	if err == nil {
		t.Fatal("expected injected failure to propagate")
	}

	// 线上目录保持上一轮完整状态:全部旧值,无混合
	for name, want := range map[string]string{"a.conf": "old", "b.conf": "old", "c.conf": "old"} {
		got, rerr := os.ReadFile(filepath.Join(dir, name))
		if rerr != nil || string(got) != want {
			t.Fatalf("%s = %q (err %v), want %q: failed round leaked into live dir", name, got, rerr, want)
		}
	}
	// 失败轮次不留半截临时文件（manifest 隐藏文件是第一轮的合法产物，不计入）
	entries, _ := os.ReadDir(dir)
	if len(entries) != 4 {
		t.Fatalf("live dir should hold exactly the 3 old keys + manifest, got %d entries", len(entries))
	}
	for _, e := range entries {
		if e.Name() != manifestFile && !strings.HasSuffix(e.Name(), ".conf") {
			t.Fatalf("unexpected leftover entry %q in live dir", e.Name())
		}
	}
}

// ---- Blocker 2:SeedOnce 不得覆盖既有 manifest(emptyDir 存活、sandbox 重建重跑 init) ----
//
// 上一轮 manifest 记了 {a,b};sandbox 重建后 init 容器重跑,本轮 CM 只有 {a}。
// 若用空 map 覆盖,b.conf 变孤儿;loadWritten 保留 manifest,b.conf 被正确清掉。
func TestSeedOncePreservesWrittenManifest(t *testing.T) {
	dir := t.TempDir()

	// 第一遍 seed:两个 key
	cmAB := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cart-workers", Namespace: "prod"},
		Data: map[string]string{"a.conf": "A", "b.conf": "B"}}
	client := k8sfake.NewSimpleClientset(cmAB)
	origClient := newK8sClient
	defer func() { newK8sClient = origClient }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }

	if err := SeedOnce("prod", []K8sTarget{{Name: "cart-workers", Dir: dir}}, ""); err != nil {
		t.Fatal(err)
	}

	// 模拟 sandbox 重建:emptyDir 存活(目录还在),CM 缩到只剩 a.conf,init 容器重跑
	if err := client.CoreV1().ConfigMaps("prod").Delete(context.TODO(), "cart-workers", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	cmA := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cart-workers", Namespace: "prod"},
		Data: map[string]string{"a.conf": "A"}}
	if _, err := client.CoreV1().ConfigMaps("prod").Create(context.TODO(), cmA, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := SeedOnce("prod", []K8sTarget{{Name: "cart-workers", Dir: dir}}, ""); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(dir, "b.conf")); !os.IsNotExist(err) {
		t.Fatal("b.conf orphaned: second seed overwrote the manifest instead of loading it")
	}
	if _, err := os.Stat(filepath.Join(dir, "a.conf")); err != nil {
		t.Fatal("a.conf missing after second seed")
	}
}

// ---- 阻塞级第3项:第一个 target 的 informer 同步失败不饿死后续 target ----
//
// 两个 target,第一个的 List 永远失败(其 informer 永不 HasSynced),第二个正常。
// 修复后:先启动全部 informer,再并行等待各自 HasSynced;第一个等待超时/失败只影响
// 第一个 target,第二个照常完成首轮落盘。
func TestFailingTargetDoesNotStarveLaterTargets(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	cmB := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cart-workers", Namespace: "prod"},
		Data: map[string]string{"config.yaml": "w1"}}

	client := k8sfake.NewSimpleClientset(cmB)
	// 第一个 target 的 List 永远失败 → 其 informer 永不 HasSynced
	client.PrependReactor("list", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		listAct := action.(k8stesting.ListAction)
		if listAct.GetListRestrictions().Fields.String() == "metadata.name=routes" {
			return true, nil, fmt.Errorf("injected: list for target A always fails")
		}
		return false, nil, nil
	})

	origClient, origSignal, origDebounce := newK8sClient, signalFn, debounceWindow
	defer func() { newK8sClient, signalFn, debounceWindow = origClient, origSignal, origDebounce }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }
	fired := make(chan struct{}, 16)
	signalFn = func(procMatch, sockDir, confDir string) { fired <- struct{}{} }
	debounceWindow = 50 * time.Millisecond

	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runK8sWatchOnce("prod", []K8sTarget{
			{Name: "routes", Dir: dirA},       // 同步永远失败
			{Name: "cart-workers", Dir: dirB}, // 必须照常工作
		}, "cache-aware-router", "", "", stop)
	}()

	// 第二个 target 的首轮落盘必须照常发生
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dirB, "config.yaml")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second target was starved by the first target's sync failure")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 收尾：先停掉后台 watch 协程再让 defer 恢复全局注入，
	// 否则残留 informer 协程与后续测试对 writeKeyFn/newK8sClient 的改写在 -race 下竞争。
	close(stop)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runK8sWatchOnce did not exit after stop")
	}
}

// ---- 第4项:收尾静默——runK8sWatchOnce 返回后不再有任何回调触碰注入点 ----
//
// 注入 signalFn 并让它阻塞:防抖定时器触发后回调持有 informerWg 计数不返回。
// 此时 close(stop),runK8sWatchOnce 必须先等在途回调退净(informerWg.Wait)才返回;
// 返回后注入点不得再被触碰,否则 -race 下与测试收尾对全局注入的恢复竞争。
// 生产代码无重试循环;本用例直接覆盖收尾路径(close(informerStop)→stopPendingTimer→
// informerWg.Wait)的两条退出路径之一(<-stop),HasSynced 失败路径由
// TestFailingTargetDoesNotStarveLaterTargets 覆盖。
func TestShutdownQuiescenceAfterStop(t *testing.T) {
	dir := t.TempDir()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes", Namespace: "prod"},
		Data: map[string]string{"a.conf": "v1"}}
	client := k8sfake.NewSimpleClientset(cm)

	origClient, origSignal, origDebounce := newK8sClient, signalFn, debounceWindow
	defer func() { newK8sClient, signalFn, debounceWindow = origClient, origSignal, origDebounce }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }

	var calls int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	signalFn = func(procMatch, sockDir, confDir string) {
		atomic.AddInt32(&calls, 1)
		entered <- struct{}{}
		<-release // 阻塞:模拟在途回调,持有 informerWg 计数
	}
	debounceWindow = 50 * time.Millisecond

	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runK8sWatchOnce("prod", []K8sTarget{{Name: "routes", Dir: dir}}, "cache-aware-router", "", "", stop)
	}()

	// 等首轮 sync 落盘
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "a.conf")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial sync did not write a.conf in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 等防抖定时器触发、signalFn 进入阻塞(在途回调已持有 WaitGroup 计数)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("debounced trigger never entered signalFn")
	}

	// 在途回调未返回时 close(stop):收尾必须等它退净才返回
	close(stop)
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runK8sWatchOnce: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runK8sWatchOnce did not exit after stop (in-flight callback not awaited)")
	}

	// 返回后注入点不得再被触碰:静置数个防抖窗口,计数不得增长
	time.Sleep(5 * debounceWindow)
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("signalFn touched after shutdown: %d calls, want exactly 1", got)
	}

	// informer 已停:更新 CM 不得再触发落盘或信号
	cm.Data["a.conf"] = "v2"
	if _, err := client.CoreV1().ConfigMaps("prod").Update(context.TODO(), cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * debounceWindow)
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("signalFn fired after shutdown on CM update: %d calls, want 1", got)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "a.conf")); err != nil || string(b) != "v1" {
		t.Fatalf("a.conf = %q (err %v) after shutdown: informer should be stopped", b, err)
	}
}

// ---- SeedOnce:fake clientset + 幂等 ----

func TestSeedOnceIdempotent(t *testing.T) {
	dir := t.TempDir()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cart-workers", Namespace: "prod"},
		Data: map[string]string{"config.yaml": "workers: 2"}}
	client := k8sfake.NewSimpleClientset(cm)

	orig := newK8sClient
	defer func() { newK8sClient = orig }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }

	targets := []K8sTarget{{Name: "cart-workers", Dir: dir}}
	if err := SeedOnce("prod", targets, ""); err != nil {
		t.Fatal(err)
	}
	got1, _ := os.ReadFile(filepath.Join(dir, "config.yaml"))

	// 第二遍:同内容重写,结果一致(幂等)
	if err := SeedOnce("prod", targets, ""); err != nil {
		t.Fatal(err)
	}
	got2, _ := os.ReadFile(filepath.Join(dir, "config.yaml"))
	if string(got1) != string(got2) || string(got1) != "workers: 2" {
		t.Fatalf("seed not idempotent: %q vs %q", got1, got2)
	}
}

// ---- 双目标变更合并为一次信号（共享防抖） ----

func TestK8sWatchDualTargetMerge(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	cmA := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes", Namespace: "prod"},
		Data: map[string]string{"a.conf": "v1"}}
	cmB := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cart-workers", Namespace: "prod"},
		Data: map[string]string{"config.yaml": "w1"}}
	client := k8sfake.NewSimpleClientset(cmA, cmB)

	origClient, origSignal, origDebounce := newK8sClient, signalFn, debounceWindow
	defer func() { newK8sClient, signalFn, debounceWindow = origClient, origSignal, origDebounce }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }

	fired := make(chan struct{}, 16)
	signalFn = func(procMatch, sockDir, confDir string) { fired <- struct{}{} }
	debounceWindow = 500 * time.Millisecond

	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runK8sWatchOnce("prod", []K8sTarget{
			{Name: "routes", Dir: dirA},
			{Name: "cart-workers", Dir: dirB},
		}, "cache-aware-router", "", "", stop)
	}()

	// 等两个目标首轮 sync 落盘
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, errA := os.Stat(filepath.Join(dirA, "a.conf"))
		_, errB := os.Stat(filepath.Join(dirB, "config.yaml"))
		if errA == nil && errB == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial sync did not write both targets in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 排掉首轮 sync 触发的全部信号：等一个完整防抖窗口让它们到齐,再清空通道
	time.Sleep(2 * debounceWindow)
	for {
		select {
		case <-fired:
		default:
			goto settled
		}
	}
settled:

	// 两个目标几乎同时变更 → 防抖窗口内合并为一次信号
	cmA.Data["a.conf"] = "v2"
	if _, err := client.CoreV1().ConfigMaps("prod").Update(context.TODO(), cmA, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	cmB.Data["config.yaml"] = "w2"
	if _, err := client.CoreV1().ConfigMaps("prod").Update(context.TODO(), cmB, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(5 * time.Second)
	for {
		bA, _ := os.ReadFile(filepath.Join(dirA, "a.conf"))
		bB, _ := os.ReadFile(filepath.Join(dirB, "config.yaml"))
		if string(bA) == "v2" && string(bB) == "w2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("dual-target update did not propagate in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 合并断言：落盘完成后一个完整防抖窗口内恰好一次信号
	time.Sleep(2 * debounceWindow)
	select {
	case <-fired: // 预期的一次
		select {
		case <-fired:
			t.Fatal("dual-target update produced more than one signal")
		default:
		}
	default:
		t.Fatal("dual-target update produced no signal")
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatalf("runK8sWatchOnce: %v", err)
	}
}

// ---- informer 回调 → 原子写 → 防抖触发链路(fake clientset + 真实 informer) ----

func TestK8sWatchChain(t *testing.T) {
	dir := t.TempDir()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "routes", Namespace: "prod"},
		Data: map[string]string{"a.conf": "v1"}}
	client := k8sfake.NewSimpleClientset(cm)

	origClient, origSignal, origDebounce := newK8sClient, signalFn, debounceWindow
	defer func() { newK8sClient, signalFn, debounceWindow = origClient, origSignal, origDebounce }()
	newK8sClient = func(string) (kubernetes.Interface, error) { return client, nil }

	fired := make(chan struct{}, 16)
	signalFn = func(procMatch, sockDir, confDir string) { fired <- struct{}{} }
	debounceWindow = 50 * time.Millisecond

	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		// RunK8sWatch 阻塞,这里只验证前半段;超时后由测试收尾
		err := runK8sWatchOnce("prod", []K8sTarget{{Name: "routes", Dir: dir}}, "cache-aware-router", "", "", stop)
		done <- err
	}()

	// 等 informer sync 完成(首轮 Add 落盘)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "a.conf")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("initial sync did not write a.conf in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// CM 更新 → 回调落盘新值 → 防抖后触发
	cm.Data["a.conf"] = "v2"
	if _, err := client.CoreV1().ConfigMaps("prod").Update(context.TODO(), cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(dir, "a.conf"))
		if err == nil && string(b) == "v2" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("update did not propagate in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("trigger never fired after update")
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatalf("runK8sWatchOnce: %v", err)
	}
}
