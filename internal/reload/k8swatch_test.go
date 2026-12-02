package reload

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
