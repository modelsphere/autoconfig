// reload —— 一个极简的 sidecar 程序:watch 挂载的 ConfigMap 文件/目录,
// 变化就给同 pod 的主进程(nginx master / cache-aware-router)发 SIGHUP 优雅重载。
// 与 autoconfig controller 分离,单独的小二进制/镜像;靠 shareProcessNamespace 发信号。
//
// 文件监听模式(缺省,降级路径):
//
//	reload --watch /cfg --process cache-aware-router
//	reload --watch /watch --process "nginx: master"
//	reload --watch /watch --watch /keys --process "nginx: master"   # route confs + API-key Secret
//
// 直连集群监听模式(#92 主修复,秒级传播,与 --watch 互斥):
//
//	reload --k8s-namespace prod --k8s-configmap routes=/cfg/openresty \
//	        --k8s-configmap cart-workers=/cfg/cart --process cache-aware-router
//	# 经 informer 直连 API Server Watch 目标 ConfigMap,key 原子写入共享 emptyDir 后 SIGHUP。
//
// 一次性预热模式(跑 initContainer,主容器启动前把 emptyDir 预热好,消除启动竞态):
//
//	reload --seed-once --k8s-namespace prod --k8s-configmap cart-workers=/cfg/cart
package main

import (
	"flag"
	"log"
	"os"
	"strings"

	"autoconfig/internal/reload"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[reload] ")

	var watch multiFlag
	flag.Var(&watch, "watch", "file/dir to watch; repeat to watch several mounts (first one must be the route-conf dir, see reload.Run)")
	proc := flag.String("process", envOr("PS_PROCESS", ""), "process cmdline substring to SIGHUP")
	sockDir := flag.String("sock-dir", envOr("PS_SOCK_DIR", ""), "可选:reload 前清此目录里无 conf 引用的孤儿 *.sock(路径路由)")

	k8sNamespace := flag.String("k8s-namespace", envOr("POD_NAMESPACE", envOr("PS_K8S_NAMESPACE", "")), "k8s-watch 模式的目标命名空间(缺省取 POD_NAMESPACE 环境变量)")
	var k8sConfigmaps multiFlag
	flag.Var(&k8sConfigmaps, "k8s-configmap", "k8s-watch 模式:监听的 ConfigMap,格式 name=dir(key 落盘目录);可重复。与 --watch 互斥")
	seedOnce := flag.Bool("seed-once", false, "一次性模式:全量落盘目标 ConfigMap 后退出(跑 initContainer,消除主容器启动竞态)")
	kubeconfig := flag.String("kubeconfig", envOr("KUBECONFIG", ""), "可选:kubeconfig 路径(本地调试用;缺省走 in-cluster 配置)")
	flag.Parse()

	// PS_WATCH stays a single path: it predates multi-path support and every existing deployment
	// passes --watch anyway. An explicit --watch (even one) wins over the environment.
	if len(watch) == 0 {
		if v := os.Getenv("PS_WATCH"); v != "" {
			watch = append(watch, v)
		}
	}

	// 模式裁决:--seed-once > k8s-watch > fsnotify(缺省,向后兼容)。--watch 与 --k8s-configmap 互斥。
	switch {
	case *seedOnce:
		targets, err := reload.ParseK8sTargets(k8sConfigmaps)
		if err != nil {
			log.Fatalf("--seed-once: %v", err)
		}
		if *k8sNamespace == "" {
			log.Fatalf("seed-once mode needs --k8s-namespace (or POD_NAMESPACE env)")
		}
		if err := reload.SeedOnce(*k8sNamespace, targets, *kubeconfig); err != nil {
			log.Fatalf("seed failed: %v", err)
		}
		log.Printf("[reload] seed complete, exiting")
	case len(k8sConfigmaps) > 0:
		if len(watch) > 0 {
			log.Fatalf("--watch and --k8s-configmap are mutually exclusive: pick one mode")
		}
		if *k8sNamespace == "" {
			log.Fatalf("k8s-watch mode needs --k8s-namespace (or POD_NAMESPACE env)")
		}
		targets, err := reload.ParseK8sTargets(k8sConfigmaps)
		if err != nil {
			log.Fatalf("%v", err)
		}
		if err := reload.RunK8sWatch(*k8sNamespace, targets, *proc, *sockDir, *kubeconfig); err != nil {
			log.Fatalf("%v", err)
		}
	default:
		if err := reload.Run(watch, *proc, *sockDir); err != nil {
			log.Fatalf("%v", err)
		}
	}
}

// multiFlag collects a repeatable string flag, so `--watch a --watch b` yields both paths.
// Order matters: reload.Run treats the first path as the route-conf dir for the orphan-socket scan.
type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }

func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
