// autoconfig controller: watch ModelRoute (routing.modelsphere.dev/v1alpha1) → 发现后端 →
// 写 openresty peers / CART workers / monitor config。
// (reload sidecar 是独立程序,见 cmd/reload。)
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	slov1 "autoconfig/api/inference/v1alpha1"
	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/controller"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("[autoconfig] ")

	leaderElect := flag.Bool("leader-elect", true, "enable leader election (HA)")
	// Which gateway plugins this install owns. "all" (the default) is a gateway this
	// controller owns end to end. On a platform-owned Higress, name only what is ours:
	//   --managed-plugins=ai-backend-router,ai-stream-guard
	// Narrowing it also decides which controllers start at all - see pluginSweepWanted.
	managedPlugins := flag.String("managed-plugins", "all",
		"comma-separated gateway plugins this install writes rules for, or \"all\"")
	// What a ModelFleet may put in gateway.extraPlugins: "any" (the default), "none", or the
	// names this install permits. The gateway's other plugins belong to whoever installed it,
	// and on a shared gateway that decision is the operator's rather than each fleet's.
	extraPluginsAllowed := flag.String("extra-plugins-allowed", "any",
		"comma-separated plugin names a fleet may pass through in gateway.extraPlugins, or \"any\" / \"none\"")
	flag.Parse()

	plugins, err := controller.ParsePluginPolicy(*managedPlugins, *extraPluginsAllowed)
	if err != nil {
		// Refused at startup rather than at the first reconcile: a mistyped plugin name reads
		// as "do not manage" the plugin that was meant, and a controller that starts anyway
		// would act on it against every fleet it owns.
		log.Fatalf("controller: %v", err)
	}
	if err := runController(*leaderElect, plugins); err != nil {
		log.Fatalf("controller: %v", err)
	}
}

func runController(leaderElect bool, plugins controller.PluginPolicy) error {
	ctrl.SetLogger(zap.New(zap.UseDevMode(false)))

	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(routingv1.AddToScheme(scheme))
	// LLMSLORequirement 是别人的 CRD,我们只读(翻译成 openresty route conf 里的
	// ttft_metrics / tps_metrics,与 peers 走同一条 ConfigMap + reload 通道)。
	utilruntime.Must(slov1.AddToScheme(scheme))

	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	shutdownTimeout := 10 * time.Second
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
		// metrics server:controller-runtime 自带的 /metrics(reconcile 次数/耗时/错误、
		// workqueue 深度与未完成时长、client-go 对 apiserver 的请求、Go 运行时)。
		// 关键用途:workqueue_unfinished_work_seconds 持续上涨 = reconcile 卡死
		// (如 cart ConfigMap wedge)—— 这是 healthz.Ping 发现不了的,它只证明进程能应答。
		// 端口 8080 是 kubebuilder 惯例;本 pod 单容器、非 hostNetwork,不存在占用问题
		// (早先注释说的"避免端口占用"是 kubebuilder 老默认值撞车的历史问题)。
		Metrics: metricsserver.Options{BindAddress: ":8080"},
		// 健康探针端口:kubebuilder 默认 8081。之前没开,导致 Deployment 里连 liveness 都没法配 ——
		// 一旦 reconcile 卡死(如 cart ConfigMap wedge),进程活着但不干活,k8s 永远不会重启它。
		HealthProbeBindAddress:  ":8081",
		LeaderElection:          leaderElect,
		LeaderElectionID:        "autoconfig-controller.routing.modelsphere.dev",
		LeaderElectionNamespace: envOr("PS_NAMESPACE", ""), // 空 = in-cluster 自动推断
		GracefulShutdownTimeout: &shutdownTimeout,          // SIGTERM 后最多等 10s 收 runnable → pod 及时终止
	})
	if err != nil {
		return err
	}
	cs, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return err
	}
	if err := (&controller.ModelRouteReconciler{
		Client:    mgr.GetClient(),
		Clientset: cs,
		Scheme:    mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return err
	}
	// ModelFleet: aggregates several single-hardware ModelRoutes into one model behind one
	// gateway address. It only reads ModelRoute status, so the two reconcilers share nothing
	// but the API group.
	//
	// Registered only when its CRD is actually installed. `helm upgrade` does not apply
	// crds/, so upgrading an existing release without applying the ModelFleet CRD by hand
	// leaves the type missing - and watching a type that does not exist fails the manager,
	// which would take ModelRoute down with it. A cluster that never asked for ModelFleet
	// must not lose openresty peers, CART workers and monitor.conf over it.
	served, err := servedKinds(cs)
	if err != nil {
		return err
	}
	// A discovery failure for a group this project does not own must not stop this binary.
	// Returning the error aborted runController, so one flaky call crash-looped the pod and
	// took ModelRoute - openresty peers, CART workers, monitor.conf - down with it: the exact
	// outcome the gate and its test exist to prevent, reintroduced by the gate's own plumbing.
	// Failing closed means no watch, and the periodic sweep picks Higress up anyway.
	higressServed, err := kindServed(cs, wasmPluginGroupVersion, "WasmPlugin")
	if err != nil {
		log.Printf("could not ask whether %s is served (%v): skipping the key-auth watch. "+
			"The periodic gateway sweep still runs, so this self-corrects without a restart",
			wasmPluginGroupVersion, err)
		higressServed = false
	}
	if served["ModelFleet"] {
		if err := (&controller.ModelFleetReconciler{
			Client:    mgr.GetClient(),
			APIReader: mgr.GetAPIReader(),
			Scheme:    mgr.GetScheme(),
			// Bindings only where their CRD is served: watching an unserved kind blocks the
			// cache sync and would crash-loop this pod. And only where key-auth is ours:
			// a binding is an entry in that plugin's allow-list, so on a gateway whose
			// authentication belongs to somebody else there is nothing for one to write.
			ConsumersServed: served["APIConsumer"] && consumerControllersWanted(plugins),
			Plugins:         plugins,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
	} else {
		log.Print("ModelFleet CRD not installed: skipping that reconciler " +
			"(apply the chart's crds/ and restart to enable it)")
	}
	// APIConsumer: who may call the gateway, and with which keys. Gated on its own CRD for
	// the same reason - a cluster that only uses ModelRoute must not lose openresty peers
	// over a type it never asked for.
	if served["APIConsumer"] && consumerControllersWanted(plugins) {
		consumers := &controller.APIConsumerReconciler{
			Client:    mgr.GetClient(),
			APIReader: mgr.GetAPIReader(),
			Scheme:    mgr.GetScheme(),
		}
		if err := consumers.SetupWithManager(mgr); err != nil {
			return err
		}
		// ...and a watch on the gateways' key-auth plugin itself. The gateway chart no
		// longer renders defaultConfig.consumers, so this controller is the only thing that
		// can create it - and key_auth cannot parse a defaultConfig without it (FAIL_CLOSE:
		// the gateway refuses everything). A fresh install has zero APIConsumers, so the
		// APIConsumer watch would never fire; this one does, and the event also says which
		// namespace, so no default has to be configured or guessed.
		//
		// Gated on the WasmPlugin kind being served, for the reason spelled out above for
		// ModelFleet and with a worse blast radius: a For() watch builds its informer at
		// startup and blocks on the cache syncing, so on a cluster without Higress the
		// manager would exit when CacheSyncTimeout ran out and the pod would crash-loop,
		// taking ModelRoute - openresty peers, CART workers, monitor.conf - with it. Most
		// clusters are in exactly that state: enabled.higress is false by default, while
		// this release ships the APIConsumer CRD to all of them.
		// The sweep runs whatever discovery said. It is what makes the "autoconfig creates
		// the consumers key" contract hold on a cluster where the watch could not be
		// registered - a fresh install, where Higress's CRDs arrive after this process
		// started - and it needs no informer, so a missing kind costs one failed List.
		if err := mgr.Add(manager.RunnableFunc(consumers.StartGatewaySweep)); err != nil {
			return err
		}
		switch {
		case !keyAuthWatchWanted(higressServed):
			log.Print("Higress WasmPlugin CRD not installed: skipping the key-auth watch " +
				"(the periodic gateway sweep still runs, so a Higress installed later is " +
				"picked up within one resync without restarting this pod)")
		default:
			if err := (&controller.KeyAuthReconciler{APIConsumerReconciler: consumers}).
				SetupWithManager(mgr); err != nil {
				return err
			}
		}
		// Name routes of per-consumer bindings (APIConsumer.spec.models) need both kinds:
		// see nameRoutesWanted.
		if nameRoutesWanted(served) {
			if err := (&controller.ModelNameReconciler{
				Client:  mgr.GetClient(),
				Scheme:  mgr.GetScheme(),
				Plugins: plugins,
			}).SetupWithManager(mgr); err != nil {
				return err
			}
		}
	} else if !consumerControllersWanted(plugins) {
		// Name routes published before key-auth left the set.
		if err := (&controller.ModelNameReconciler{
			Client:       mgr.GetClient(),
			Scheme:       mgr.GetScheme(),
			WithdrawOnly: true,
		}).SetupWithManager(mgr); err != nil {
			return err
		}
		if served["APIConsumer"] {
			// Deletion only: consumers programmed before key-auth left the set still hold our
			// finalizer, and without this they never finish deleting and their keys keep working.
			if err := (&controller.APIConsumerReconciler{
				Client:     mgr.GetClient(),
				APIReader:  mgr.GetAPIReader(),
				Scheme:     mgr.GetScheme(),
				RevokeOnly: true,
			}).SetupWithManager(mgr); err != nil {
				return err
			}
		}
		// Deliberately off, so no watchdog: this install does not write key-auth at all, and
		// the CRD appearing later changes nothing about that. The watchdog below exists for
		// the opposite case - the kind is missing by accident - and restarting the pod when
		// the platform happens to install an APIConsumer CRD would be a restart for nothing.
		log.Print("key-auth is not in --managed-plugins: the APIConsumer reconciler only " +
			"revokes the keys of deleted consumers it programmed earlier, and name routes are only " +
			"taken down; skipping the gateway sweep and the key-auth watch. Caller authentication, its " +
			"consumers and the model-name routes belong to whoever owns this gateway")
	} else {
		// Skipped - and this one does NOT self-correct, which is why it gets a watchdog.
		//
		// The CRDs ship in the chart's crds/ directory, which `helm upgrade` does not touch,
		// so upgrading an existing release leaves APIConsumer unserved: this reconciler AND
		// the gateway sweep are both skipped, and nothing writes key-auth's
		// defaultConfig.consumers. Paired with the gateway chart that no longer renders that
		// field, parsePluginConfig fails and FAIL_CLOSE denies every caller on every route of
		// that gateway. Applying the CRD afterwards fixes nothing by itself, because this
		// decision was taken once at startup.
		//
		// So: watch for the kind appearing and exit when it does. Exiting is how a
		// leader-elected controller restarts, and a restart is what picks the CRD up.
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			t := time.NewTicker(time.Minute)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-t.C:
					if served, err := servedKinds(cs); err == nil && served["APIConsumer"] {
						log.Print("APIConsumer CRD has appeared: exiting so the restart picks " +
							"it up (nothing writes key-auth's consumers until it does)")
						return fmt.Errorf("APIConsumer CRD installed after startup: restarting")
					}
				}
			}
		})); err != nil {
			return err
		}
		log.Print("APIConsumer CRD not installed: skipping that reconciler " +
			"(apply the chart's crds/ and restart to enable it)")
	}
	// controller-runtime 自带的 ping 检查:进程存活即通过。
	// 注意它【不能】发现 reconcile 卡死 —— 要那个得看 metrics 的 workqueue_depth。
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}

	extra := ""
	for _, k := range []string{"ModelFleet", "APIConsumer"} {
		if served[k] {
			extra += " + " + k
		}
	}
	log.Printf("controller start: ModelRoute%s (routing.modelsphere.dev/v1alpha1)", extra)
	return mgr.Start(ctrl.SetupSignalHandler())
}

// servedKinds asks the API server which kinds of our group it serves. Discovery rather than
// a Get on each CRD object: it needs no apiextensions permission, and "is this kind served"
// is exactly the question. One call for every optional reconciler.
func servedKinds(cs kubernetes.Interface) (map[string]bool, error) {
	out := map[string]bool{}
	list, err := cs.Discovery().ServerResourcesForGroupVersion(routingv1.GroupVersion.String())
	if err != nil {
		if apierrors.IsNotFound(err) {
			return out, nil // the whole group is absent: ModelRoute's CRD is missing too
		}
		return nil, fmt.Errorf("discover %s: %w", routingv1.GroupVersion, err)
	}
	for _, r := range list.APIResources {
		out[r.Kind] = true
	}
	return out, nil
}

// keyAuthWatchWanted: may the key-auth watch be registered? Its own function because the
// consequence of getting it wrong is not local: that watch is a For(), so controller-runtime
// builds its informer at startup and waits for the cache to sync, and where the kind is not
// served the manager exits when CacheSyncTimeout runs out. The pod then crash-loops and takes
// ModelRoute with it on a cluster that only ever wanted ModelRoute.
func keyAuthWatchWanted(higressServed bool) bool { return higressServed }

// consumerControllersWanted: may the APIConsumer reconciler, the gateway sweep, the key-auth
// watch and the name-route reconciler run?
//
// All four exist to write one plugin - key-auth, and the model-name routes that depend on its
// consumers - so an install that does not manage it has nothing for them to do, and plenty
// for them to break: ourGateway() claims any unlabelled key-auth in the gateway namespace, so
// they would take over the consumer list of a gateway this install was told not to touch.
//
// It has to be decided HERE, at startup. Those controllers start as soon as the APIConsumer
// CRD is served, they read no ModelFleet field, and by the time any fleet exists they are
// already running - so no per-fleet setting can hold them back. Its own function, and its own
// test, for the same reason nameRoutesWanted is one.
func consumerControllersWanted(plugins controller.PluginPolicy) bool {
	return plugins.ManagesPlugin(pluginKeyAuth)
}

// pluginKeyAuth: the plugin all four consumer-side controllers exist to write. Named here as
// well as in the controller package so that this gate reads as what it is.
const pluginKeyAuth = "key-auth"

// nameRoutesWanted: may the name-route reconciler be registered? It watches both APIConsumer
// and ModelFleet, and a watch on a kind that is not served blocks the cache sync, so the
// manager exits and the pod crash-loops - taking ModelRoute with it. A cluster can serve
// ModelFleet without APIConsumer (CRDs applied from an older chart), which is the case this
// exists for. Its own function, and its own test, so that the condition cannot be lost by
// moving the call out of the block that happens to check the other kind.
func nameRoutesWanted(served map[string]bool) bool {
	return served["ModelFleet"] && served["APIConsumer"]
}

// kindServed: is one kind of some OTHER group served? Same question as servedKinds, asked of
// a group this project does not own, so a missing group is an answer rather than an error.
func kindServed(cs kubernetes.Interface, groupVersion, kind string) (bool, error) {
	list, err := cs.Discovery().ServerResourcesForGroupVersion(groupVersion)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("discover %s: %w", groupVersion, err)
	}
	for _, r := range list.APIResources {
		if r.Kind == kind {
			return true, nil
		}
	}
	return false, nil
}

// wasmPluginGroupVersion is Higress's, not ours.
const wasmPluginGroupVersion = "extensions.higress.io/v1alpha1"

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
