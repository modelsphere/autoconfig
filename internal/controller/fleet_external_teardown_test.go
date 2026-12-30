package controller

import (
	"context"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	routingv1 "autoconfig/api/v1alpha1"
)

// externalRoute on an install that manages key-auth is refused, and the fleet stays on its own
// route - so do its callers' bindings, and the gateway stays ours.
func TestRefusedExternalRouteKeepsBindings(t *testing.T) {
	f := fleetFixture()
	f.Spec.Gateway.ExternalRoute, f.Spec.Gateway.Namespace = extRoute, gw
	f.Spec.Gateway.UpstreamAuthSecretRef = "openresty-keys:gateway"
	f.Status.AppliedGatewayNamespace = gw
	_, c := newFleetReconciler(t, f, wasmPlugin("key-auth"), wasmPlugin("ai-proxy"), wasmPlugin(bindingPlugin),
		apiConsumer("tenant-a", modelBinding("my-alias", "glm-5.3")))
	plan, err := bindingPlan(context.Background(), c, gw, PluginPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	if v := plan.Verdicts["llm-route/tenant-a"]; len(v) != 1 || !v[0].Accepted {
		t.Errorf("verdicts = %+v, want the binding kept", v)
	}
	cr, _ := newConsumerReconciler(t, f)
	if used, err := cr.gatewayNamespacesInUse(context.Background()); err != nil || !used[gw] {
		t.Errorf("gateways in use = %v %v, want %s", used, err, gw)
	}
}

// The rule is gone whichever error the round then ends in.
func TestGuardIsNotActiveOnceReleased(t *testing.T) {
	for name, tc := range map[string]struct {
		edit   func(*routingv1.ModelFleet)
		reason string
	}{
		"no consent on the new route": {func(f *routingv1.ModelFleet) { f.Spec.Gateway.ExternalRoute = gw + "/bare" }, "ExternalRouteError"},
		"spec refused":                {func(f *routingv1.ModelFleet) { f.Spec.Gateway.Service = "llm-route/x:80" }, "ResolveError"},
	} {
		t.Run(name, func(t *testing.T) {
			r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute), platformIngress(gw+"/bare", ""),
				platformIngress(extRoute, "llm-route/glm-5.3"), wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
			reconcileFleet(t, r)
			wantCond(t, c, condStreamGuard, metav1.ConditionTrue, "Active", "")
			allowFleet(t, c, extRef, "team-b/other")
			f := getFleet(t, c)
			tc.edit(f)
			update(t, c, f)
			reconcileFleet(t, r)
			wantRules(t, c, gw, "ai-stream-guard", extRef, 0)
			wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "RouteNotHeld", "")
			wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, tc.reason, "were withdrawn first")
		})
	}
}

// ...but a failing round on a route that is still held leaves the condition alone.
func TestGuardStaysActiveWhileTheRouteIsHeld(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	f := getFleet(t, c)
	f.Spec.Gateway.Service = "llm-route/x:80"
	update(t, c, f)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ResolveError", "")
	wantCond(t, c, condStreamGuard, metav1.ConditionTrue, "Active", "")
}

func foreignIngress(name string) *networkingv1.Ingress {
	return &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "llm-route"}}
}

// Somebody else's Ingress that happens to have our name holds back only what is bound to it.
func TestForeignIngressDoesNotBlockTeardown(t *testing.T) {
	for name, guarded := range map[string]bool{"no rule of ours on it": false, "guarded by our rule": true} {
		t.Run(name, func(t *testing.T) {
			f := disableAll(sharedGatewayFleet(extRoute))
			f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
			rules := []any{routeRule(extRef)}
			if guarded {
				rules = append(rules, routeRule(ownRef))
			}
			r, c := sharedGatewayReconciler(t, readyRoutes(f, foreignIngress("llm-fleet-glm-5.3"),
				wasmPlugin("ai-backend-router", rules...), streamGuardPlugin())...)
			reconcileFleet(t, r)
			wantRules(t, c, gw, "ai-backend-router", extRef, 0)
			if guarded {
				wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", "not created by this controller")
				wantRules(t, c, gw, "ai-backend-router", ownRef, 1)
			} else {
				wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "")
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ownIngress()), &networkingv1.Ingress{}); err != nil {
				t.Errorf("somebody else's Ingress: %v", err)
			}
		})
	}
}

func TestForeignBoundIngressDoesNotKeepTheDirectRouteUp(t *testing.T) {
	f := deleting(fleetFixture())
	f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
	r, c := newFleetReconciler(t, f, ownIngress(), foreignIngress("llm-fleet-glm-5.3-bound"),
		wasmPlugin("ai-backend-router", routeRule(extRef)), keyAuthPlugin(nil, routeRule(ownRef+"-bound")))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}}); err == nil {
		t.Error("teardown finished with a rule still guarding somebody else's Ingress")
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ownIngress()), &networkingv1.Ingress{}); err == nil {
		t.Error("the direct route is still live")
	}
	wantRules(t, c, gw, "ai-backend-router", extRef, 0)
	wantRules(t, c, gw, "key-auth", ownRef+"-bound", 1)
}

// Taking a fleet offline leaves the rules of plugins this install never managed, and any rule
// that covers somebody else's route as well.
func TestTeardownLeavesTheOwnersRulesOnOurRoute(t *testing.T) {
	f := withExtra(disableAll(fleetFixture()), "ai-token-ratelimit", `{"a":1}`)
	f.Status.AppliedGatewayNamespace = gw
	f.Status.AppliedBuiltinPlugins = []string{"ai-backend-router", "key-auth"}
	r, c := newFleetReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router", routeRule(ownRef)),
		keyAuthPlugin(map[string]string{"ops": "sk"}, routeRule(ownRef, "edge/other")),
		wasmPlugin("ai-proxy", routeRule(ownRef)), wasmPlugin("ai-token-ratelimit", routeRule(ownRef)))...)
	r.Plugins, _ = ParsePluginPolicy("ai-backend-router,key-auth", "none")
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "")
	wantRules(t, c, gw, "ai-backend-router", ownRef, 0)
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
	wantRules(t, c, gw, "ai-token-ratelimit", ownRef, 1) // refused, so never ours
	wantRules(t, c, gw, "key-auth", "edge/other", 1)
}

// Once key-auth is not ours, a name route goes when the fleet behind it has left its bound
// route, and not before.
func TestNameRoutesAreWithdrawnOnceUnserved(t *testing.T) {
	r, c := newNameReconciler(t, twoTenants()...)
	reconcileNames(t, r)
	r.WithdrawOnly = true
	bound := foreignIngress("llm-fleet-qwen-slow-bound")
	if err := c.Create(context.Background(), bound); err != nil {
		t.Fatal(err)
	}
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); !ok {
		t.Fatal("a name route that still leads to a live fleet was taken down")
	}
	if err := c.Delete(context.Background(), bound); err != nil {
		t.Fatal(err)
	}
	reconcileNames(t, r)
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Error("the name route is still there")
	}
	for _, plugin := range []string{"key-auth", bindingPlugin} {
		wantRules(t, c, gw, plugin, nameRouteRef(gwNS, routeNS, "qwen"), 0)
	}
}

// brokenRules: a plugin whose rules cannot be read, so nothing can be withdrawn from it.
func brokenRules(name string) client.Object {
	p := wasmPlugin(name)
	p.Object["spec"].(map[string]any)["matchRules"] = "not a list"
	return p
}

// A handed-over route that cannot be cleaned up does not freeze the one the fleet is on now.
func TestFailedHandoverReleaseDoesNotFreezeTheFleet(t *testing.T) {
	const old = "team-b/old"
	for name, offline := range map[string]bool{"sync": false, "kill switch": true} {
		t.Run(name, func(t *testing.T) {
			f := sharedGatewayFleet(extRoute)
			if offline {
				f = disableAll(f)
			}
			f.Status.AppliedExternalRoutes = append(applied(gw, old, "ai-token-ratelimit"),
				applied(gw, extRef, "ai-backend-router")...)
			r, c := sharedGatewayReconciler(t, readyRoutes(f, platformIngress(old, "team-b/other"),
				wasmPlugin("ai-backend-router", routeRule(extRef)), streamGuardPlugin(),
				brokenRules("ai-token-ratelimit"))...)
			reconcileFleet(t, r)
			wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", old)
			if offline {
				wantRules(t, c, gw, "ai-backend-router", extRef, 0)
				return
			}
			for _, item := range getPluginIn(t, c, gw, "ai-backend-router") {
				if cfg, _ := item.(map[string]any)["config"].(map[string]any); len(cfg) < 2 {
					t.Errorf("the current route was not synced: %v", item)
				}
			}
		})
	}
}

// A fleet that never completed a sync before the record existed may still have left rules.
func TestNeverSyncedOldFleetIsCleanedUp(t *testing.T) {
	f := deleting(fleetFixture())
	setCond(&f.Status, condGatewaySynced, metav1.ConditionFalse, "PluginError", "from an older version", 1)
	r, c := sharedGatewayReconciler(t, f, wasmPlugin("ai-proxy", routeRule(ownRef)), wasmPlugin("ai-backend-router"))
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-proxy", ownRef, 0)
}

// ...while one this version has only ever failed on claims nothing it does not manage.
func TestFailingNewFleetClaimsOnlyManagedPlugins(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Spec.Gateway.Service = "llm-route/x:80" // refused before anything renders
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"), streamGuardPlugin(),
		wasmPlugin("ai-proxy", routeRule(ownRef)))...)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ResolveError", "")
	fleet := disableAll(getFleet(t, c))
	update(t, c, fleet)
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
}

// A rule the owner adds next to ours is theirs, whether we are staying or leaving.
func TestSecondRuleOnTheRouteIsNotDropped(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	p := streamGuardPlugin()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), p); err != nil {
		t.Fatal(err)
	}
	spec := p.Object["spec"].(map[string]any)
	spec["matchRules"] = append(spec["matchRules"].([]any), routeRule(extRef))
	update(t, c, p)
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-stream-guard", extRef, 2)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "PluginError", "has to remove the other")
	update(t, c, disableAll(getFleet(t, c)))
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-stream-guard", extRef, 2)
	wantRules(t, c, gw, "ai-backend-router", extRef, 0)
}

// The Ingress created last round may not be in the cache yet.
func TestTeardownDoesNotTrustTheCacheAboutItsIngress(t *testing.T) {
	f := deleting(fleetFixture())
	r, c := newFleetReconciler(t, f, ownIngress(), keyAuthPlugin(nil, routeRule(ownRef)))
	r.APIReader = c
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context,
		w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*networkingv1.Ingress); ok {
			return apierrors.NewNotFound(networkingv1.Resource("ingresses"), key.Name)
		}
		return w.Get(ctx, key, obj, opts...)
	}})
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}}); err != nil {
		t.Fatal(err)
	}
	err := c.Get(context.Background(), client.ObjectKeyFromObject(ownIngress()), &networkingv1.Ingress{})
	if err == nil {
		t.Error("the Ingress is still live")
	}
	wantRules(t, c, gw, "key-auth", ownRef, 1) // not before the Ingress is confirmed gone
}

// What was refused was never written, so a rule that turns up there later is the owner's.
func TestUnwrittenPluginsAreNotClaimed(t *testing.T) {
	for name, tc := range map[string]struct {
		plugin string
		edit   func(*routingv1.ModelFleet)
		fix    func(*routingv1.ModelFleet)
	}{
		"table does not render": {"ai-backend-router",
			func(f *routingv1.ModelFleet) { f.Spec.Members[0].Backend.ModelRouteRef = "not-there-yet" },
			func(f *routingv1.ModelFleet) { f.Spec.Members[0].Backend.ModelRouteRef = "glm-53-h100" }},
		"null passthrough": {"ai-token-ratelimit",
			func(f *routingv1.ModelFleet) { withExtra(f, "ai-token-ratelimit", "null") },
			func(f *routingv1.ModelFleet) { withExtra(f, "ai-token-ratelimit", `{"a":1}`) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := sharedGatewayFleet(extRoute)
			f.Spec.DefaultMember = f.Spec.Members[0].Name
			tc.edit(f)
			r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"),
				wasmPlugin("ai-token-ratelimit"), streamGuardPlugin())...)
			r.Plugins, _ = ParsePluginPolicy("ai-backend-router,ai-stream-guard", "ai-token-ratelimit")
			reconcileFleet(t, r)
			for _, a := range getFleet(t, c).Status.AppliedExternalRoutes {
				for _, p := range a.Plugins {
					if p == tc.plugin {
						t.Errorf("%s claimed without a rule", p)
					}
				}
			}
			p := wasmPlugin(tc.plugin)
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), p); err != nil {
				t.Fatal(err)
			}
			p.Object["spec"].(map[string]any)["matchRules"] = []any{routeRule(extRef)}
			update(t, c, p)
			fixed := getFleet(t, c)
			tc.fix(fixed)
			update(t, c, fixed)
			reconcileFleet(t, r)
			wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ExternalRouteError", "did not write in "+tc.plugin)
			if err := c.Delete(context.Background(), getFleet(t, c)); err != nil {
				t.Fatal(err)
			}
			reconcileFleet(t, r)
			wantRules(t, c, gw, tc.plugin, extRef, 1)
		})
	}
}

// Offline on somebody's route is not the same as being on one's own.
func TestOfflineExternalFleetClaimsNoGateway(t *testing.T) {
	f := disableAll(fleetFixture())
	f.Spec.Gateway.ExternalRoute, f.Spec.Gateway.Namespace = extRoute, gw
	r, c := newFleetReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"))...)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "")
	if !onExternalRoute(getFleet(t, c)) {
		t.Error("counted as publishing its own route")
	}
}

// The successor of a route is woken by the release, not by its own resync.
func TestReleaseWakesTheWaitingFleet(t *testing.T) {
	before, waiting, other := sharedGatewayFleet(extRoute), sharedGatewayFleet(extRoute), sharedGatewayFleet("team-b/x")
	waiting.Name, other.Name = "next", "elsewhere"
	before.Spec.Gateway.ExternalRoute = "team-b/y"
	before.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
	r, _ := newFleetReconciler(t, before, waiting, other)
	woken := func(after *routingv1.ModelFleet) []string {
		q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		defer q.ShutDown()
		r.wakeSuccessors(context.Background(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
		var out []string
		for q.Len() > 0 {
			req, _ := q.Get()
			out = append(out, req.Name)
		}
		return out
	}
	if got := woken(before.DeepCopy()); len(got) != 0 {
		t.Errorf("woken with nothing released: %v", got)
	}
	after := before.DeepCopy()
	after.Status.AppliedExternalRoutes = nil
	if got := woken(after); len(got) != 1 || got[0] != "next" {
		t.Errorf("woken = %v, want [next]", got)
	}
}

// The consumer's Secret says which keys are its; the record on key-auth, or its own status, says
// under which name to look.
func TestRevokeTakesOutOnlyItsOwnKeys(t *testing.T) {
	key, owner := any("Bearer sk-tenant-a"), any("Bearer owner")
	for name, tc := range map[string]struct {
		recorded, noSecret bool
		live, want         []any // credentials under the name; nil means no entry
		held               bool
	}{
		"its key":                          {false, false, []any{key}, nil, false},
		"its key and another":              {false, false, []any{key, owner}, []any{owner}, true},
		"not its key":                      {false, false, []any{owner}, []any{owner}, true},
		"no secret":                        {false, true, []any{key}, []any{key}, true},
		"recorded: its key":                {true, false, []any{key}, nil, false},
		"recorded: the owner added one":    {true, false, []any{key, owner}, []any{owner}, true},
		"recorded: the owner replaced it":  {true, false, []any{owner}, []any{owner}, true},
		"recorded: no secret to look into": {true, true, []any{key}, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			ka := wasmPlugin("key-auth")
			if tc.recorded {
				ka.SetAnnotations(map[string]string{managedConsumersAnnotation: "tenant-a"})
			}
			_ = unstructured.SetNestedSlice(ka.Object, []any{map[string]any{"name": "tenant-a", "credentials": tc.live}},
				"spec", "defaultConfig", "consumers")
			a := apiConsumer("tenant-a")
			controllerutil.AddFinalizer(a, consumerFinalizer)
			objs := []client.Object{a, ka}
			if !tc.noSecret {
				objs = append(objs, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace,
					Name: a.Spec.CredentialsSecretRef}, Data: map[string][]byte{"k": []byte("sk-tenant-a")}})
			}
			r, c := newConsumerReconciler(t, objs...)
			r.RevokeOnly = true
			if err := c.Delete(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
				t.Fatal(err)
			}
			if held := c.Get(context.Background(), client.ObjectKeyFromObject(a), a) == nil; held != tc.held {
				t.Errorf("object held = %v, want %v", held, tc.held)
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ka), ka); err != nil {
				t.Fatal(err)
			}
			live, _, _ := unstructured.NestedSlice(ka.Object, "spec", "defaultConfig", "consumers")
			var left []any
			for _, item := range live {
				left = item.(map[string]any)["credentials"].([]any)
			}
			if !reflect.DeepEqual(left, tc.want) {
				t.Errorf("credentials left = %v, want %v", left, tc.want)
			}
		})
	}
}

// A rotation that never reaches the gateway must not look applied; what deletion needs stays.
func TestUnmanagedConsumerIsNotProgrammed(t *testing.T) {
	a := apiConsumer("tenant-a")
	r, c := newConsumerReconciler(t, a, wasmPlugin("key-auth"))
	r.RevokeOnly = true
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
		t.Fatal(err)
	}
	st := consumerStatus(t, c, "tenant-a")
	if cond := meta.FindStatusCondition(st.Conditions, condProgrammed); cond == nil || cond.Reason != "NotManagedHere" ||
		cond.Status != metav1.ConditionFalse {
		t.Errorf("Programmed = %+v", cond)
	}
	if st.AppliedGatewayNamespace != gw || st.ConsumerName != "tenant-a" {
		t.Errorf("lost where it was programmed: %+v", st)
	}
}

// Once withdrawn, a rule in a plugin this install gave up is the new owner's, even while the
// fleet cannot sync for some other reason.
func TestGivenUpPluginIsWithdrawnOnce(t *testing.T) {
	f := withExtra(fleetFixture(), "not-allowed", `{"a":1}`)
	f.Spec.Gateway.UpstreamAuthSecretRef = ""
	f.Status.AppliedGatewayNamespace = gw
	r, c := newFleetReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops"}), wasmPlugin("ai-proxy", routeRule(ownRef)))...)
	r.Plugins, _ = ParsePluginPolicy("ai-backend-router,key-auth", "none")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "PluginError", "not-allowed")
	wantRules(t, c, gw, "ai-proxy", ownRef, 0)
	p := wasmPlugin("ai-proxy")
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), p); err != nil {
		t.Fatal(err)
	}
	p.Object["spec"].(map[string]any)["matchRules"] = []any{routeRule(ownRef)}
	update(t, c, p)
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
}

func TestStuckDeletionSaysWhy(t *testing.T) {
	f := deleting(sharedGatewayFleet(extRoute))
	f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
	r, c := sharedGatewayReconciler(t, f, wasmPlugin("ai-backend-router", routeRule(extRef), routeRule(extRef)))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}}); err == nil {
		t.Error("teardown finished with two rules nobody can tell apart")
	}
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", "has to remove the other")
}

// Two entries of one name: ours goes, wherever it is in the list.
func TestRevokeLooksAtEveryEntryOfTheName(t *testing.T) {
	ka := wasmPlugin("key-auth")
	ka.SetAnnotations(map[string]string{managedConsumersAnnotation: "tenant-a"})
	_ = unstructured.SetNestedSlice(ka.Object, []any{
		map[string]any{"name": "tenant-a", "credentials": []any{"Bearer owner"}},
		map[string]any{"name": "tenant-a", "credentials": []any{"Bearer sk-tenant-a"}},
	}, "spec", "defaultConfig", "consumers")
	a := apiConsumer("tenant-a")
	controllerutil.AddFinalizer(a, consumerFinalizer)
	r, c := newConsumerReconciler(t, a, ka, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace,
		Name: a.Spec.CredentialsSecretRef}, Data: map[string][]byte{"k": []byte("sk-tenant-a")}})
	r.RevokeOnly = true
	if err := c.Delete(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ka), ka); err != nil {
		t.Fatal(err)
	}
	live, _, _ := unstructured.NestedSlice(ka.Object, "spec", "defaultConfig", "consumers")
	want := []any{map[string]any{"name": "tenant-a", "credentials": []any{"Bearer owner"}}}
	if !reflect.DeepEqual(live, want) {
		t.Errorf("consumers = %v, want %v", live, want)
	}
	if m, _ := managedConsumerNames(ka); !m["tenant-a"] {
		t.Error("the record is gone while credentials are left to look at")
	}
}

// oldCRD: an API server whose ModelFleet schema has no status.appliedBuiltinPlugins. It counts the
// status writes.
func oldCRD(r *ModelFleetReconciler, c client.Client, writes *int) {
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch,
			opts ...client.SubResourcePatchOption) error {
			if f, ok := o.(*routingv1.ModelFleet); ok && len(f.Status.AppliedBuiltinPlugins) > 0 {
				f.Status.AppliedBuiltinPlugins = nil
				return nil
			}
			return cl.SubResource(sub).Patch(ctx, o, p, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, o client.Object,
			opts ...client.SubResourceUpdateOption) error {
			if f, ok := o.(*routingv1.ModelFleet); ok {
				f.Status.AppliedBuiltinPlugins = nil
				*writes++
			}
			return cl.SubResource(sub).Update(ctx, o, opts...)
		},
	})
}

func TestOldCRDDoesNotRewriteStatusEveryRound(t *testing.T) {
	r, c := newFleetReconciler(t, readyRoutes(fleetFixture(), wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops"}), wasmPlugin("ai-proxy"))...)
	writes := 0
	oldCRD(r, c, &writes)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	settled := writes
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	if writes != settled {
		t.Errorf("%d status writes in two rounds that changed nothing", writes-settled)
	}
}

func TestOldCRDLeavesTheOwnersRules(t *testing.T) {
	f := fleetFixture()
	f.Spec.Gateway.UpstreamAuthSecretRef = ""
	f.Status.AppliedGatewayNamespace = gw
	r, c := newFleetReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops"}), wasmPlugin("ai-proxy", routeRule(ownRef)))...)
	r.Plugins, _ = ParsePluginPolicy("ai-backend-router,key-auth", "none")
	writes := 0
	oldCRD(r, c, &writes)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "CRDOutdated", "apply --server-side")
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
	update(t, c, disableAll(getFleet(t, c)))
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "")
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
}

// A typo in the annotation is not a handover.
func TestMalformedConsentKeepsTheRules(t *testing.T) {
	for _, v := range []string{"glm-5.3", "llm-route/glm-5.3,llm-route/b", "llm-route/", "a/b/c"} {
		r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
			wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
		reconcileFleet(t, r)
		allowFleet(t, c, extRef, v)
		reconcileFleet(t, r)
		wantRules(t, c, gw, "ai-backend-router", extRef, 1)
		wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ExternalRouteError", "has to be one")
	}
}

// Our own Ingress taking its time does not keep rules on somebody else's route.
func TestSlowIngressDoesNotHoldExternalRoutes(t *testing.T) {
	for name, stop := range map[string]func(*routingv1.ModelFleet) *routingv1.ModelFleet{"offline": disableAll, "delete": deleting} {
		t.Run(name, func(t *testing.T) {
			f := stop(sharedGatewayFleet(extRoute))
			f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
			ing := ownIngress()
			ing.Finalizers = []string{"example.com/slow"}
			r, c := sharedGatewayReconciler(t, readyRoutes(f, ing,
				wasmPlugin("ai-backend-router", routeRule(extRef), routeRule(ownRef)), streamGuardPlugin())...)
			reconcileFleet(t, r)
			wantRules(t, c, gw, "ai-backend-router", extRef, 0)
			wantRules(t, c, gw, "ai-backend-router", ownRef, 1)
			wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "Withdrawing", "")
		})
	}
}

func TestRevokeKeepsAnEntryOfAnotherShape(t *testing.T) {
	ka := wasmPlugin("key-auth")
	entry := map[string]any{"name": "tenant-a", "credential": "Bearer owner"}
	_ = unstructured.SetNestedSlice(ka.Object, []any{entry}, "spec", "defaultConfig", "consumers")
	a := apiConsumer("tenant-a")
	controllerutil.AddFinalizer(a, consumerFinalizer)
	r, c := newConsumerReconciler(t, a, ka, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace,
		Name: a.Spec.CredentialsSecretRef}, Data: map[string][]byte{"k": []byte("sk-tenant-a")}})
	r.RevokeOnly = true
	if err := c.Delete(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ka), ka); err != nil {
		t.Fatal(err)
	}
	live, _, _ := unstructured.NestedSlice(ka.Object, "spec", "defaultConfig", "consumers")
	if !reflect.DeepEqual(live, []any{entry}) {
		t.Errorf("consumers = %v, want the owner's entry", live)
	}
}

// A new fleet is not published either until the CRD can store what it is about to write.
func TestOldCRDStopsANewFleetBeforeItWrites(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	writes := 0
	oldCRD(r, c, &writes)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "CRDOutdated", "")
	wantRules(t, c, gw, "ai-backend-router", extRef, 0)
}

// A guard rule the owner adds under a synced fleet must not stop its table from following the spec.
func TestOwnersLaterGuardDoesNotFreezeTheTable(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute), wasmPlugin("ai-backend-router"))...)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	if err := c.Create(context.Background(), guardWith(routeRule(extRef))); err != nil {
		t.Fatal(err)
	}
	table := func() any {
		p := wasmPlugin("ai-backend-router")
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), p); err != nil {
			t.Fatal(err)
		}
		rules, _, _ := unstructured.NestedSlice(p.Object, "spec", "matchRules")
		return rules
	}
	before, f := table(), getFleet(t, c)
	f.Spec.Members[0].Disabled = true
	update(t, c, f)
	reconcileFleet(t, r)
	if reflect.DeepEqual(before, table()) {
		t.Error("a drained member is still in the table")
	}
	wantRules(t, c, gw, "ai-stream-guard", extRef, 1)
}

// Past the deadline, too: the key left behind may be the leaked one.
func TestLeftoverKeysHoldTheConsumer(t *testing.T) {
	for name, tc := range map[string]struct{ recorded, held bool }{
		"on record as ours":  {true, true},
		"no longer recorded": {false, false},
	} {
		t.Run(name, func(t *testing.T) {
			ka := wasmPlugin("key-auth")
			if tc.recorded {
				ka.SetAnnotations(map[string]string{managedConsumersAnnotation: "tenant-a"})
			}
			_ = unstructured.SetNestedSlice(ka.Object, []any{map[string]any{"name": "tenant-a",
				"credentials": []any{"Bearer rotated-out"}}}, "spec", "defaultConfig", "consumers")
			a := apiConsumer("tenant-a")
			controllerutil.AddFinalizer(a, consumerFinalizer)
			a.DeletionTimestamp = &metav1.Time{Time: time.Now().Add(-2 * consumerRevokeDeadline)}
			r, c := newConsumerReconciler(t, a, ka, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace,
				Name: a.Spec.CredentialsSecretRef}, Data: map[string][]byte{"k": []byte("sk-tenant-a")}})
			r.RevokeOnly = true
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
				t.Fatal(err)
			}
			if held := c.Get(context.Background(), client.ObjectKeyFromObject(a), a) == nil; held != tc.held {
				t.Errorf("held = %v, want %v", held, tc.held)
			}
		})
	}
}

// Taking key-auth back finds the consumers as the narrowed install left them: still accepted.
func TestNarrowedConsumerKeepsItsBindings(t *testing.T) {
	a := apiConsumer("tenant-a")
	r, c := newConsumerReconciler(t, a, wasmPlugin("key-auth"))
	r.RevokeOnly = true
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(a)}); err != nil {
		t.Fatal(err)
	}
	a.Status = consumerStatus(t, c, "tenant-a")
	if !consumerProgrammed(a) {
		t.Error("a consumer whose key is still accepted counts as never programmed")
	}
	a.Status.ConsumerName = ""
	if consumerProgrammed(a) {
		t.Error("one that never was counts as programmed")
	}
}
