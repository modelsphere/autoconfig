package controller

import (
	"context"
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
