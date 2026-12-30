package controller

import (
	"context"
	"strings"
	"testing"

	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/sink"
)

// Who owns a rule on a route the gateway owns. Rules carry no author, only the route they bind
// to, so every one of these is a way to delete or replace somebody else's.

const (
	extRoute = "higress-system/platform-route-glm"
	extRef   = "platform-route-glm"
	ownRef   = "llm-route/llm-fleet-glm-5.3"
)

func withExtra(f *routingv1.ModelFleet, name, cfg string) *routingv1.ModelFleet {
	f.Spec.Gateway.ExtraPlugins = map[string]apiextensionsv1.JSON{name: {Raw: []byte(cfg)}}
	return f
}

// A passthrough entry that was refused was never written, so teardown must not "take it back".
func TestTeardownLeavesPluginsItWasRefused(t *testing.T) {
	f := withExtra(sharedGatewayFleet(extRoute), "key-auth", `{"allow":["x"]}`)
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"), streamGuardPlugin(),
		wasmPlugin("key-auth", routeRule(extRef)))...)
	reconcileFleet(t, r)
	wantRules(t, c, "higress-system", "ai-backend-router", extRef, 1) // the round did write

	if err := c.Delete(context.Background(), getFleet(t, c)); err != nil {
		t.Fatal(err)
	}
	reconcileFleet(t, r)
	wantRules(t, c, "higress-system", "ai-backend-router", extRef, 0)
	wantRules(t, c, "higress-system", "key-auth", extRef, 1)
}

// With key-auth ours, leaving the route would withdraw its allow-list and leave it live: open.
func TestExternalRouteRefusedWhereKeyAuthIsManaged(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Spec.Gateway.AuthConsumers = []string{"*"}
	f.Spec.Gateway.UpstreamAuthSecretRef = "none"
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"),
		wasmPlugin("key-auth", routeRule(extRef)))...)
	r.Plugins = PluginPolicy{}
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ResolveError", "not accepted on this install")
	wantRules(t, c, "higress-system", "key-auth", extRef, 1)
}

// Write access to ModelFleet somewhere is not permission to reroute every route on the gateway.
func TestExternalRouteNeedsItsOwnersConsent(t *testing.T) {
	own := platformIngress(extRoute, "llm-route/glm-5.3")
	own.Labels = map[string]string{"app.kubernetes.io/managed-by": "autoconfig"}
	for name, tc := range map[string]struct {
		ing *networkingv1.Ingress
		msg string
	}{
		"missing Ingress":    {platformIngress("elsewhere/other", ""), "no such Ingress"},
		"no annotation":      {platformIngress(extRoute, ""), allowedFleetAnnotation},
		"another fleet":      {platformIngress(extRoute, "team-b/other"), "team-b/other"},
		"our own Ingress":    {own, "publishes itself"},
		"rule shared by two": {platformIngress(extRoute, "llm-route/glm-5.3"), "already has a rule this fleet did not write"},
	} {
		t.Run(name, func(t *testing.T) {
			f := sharedGatewayFleet(extRoute)
			r, c := newFleetReconciler(t, readyRoutes(f, tc.ing, streamGuardPlugin(),
				wasmPlugin("ai-backend-router", routeRule(extRef, "other-route")))...)
			r.Plugins, _ = ParsePluginPolicy("ai-backend-router,ai-stream-guard", "none")
			reconcileFleet(t, r)
			cond := fleetCond(t, c, condGatewaySynced)
			if cond == nil || cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, tc.msg) {
				t.Errorf("GatewaySynced = %+v, want False mentioning %q", cond, tc.msg)
			}
			wantRules(t, c, "higress-system", "ai-backend-router", "other-route", 1)
		})
	}
}

// The annotation going missing keeps the model up; naming another fleet hands the route over.
func TestExternalRouteConsentWithdrawn(t *testing.T) {
	for allowed, want := range map[string]int{"": 1, "team-b/other": 0} {
		f := sharedGatewayFleet(extRoute)
		f.Status.AppliedExternalRoutes = applied("higress-system", extRef, "ai-backend-router")
		r, c := sharedGatewayReconciler(t, readyRoutes(f, platformIngress(extRoute, allowed),
			wasmPlugin("ai-backend-router", routeRule(extRef)), streamGuardPlugin())...)
		reconcileFleet(t, r)
		wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ExternalRouteError", "")
		wantRules(t, c, "higress-system", "ai-backend-router", extRef, want)
		if got := len(getFleet(t, c).Status.AppliedExternalRoutes); got != want {
			t.Errorf("allowed=%q: %d recorded route(s), want %d", allowed, got, want)
		}
	}
}

// A fleet refused on a route has nothing there, so deleting it must not take the holder's rules.
func TestDeletingARefusedFleetLeavesTheHoldersRules(t *testing.T) {
	r, c := sharedGatewayReconciler(t, deleting(sharedGatewayFleet(extRoute)),
		wasmPlugin("ai-backend-router", routeRule(extRef)), streamGuardPlugin())
	reconcileFleet(t, r)
	wantRules(t, c, "higress-system", "ai-backend-router", extRef, 1)
}

// Deleted before a repoint ever synced: the rules are where status says, not where spec does.
func TestDeletingAfterAnUnsyncedMoveCleansTheOldRoute(t *testing.T) {
	f := deleting(sharedGatewayFleet("higress-system/new"))
	f.Status.AppliedExternalRoutes = applied("higress-system", "old", "ai-backend-router")
	r, c := sharedGatewayReconciler(t, f, wasmPlugin("ai-backend-router", routeRule("old")), streamGuardPlugin())
	reconcileFleet(t, r)
	wantRules(t, c, "higress-system", "ai-backend-router", "old", 0)
}

// The same Ingress is spelled differently from another gateway namespace, so the old location
// has to be found by the spelling it was written with.
func TestGatewayNamespaceMoveCleansTheOldNamespace(t *testing.T) {
	f := sharedGatewayFleet("gw-a/route")
	f.Spec.Gateway.Namespace = "gw-b"
	f.Status.AppliedGatewayNamespace = "gw-a"
	f.Status.AppliedExternalRoutes = applied("gw-a", "route", "ai-backend-router")
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPluginIn("gw-a", "ai-backend-router", routeRule("route")),
		wasmPluginIn("gw-b", "ai-backend-router"))...)
	reconcileFleet(t, r)
	wantRules(t, c, "gw-a", "ai-backend-router", "route", 0)
	wantRules(t, c, "gw-b", "ai-backend-router", "gw-a/route", 1)
}

// A route changes hands when its owner says so, even while the leaving fleet keeps failing, and
// once the successor has it nobody deletes from under it.
func TestRouteHandoverIsNotFoughtOver(t *testing.T) {
	a := withExtra(sharedGatewayFleet("higress-system/route-2"), "model-router", `{"a":1}`) // refused: never syncs
	a.Status.AppliedExternalRoutes = applied("higress-system", "route-1", "ai-backend-router")
	b := sharedGatewayFleet("higress-system/route-1")
	b.Name, b.Spec.ModelName = "b", "b"
	r, c := sharedGatewayReconciler(t, readyRoutes(a, b, streamGuardPlugin(),
		platformIngress("higress-system/route-1", "llm-route/glm-5.3"),
		platformIngress("higress-system/route-2", "llm-route/glm-5.3"),
		wasmPlugin("ai-backend-router", routeRule("route-1")))...)
	reconcileB := func() {
		t.Helper()
		if _, err := r.Reconcile(context.Background(), ctrl.Request{
			NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: "b"}}); err != nil {
			t.Fatal(err)
		}
	}
	reconcileB()
	reconcileFleet(t, r)
	if holds := findExternalRoute(getFleet(t, c), "higress-system", "route-1"); holds == nil {
		t.Fatal("a failing round must not give up the old route")
	}

	allowFleet(t, c, "route-1", "llm-route/b")
	reconcileFleet(t, r) // still failing
	wantRules(t, c, "higress-system", "ai-backend-router", "route-1", 0)
	reconcileB()
	live := getFleet(t, c)
	live.Spec.Gateway.ExtraPlugins = nil
	update(t, c, live)
	reconcileFleet(t, r)
	wantRules(t, c, "higress-system", "ai-backend-router", "route-1", 1)
	wantRules(t, c, "higress-system", "ai-backend-router", "route-2", 1)
}

// A move that cannot finish leaves the model on the route it had.
func TestFailedMoveKeepsTheOwnIngress(t *testing.T) {
	own := ownIngress()
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute), own)...) // no ai-backend-router
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "PluginError", "ai-backend-router")
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "llm-fleet-glm-5.3"}, &ing); err != nil {
		t.Fatalf("the fleet's own Ingress was taken down with nothing to replace it: %v", err)
	}
}

// Rules on the fleet's own Ingress are ours whatever the install manages now, and ai-proxy's
// carries the upstream credential.
func TestMoveWithdrawsPluginsNoLongerManaged(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Status.AppliedExtraPlugins = []string{"ai-token-ratelimit"}
	f.Status.AppliedGatewayNamespace = gw // synced before this install was narrowed
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"), streamGuardPlugin(),
		wasmPlugin("ai-proxy", routeRule(ownRef), routeRule(extRef)),
		wasmPlugin("ai-token-ratelimit", routeRule(ownRef), routeRule(extRef)))...)
	reconcileFleet(t, r)
	for _, plugin := range []string{"ai-proxy", "ai-token-ratelimit"} {
		wantRules(t, c, "higress-system", plugin, ownRef, 0)
		wantRules(t, c, "higress-system", plugin, extRef, 1) // the platform's
	}
	if got := getFleet(t, c).Status.AppliedExtraPlugins; len(got) != 0 {
		t.Errorf("appliedExtraPlugins = %v, want none", got)
	}
}

// Overriding a guard this install manages is what overridable means; the allowance for plugins
// the controller does not know has no say in it.
func TestManagedOverridableIsNotSubjectToTheAllowance(t *testing.T) {
	f := withExtra(sharedGatewayFleet(extRoute), "ai-stream-guard", `{"detectors":[{"type":"repetition"}]}`)
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantCond(t, c, condStreamGuard, metav1.ConditionTrue, "ActiveFromExtraPlugins", "")
	wantRules(t, c, "higress-system", "ai-stream-guard", extRef, 1)
}

func TestGuardOverrideThatWasNotWrittenIsNotActive(t *testing.T) {
	f := withExtra(sharedGatewayFleet(extRoute), "ai-stream-guard", `{"detectors":[{"type":"repetition"}]}`)
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"))...) // guard not installed
	reconcileFleet(t, r)
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "OverrideNotWritten", "")
}

func TestGuardDisabledLeavesTheOwnersGuardRule(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Spec.Gateway.StreamGuard = &routingv1.StreamGuard{Disabled: true}
	guard := streamGuardPlugin()
	guard.Object["spec"].(map[string]any)["matchRules"] = []any{routeRule(extRef)}
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"), guard)...)
	reconcileFleet(t, r)
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "DisabledBySpec", "")
	wantRules(t, c, "higress-system", "ai-stream-guard", extRef, 1)
}

// With every member disabled the rules go, but the route is not ours to take down, and saying
// it answers 404 would send an operator home with traffic still flowing.
func TestAllDisabledOnAnExternalRouteSaysTheRouteIsLive(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	f := getFleet(t, c)
	for i := range f.Spec.Members {
		f.Spec.Members[i].Disabled = true
	}
	if err := c.Update(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "still live")
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "AllMembersDisabled", "")
	wantRules(t, c, "higress-system", "ai-backend-router", extRef, 0)
	wantRules(t, c, "higress-system", "ai-stream-guard", extRef, 0)
}

// Both reconcilers read the binding plan, and an accepted binding takes the consumer off the
// fleet's own name - so one that cannot be served has to be refused in the plan.
func TestBindingPlanRefusesWhatTheInstallCannotServe(t *testing.T) {
	noProxy, err := ParsePluginPolicy("ai-backend-router,key-auth", "none")
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		fleet  *routingv1.ModelFleet
		policy PluginPolicy
		reason string
	}{
		"external route":     {sharedGatewayFleet(extRoute), PluginPolicy{}, sink.BindingFleetExternalRoute},
		"ai-proxy unmanaged": {sharedGatewayFleet(""), noProxy, sink.BindingFleetNoModelMapping},
	} {
		t.Run(name, func(t *testing.T) {
			_, c := newFleetReconciler(t, tc.fleet, wasmPlugin("key-auth"), wasmPlugin("ai-proxy"),
				wasmPlugin(bindingPlugin), apiConsumer("tenant-a", modelBinding("my-alias", "glm-5.3")))
			plan, err := bindingPlan(context.Background(), c, "higress-system", tc.policy)
			if err != nil {
				t.Fatal(err)
			}
			v := plan.Verdicts["llm-route/tenant-a"]
			if len(v) != 1 || v[0].Accepted || v[0].Reason != tc.reason {
				t.Errorf("verdicts = %+v, want refused with %s", v, tc.reason)
			}
		})
	}
}
