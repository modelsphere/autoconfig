package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	routingv1 "autoconfig/api/v1alpha1"
)

const gw = "higress-system"

// ownIngress: the fixture fleet's Ingress, as this controller leaves it.
func ownIngress() *networkingv1.Ingress {
	return &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{
		Name: "llm-fleet-glm-5.3", Namespace: "llm-route",
		Labels: map[string]string{"app.kubernetes.io/managed-by": "autoconfig"}}}
}

func update(t *testing.T, c client.Client, o client.Object) {
	t.Helper()
	if err := c.Update(context.Background(), o); err != nil {
		t.Fatal(err)
	}
}

func allowFleet(t *testing.T, c client.Client, route, fleet string) {
	t.Helper()
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: gw, Name: route}, &ing); err != nil {
		t.Fatal(err)
	}
	ing.Annotations = map[string]string{allowedFleetAnnotation: fleet}
	update(t, c, &ing)
}

func reconcileNamed(t *testing.T, r *ModelFleetReconciler, name string) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: name}}); err != nil {
		t.Fatal(err)
	}
}

func disableAll(f *routingv1.ModelFleet) *routingv1.ModelFleet {
	for i := range f.Spec.Members {
		f.Spec.Members[i].Disabled = true
	}
	return f
}

// guardWith: the guard plugin with its detectors, already carrying these rules.
func guardWith(rules ...any) *unstructured.Unstructured {
	g := streamGuardPlugin()
	g.Object["spec"].(map[string]any)["matchRules"] = rules
	return g
}

// The owner's guard rule is left alone, and so still there after the fleet is gone; the fleet
// does without its own and is served. Without detectors the controller withdraws rather than writes, which must
// not reach it either.
func TestOwnersExistingRuleSurvives(t *testing.T) {
	for name, guard := range map[string]*unstructured.Unstructured{
		"usable":       guardWith(routeRule(extRef)),
		"no detectors": wasmPlugin("ai-stream-guard", routeRule(extRef)),
	} {
		t.Run(name, func(t *testing.T) {
			r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
				wasmPlugin("ai-backend-router"), guard)...)
			reconcileFleet(t, r)
			wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "not written: ai-stream-guard")
			wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "OwnersRule", "")
			wantRules(t, c, gw, "ai-backend-router", extRef, 1)

			if err := c.Delete(context.Background(), getFleet(t, c)); err != nil {
				t.Fatal(err)
			}
			reconcileFleet(t, r)
			wantRules(t, c, gw, "ai-stream-guard", extRef, 1)
		})
	}
}

// A plugin nothing could be written to is not claimed, so a rule its owner adds later is theirs.
func TestUnwritablePluginIsNotClaimed(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), wasmPlugin("ai-stream-guard"))...)
	reconcileFleet(t, r)
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "NoDetectors", "")
	if got := getFleet(t, c).Status.AppliedExternalRoutes; len(got) != 1 || !slices.Equal(got[0].Plugins, []string{"ai-backend-router"}) {
		t.Fatalf("recorded %+v, want ai-backend-router alone", got)
	}
}

// ...while a rule of ours goes when the detectors do, and the claim with it.
func TestGuardLosingItsDetectorsIsWithdrawn(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router", "ai-stream-guard")
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router", routeRule(extRef)),
		wasmPlugin("ai-stream-guard", routeRule(extRef)))...)
	reconcileFleet(t, r)
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "NoDetectors", "")
	wantRules(t, c, gw, "ai-stream-guard", extRef, 0)
	if holdsRule(&fleetRender{fleet: getFleet(t, c), ingressRef: extRef}, "ai-stream-guard") {
		t.Error("still claims a rule it withdrew")
	}
}

func TestRefusedAttachRemembersThePassthroughRules(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	f.Status.AppliedExtraPlugins = []string{"ai-token-ratelimit"}
	r, c := sharedGatewayReconciler(t, readyRoutes(f, platformIngress(extRoute, ""),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(), wasmPlugin("ai-token-ratelimit", routeRule(ownRef)))...)
	reconcileFleet(t, r)
	allowFleet(t, c, extRef, "llm-route/glm-5.3")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantRules(t, c, gw, "ai-token-ratelimit", ownRef, 0)
}

func TestFleetsCanSwapRoutes(t *testing.T) {
	a, b := sharedGatewayFleet(gw+"/route-2"), sharedGatewayFleet(gw+"/route-1")
	a.Status.AppliedExternalRoutes = applied(gw, "route-1", "ai-backend-router")
	b.Name, b.Spec.ModelName = "b", "b"
	b.Status.AppliedExternalRoutes = applied(gw, "route-2", "ai-backend-router")
	r, c := sharedGatewayReconciler(t, readyRoutes(a, b, streamGuardPlugin(),
		wasmPlugin("ai-backend-router", routeRule("route-1"), routeRule("route-2")))...)
	for range 2 {
		reconcileFleet(t, r)
		reconcileNamed(t, r, "b")
	}
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	if findExternalRoute(getFleet(t, c), gw, "route-2") == nil {
		t.Error("the fleet did not get the route it was given")
	}
	wantRules(t, c, gw, "ai-backend-router", "route-1", 1)
	wantRules(t, c, gw, "ai-backend-router", "route-2", 1)
}

func TestHandoverSaysTheGuardIsOff(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	wantCond(t, c, condStreamGuard, metav1.ConditionTrue, "Active", "")
	allowFleet(t, c, extRef, "team-b/other")
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-stream-guard", extRef, 0)
	wantCond(t, c, condStreamGuard, metav1.ConditionFalse, "RouteNotHeld", "")
}

// A plugin the install stops managing takes its rule - ai-proxy's holds the upstream key - off
// the fleet's own route once. What appears there afterwards is its new owner's.
func TestNarrowingWithdrawsWhatWasManaged(t *testing.T) {
	r, c := newFleetReconciler(t, readyRoutes(fleetFixture(), wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk"}), wasmPlugin("ai-proxy"))...)
	f := getFleet(t, c)
	f.Spec.Gateway.UpstreamAuthSecretRef = ""
	update(t, c, f)
	// Synced by a controller from before the record existed.
	f = getFleet(t, c)
	f.Status.AppliedGatewayNamespace = gw
	if err := c.Status().Update(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	setRules := func() {
		t.Helper()
		p := wasmPlugin("ai-proxy")
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(p), p); err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedSlice(p.Object, []any{routeRule(ownRef)}, "spec", "matchRules")
		update(t, c, p)
	}
	setRules()
	r.Plugins, _ = ParsePluginPolicy("ai-backend-router,key-auth", "any")
	reconcileFleet(t, r) // may only add the finalizer
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantRules(t, c, gw, "ai-proxy", ownRef, 0)

	setRules()
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-proxy", ownRef, 1)
}

// An Ingress with our name that is not ours is neither attached to nor deleted, and the rules
// guarding it stay.
func TestIngressOfOurNameThatIsNotOurs(t *testing.T) {
	exists := func(c client.Client) {
		t.Helper()
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(ownIngress()), &networkingv1.Ingress{}); err != nil {
			t.Fatalf("somebody else's Ingress: %v", err)
		}
	}
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(ownRef),
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "ResolveError", "under another name")
	exists(c)

	r, c = newFleetReconciler(t, deleting(fleetFixture()), platformIngress(ownRef, ""),
		keyAuthPlugin(nil, routeRule(ownRef)))
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}}); err == nil {
		t.Error("teardown went on past an Ingress it cannot take down")
	}
	exists(c)
	wantRules(t, c, gw, "key-auth", ownRef, 1)
}

// Taking the model offline works on a fleet whose spec this install refuses.
func TestAllDisabledWorksOnARefusedSpec(t *testing.T) {
	r, c := sharedGatewayReconciler(t, readyRoutes(disableAll(sharedGatewayFleet("")), ownIngress(),
		wasmPlugin("ai-backend-router", routeRule(ownRef)), streamGuardPlugin())...)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "externalRoute is required")
	wantRules(t, c, gw, "ai-backend-router", ownRef, 0)
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ownIngress()), &networkingv1.Ingress{}); err == nil {
		t.Error("the route is still live")
	}
}

// A withdrawal reads the plugin live: the cache can predate the rule it has to take out.
func TestWithdrawalDoesNotTrustTheCache(t *testing.T) {
	f := deleting(sharedGatewayFleet(extRoute))
	f.Status.AppliedExternalRoutes = applied(gw, extRef, "ai-backend-router")
	r, c := sharedGatewayReconciler(t, f, wasmPlugin("ai-backend-router", routeRule(extRef)), streamGuardPlugin())
	r.APIReader = c
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context,
		cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
		err := cl.Get(ctx, key, o, opts...)
		if u, ok := o.(*unstructured.Unstructured); ok && err == nil {
			unstructured.RemoveNestedField(u.Object, "spec", "matchRules")
		}
		return err
	}})
	reconcileFleet(t, r)
	wantRules(t, c, gw, "ai-backend-router", extRef, 0)
}

// A spec edited while a round runs is the next round's: this one writes where it recorded.
func TestSpecEditDuringARoundLeavesNoOrphan(t *testing.T) {
	f := sharedGatewayFleet("gw-a/route")
	f.Spec.Gateway.Namespace = "gw-a"
	r, c := sharedGatewayReconciler(t, readyRoutes(f, wasmPluginIn("gw-a", "ai-backend-router"),
		wasmPluginIn("gw-b", "ai-backend-router"))...)
	edited := false
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{SubResourcePatch: func(ctx context.Context,
		cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
		if !edited {
			edited = true
			live := getFleet(t, c)
			live.Spec.Gateway.Namespace = "gw-b"
			update(t, c, live)
		}
		return cl.SubResource(sub).Patch(ctx, o, p, opts...)
	}})
	reconcileFleet(t, r)
	if a := getFleet(t, c).Status.AppliedExternalRoutes; len(a) != 1 || a[0].GatewayNamespace != "gw-a" {
		t.Errorf("appliedExternalRoutes = %+v, want what this round wrote to", a)
	}
	reconcileFleet(t, r)
	if !edited {
		t.Fatal("the edit never happened")
	}
	if n := len(getPluginIn(t, c, "gw-a", "ai-backend-router")); n != 0 {
		t.Errorf("gw-a still has %d rule(s)", n)
	}
	wantRules(t, c, "gw-b", "ai-backend-router", "route", 0)
	wantRules(t, c, "gw-b", "ai-backend-router", "gw-a/route", 1)
}

func TestSpecEditDuringARoundRecordsTheGatewayWrittenTo(t *testing.T) {
	f := fleetFixture()
	r, c := newFleetReconciler(t, readyRoutes(f, wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops"}), wasmPlugin("ai-proxy"))...)
	edited := false
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{Create: func(ctx context.Context,
		w client.WithWatch, o client.Object, opts ...client.CreateOption) error {
		if !edited {
			edited = true
			live := getFleet(t, c)
			live.Spec.Gateway.Namespace = "gw-b"
			update(t, c, live)
		}
		return w.Create(ctx, o, opts...)
	}})
	reconcileFleet(t, r)
	if got := getFleet(t, c); !edited || got.Status.AppliedGatewayNamespace != gw {
		t.Errorf("edited = %v, appliedGatewayNamespace = %q, want the one this round wrote to: %+v",
			edited, got.Status.AppliedGatewayNamespace, got.Status.Conditions)
	}
}

func TestOneModelOnTwoExternalRoutes(t *testing.T) {
	b := sharedGatewayFleet(gw + "/premium")
	b.Name, b.CreationTimestamp = "b", metav1.NewTime(time.Now().Add(-time.Hour))
	r, c := sharedGatewayReconciler(t, readyRoutes(sharedGatewayFleet(extRoute), b,
		wasmPlugin("ai-backend-router"), streamGuardPlugin())...)
	reconcileNamed(t, r, "b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantRules(t, c, gw, "ai-backend-router", extRef, 1)
	wantRules(t, c, gw, "ai-backend-router", "premium", 1)
}

func TestEmptyPolicyFlagsAreRefused(t *testing.T) {
	for _, v := range [][2]string{{"", "any"}, {"all", ""}, {" , ", "any"}} {
		if _, err := ParsePluginPolicy(v[0], v[1]); err == nil || !strings.Contains(err.Error(), "is empty") {
			t.Errorf("ParsePluginPolicy(%q, %q) = %v, want refused as empty", v[0], v[1], err)
		}
	}
}

// After key-auth leaves the managed set, deleting a consumer still revokes its key, and nothing
// else in the owner's list moves.
func TestRevokeOnlyTakesOutOneConsumer(t *testing.T) {
	for name, tc := range map[string]struct {
		recorded string
		want     []string
	}{
		"ours":              {"tenant-a,tenant-b", []string{"zed", "tenant-b"}},
		"not on the record": {"tenant-b", []string{"zed", "tenant-a", "tenant-b"}},
	} {
		t.Run(name, func(t *testing.T) {
			ka := wasmPlugin("key-auth")
			ka.SetAnnotations(map[string]string{managedConsumersAnnotation: tc.recorded})
			var list []any
			for _, n := range []string{"zed", "tenant-a", "tenant-b"} {
				list = append(list, map[string]any{"name": n, "credentials": []any{"Bearer " + n}})
			}
			_ = unstructured.SetNestedSlice(ka.Object, list, "spec", "defaultConfig", "consumers")
			a, b := apiConsumer("tenant-a"), apiConsumer("tenant-b")
			if name != "ours" {
				a.Status = routingv1.APIConsumerStatus{} // never programmed
			}
			controllerutil.AddFinalizer(a, consumerFinalizer)
			r, c := newConsumerReconciler(t, a, b, ka)
			r.RevokeOnly = true
			run := func(o client.Object) {
				t.Helper()
				if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(o)}); err != nil {
					t.Fatal(err)
				}
			}
			run(b)
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(b), b); err != nil || len(b.Finalizers) != 0 {
				t.Errorf("a live consumer was taken on: %v %v", b.Finalizers, err)
			}
			if err := c.Delete(context.Background(), a); err != nil {
				t.Fatal(err)
			}
			run(a)
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(a), a); err == nil {
				t.Error("the consumer is still terminating")
			}
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(ka), ka); err != nil {
				t.Fatal(err)
			}
			live, _, _ := unstructured.NestedSlice(ka.Object, "spec", "defaultConfig", "consumers")
			var got []string
			for _, item := range live {
				got = append(got, item.(map[string]any)["name"].(string))
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("consumers = %v, want %v", got, tc.want)
			}
			if m, _ := managedConsumerNames(ka); m["tenant-a"] || !m["tenant-b"] {
				t.Errorf("recorded names = %v", m)
			}
		})
	}
}

// The last check before a write: whatever the caller believes, a rule on somebody else's route
// that status does not record is neither replaced nor withdrawn.
func TestUnrecordedRuleIsNeverTouched(t *testing.T) {
	f := sharedGatewayFleet(extRoute)
	r, c := sharedGatewayReconciler(t, f, wasmPlugin("ai-backend-router", routeRule(extRef)))
	rend := &fleetRender{fleet: f, external: true, ingressRef: extRef}
	p := fleetPlugin{name: "ai-backend-router"}
	if err := r.upsertMatchRule(context.Background(), rend, p, nil); err != nil {
		t.Errorf("withdraw: %v", err)
	}
	if err := r.upsertMatchRule(context.Background(), rend, p, map[string]any{"ours": "yes"}); err == nil {
		t.Error("wrote a rule that is not recorded")
	}
	rules := getPlugin(t, c, "ai-backend-router")
	if len(rules) != 1 {
		t.Fatalf("%d rules, want the owner's one", len(rules))
	}
	if x, _, _ := unstructured.NestedString(rules[0].(map[string]any), "config", "x"); x != "y" {
		t.Errorf("the owner's rule was replaced: %v", rules[0])
	}
}
