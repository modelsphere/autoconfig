package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	routingv1 "autoconfig/api/v1alpha1"
)

// sharedGatewayFleet: the fixture, moved onto a route the gateway owns and stripped of the
// fields a shared-gateway install refuses.
func sharedGatewayFleet(route string) *routingv1.ModelFleet {
	f := fleetFixture()
	f.Spec.Gateway.ExternalRoute = route
	f.Spec.Gateway.AuthConsumers = nil
	f.Spec.Gateway.UpstreamAuthSecretRef = ""
	return f
}

// sharedGatewayReconciler: a reconciler configured the way a platform-owned install is.
//
// The route each fleet names exists and allows it, unless the test brings that Ingress itself.
func sharedGatewayReconciler(t *testing.T, objs ...client.Object) (*ModelFleetReconciler, client.Client) {
	t.Helper()
	have := map[string]bool{}
	for _, o := range objs {
		if _, ok := o.(*networkingv1.Ingress); ok {
			have[o.GetNamespace()+"/"+o.GetName()] = true
		}
	}
	for _, o := range objs {
		if f, ok := o.(*routingv1.ModelFleet); ok && f.Spec.Gateway.ExternalRoute != "" && !have[f.Spec.Gateway.ExternalRoute] {
			objs = append(objs, platformIngress(f.Spec.Gateway.ExternalRoute, fleetRef(f)))
			have[f.Spec.Gateway.ExternalRoute] = true
		}
	}
	r, c := newFleetReconciler(t, objs...)
	p, err := ParsePluginPolicy("ai-backend-router,ai-stream-guard", "none")
	if err != nil {
		t.Fatal(err)
	}
	r.Plugins = p
	// Bindings are entries in key-auth's allow-list, which this install does not write.
	r.ConsumersServed = false
	return r, c
}

// platformIngress: a route the gateway's owner publishes, allowing one fleet.
func platformIngress(ref, allowed string) *networkingv1.Ingress {
	ns, name, _ := strings.Cut(ref, "/")
	ing := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	if allowed != "" {
		ing.Annotations = map[string]string{allowedFleetAnnotation: allowed}
	}
	return ing
}

func routeRule(ingress ...any) map[string]any {
	return map[string]any{"ingress": ingress, "config": map[string]any{"x": "y"}}
}

// readyRoutes: the two ModelRoutes the fixture's members name, plus whatever the test adds.
func readyRoutes(objs ...client.Object) []client.Object {
	return append(objs,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true))
}

func applied(ns, route string, plugins ...string) []routingv1.AppliedExternalRoute {
	return []routingv1.AppliedExternalRoute{{GatewayNamespace: ns, Route: route, Plugins: plugins}}
}

func deleting(f *routingv1.ModelFleet) *routingv1.ModelFleet {
	now := metav1.Now()
	f.DeletionTimestamp = &now
	return f
}

func getFleet(t *testing.T, c client.Client) *routingv1.ModelFleet {
	t.Helper()
	var f routingv1.ModelFleet
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}, &f); err != nil {
		t.Fatalf("get fleet: %v", err)
	}
	return &f
}

// rulesFor counts the rules a plugin has for one route.
func rulesFor(t *testing.T, c client.Client, ns, plugin, route string) int {
	t.Helper()
	n := 0
	for _, item := range getPluginIn(t, c, ns, plugin) {
		if ruleBindsTo(item, route) {
			n++
		}
	}
	return n
}

func wantRules(t *testing.T, c client.Client, ns, plugin, route string, want int) {
	t.Helper()
	if got := rulesFor(t, c, ns, plugin, route); got != want {
		t.Errorf("%s/%s has %d rule(s) for %q, want %d", ns, plugin, got, route, want)
	}
}

func wantCond(t *testing.T, c client.Client, typ string, st metav1.ConditionStatus, reason, msg string) {
	t.Helper()
	cond := fleetCond(t, c, typ)
	if cond == nil {
		t.Fatalf("no %s condition", typ)
	}
	if cond.Status != st || cond.Reason != reason || !strings.Contains(cond.Message, msg) {
		t.Errorf("%s = %s/%s %q, want %s/%s containing %q", typ, cond.Status, cond.Reason, cond.Message, st, reason, msg)
	}
}

func fleetCond(t *testing.T, c client.Client, condType string) *metav1.Condition {
	t.Helper()
	var f routingv1.ModelFleet
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "glm-5.3"}, &f); err != nil {
		t.Fatalf("get fleet: %v", err)
	}
	for i := range f.Status.Conditions {
		if f.Status.Conditions[i].Type == condType {
			return &f.Status.Conditions[i]
		}
	}
	return nil
}

// The whole point of the mode: on a gateway-owned route the controller writes the backend
// table and the guard, creates no Ingress, and leaves the platform's own plugins alone — the
// rules those plugins already carry for that route are still there afterwards.
func TestExternalRouteWritesOnlyTheManagedPlugins(t *testing.T) {
	platformKeyAuth := keyAuthPlugin(map[string]string{"ops": "sk-ops"},
		map[string]any{"ingress": []any{"platform-route-glm"}, "config": map[string]any{"allow": []any{"ops"}}})
	platformProxy := wasmPlugin("ai-proxy",
		map[string]any{"ingress": []any{"platform-route-glm"}, "config": map[string]any{"provider": "theirs"}})
	platformStats := wasmPlugin("ai-statistics",
		map[string]any{"ingress": []any{"platform-route-glm"}, "config": map[string]any{"attributes": []any{}}})

	r, c := sharedGatewayReconciler(t,
		sharedGatewayFleet("higress-system/platform-route-glm"),
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
		platformKeyAuth, platformProxy, platformStats,
	)
	reconcileFleet(t, r)

	if cond := fleetCond(t, c, condGatewaySynced); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("GatewaySynced = %+v, want True", cond)
	}

	// No Ingress of ours, under either name.
	for _, name := range []string{"llm-fleet-glm-5.3", "llm-fleet-glm-5.3-bound"} {
		var ing networkingv1.Ingress
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: name}, &ing); err == nil {
			t.Fatalf("%s was created: the gateway owns the route", name)
		}
	}

	// The table is attached to the gateway's route — and by its BARE name, because the
	// Ingress lives in the gateway's own namespace and Higress names it without the prefix.
	rules := getPlugin(t, c, "ai-backend-router")
	if len(rules) != 1 {
		t.Fatalf("ai-backend-router has %d rule(s), want 1", len(rules))
	}
	ings, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "ingress")
	if len(ings) != 1 || ings[0] != "platform-route-glm" {
		t.Fatalf("rule bound to %v, want [platform-route-glm]", ings)
	}
	if guard := getPlugin(t, c, "ai-stream-guard"); len(guard) != 1 {
		t.Fatalf("ai-stream-guard has %d rule(s), want 1", len(guard))
	}

	// The platform's rules are untouched. This is the failure the mode exists to prevent: a
	// nil config makes upsertMatchRule DELETE the matching rule, so "we skipped it" and "we
	// deleted it" look identical from the fleet and opposite from the gateway.
	for _, name := range []string{"key-auth", "ai-proxy", "ai-statistics"} {
		got := getPlugin(t, c, name)
		if len(got) != 1 {
			t.Fatalf("%s has %d rule(s), want its own 1 left alone", name, len(got))
		}
		ings, _, _ := unstructured.NestedStringSlice(got[0].(map[string]any), "ingress")
		if len(ings) != 1 || ings[0] != "platform-route-glm" {
			t.Fatalf("%s rule was rewritten: bound to %v", name, ings)
		}
	}
}

// A route outside the gateway's namespace keeps the prefix, because that is how Higress names
// it. The two spellings are not interchangeable and neither side reports the wrong one.
func TestExternalRouteKeepsTheNamespacePrefixWhenItDiffers(t *testing.T) {
	f := sharedGatewayFleet("edge/platform-route-glm")
	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	rules := getPlugin(t, c, "ai-backend-router")
	if len(rules) != 1 {
		t.Fatalf("rules = %d", len(rules))
	}
	ings, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "ingress")
	if len(ings) != 1 || ings[0] != "edge/platform-route-glm" {
		t.Fatalf("rule bound to %v, want [edge/platform-route-glm]", ings)
	}
}

// A value that is not "<namespace>/<name>" is refused rather than normalized into a guess: a
// guess that is wrong matches no route and nothing anywhere reports it.
func TestExternalRouteRefRefusesABareName(t *testing.T) {
	f := sharedGatewayFleet("platform-route-glm")
	if _, err := externalRouteRef(f); err == nil {
		t.Fatal("a bare name must be refused")
	}
}

// Fields nothing reads are refused, not ignored. An allow-list on an install whose gateway
// authenticates its own callers looks like access control and is a comment.
func TestExternalRouteRefusesFieldsThatDoNothing(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-glm")
	f.Spec.Gateway.AuthConsumers = []string{"ops"}
	f.Spec.Gateway.Service = "llm-route/openresty:8080"

	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condGatewaySynced)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("GatewaySynced = %+v, want False", cond)
	}
	for _, want := range []string{"authConsumers", "service"} {
		if !strings.Contains(cond.Message, want) {
			t.Fatalf("message does not name %s: %s", want, cond.Message)
		}
	}
	if got := getPlugin(t, c, "ai-backend-router"); len(got) != 0 {
		t.Fatalf("a refused fleet wrote %d rule(s)", len(got))
	}
}

// The combination that WEAKENS a route instead of leaving it alone: no external route and no
// key-auth of ours means an Ingress published with no allow-list, and this gateway denies
// nothing by default — so that is an open route, not a closed one.
func TestExternalRouteIsRequiredWhenKeyAuthIsNotManaged(t *testing.T) {
	f := fleetFixture()
	f.Spec.Gateway.AuthConsumers = nil // otherwise it is refused for naming a field nothing reads
	f.Spec.Gateway.UpstreamAuthSecretRef = ""

	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condGatewaySynced)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("GatewaySynced = %+v, want False", cond)
	}
	if !strings.Contains(cond.Message, "externalRoute is required") {
		t.Fatalf("message = %s", cond.Message)
	}
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "llm-fleet-glm-5.3"}, &ing); err == nil {
		t.Fatal("an Ingress was published with no allow-list")
	}
}

// Two fleets on one route do not merge: the rule is replaced whole, so each resync one of them
// overwrites the other's table. The incumbent — the older object — keeps the route.
func TestExternalRouteConflictLetsTheIncumbentKeepIt(t *testing.T) {
	older := sharedGatewayFleet("higress-system/platform-route-glm")
	older.Name, older.CreationTimestamp = "glm-5.3-incumbent", metav1.NewTime(metav1.Now().Add(-time.Hour))
	// A DIFFERENT model name on purpose: with the same one, checkModelNameIsUnique refuses the
	// newcomer first and names the incumbent in its message too - so the assertions below would
	// hold with no route-conflict check at all. Verified by removing the check and watching
	// this test keep passing.
	older.Spec.ModelName = "glm-5.3-other"
	older.Status.AppliedExternalRoutes = applied("higress-system", "platform-route-glm", "ai-backend-router")

	newcomer := sharedGatewayFleet("higress-system/platform-route-glm")
	newcomer.CreationTimestamp = metav1.Now()

	r, c := sharedGatewayReconciler(t, older, newcomer,
		platformIngress("higress-system/platform-route-glm", "llm-route/glm-5.3"),
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
	)
	reconcileFleet(t, r) // reconciles "glm-5.3", the newcomer

	cond := fleetCond(t, c, condGatewaySynced)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("GatewaySynced = %+v, want False", cond)
	}
	if !strings.Contains(cond.Message, "externalRoute") || !strings.Contains(cond.Message, "glm-5.3-incumbent") {
		t.Fatalf("the refusal must be about the ROUTE and must name the incumbent: %s", cond.Message)
	}
	if got := getPlugin(t, c, "ai-backend-router"); len(got) != 0 {
		t.Fatalf("the newcomer wrote %d rule(s) over a route it does not own", len(got))
	}
}

// Repointing the field has to take the rules off the route they were on. The spec no longer
// says which one that was, which is why status records it.
func TestExternalRouteMoveWithdrawsRulesFromTheOldRoute(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-new")
	f.Status.AppliedExternalRoutes = applied("higress-system", "platform-route-old", "ai-backend-router")

	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router",
			map[string]any{"ingress": []any{"platform-route-old"}, "config": map[string]any{"decisions": map[string]any{}}}),
		streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	rules := getPlugin(t, c, "ai-backend-router")
	if len(rules) != 1 {
		t.Fatalf("ai-backend-router has %d rule(s), want only the new route's", len(rules))
	}
	ings, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "ingress")
	if len(ings) != 1 || ings[0] != "platform-route-new" {
		t.Fatalf("rule bound to %v, want [platform-route-new]", ings)
	}
	got := getFleet(t, c).Status.AppliedExternalRoutes
	if len(got) != 1 || got[0].Route != "platform-route-new" {
		t.Fatalf("status.appliedExternalRoutes = %+v, want the new route alone", got)
	}
}

// extraPlugins is the escape hatch for plugins this controller knows nothing about. On a
// gateway somebody else owns, those names include theirs — so the allowance is the install's,
// and a fleet outside it is refused with the allowance quoted.
func TestExtraPluginsRefusedOutsideTheInstallsAllowance(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-glm")
	f.Spec.Gateway.ExtraPlugins = map[string]apiextensionsv1.JSON{
		"model-router": {Raw: []byte(`{"models":{"glm-5.3":"theirs"}}`)},
	}
	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(), wasmPlugin("model-router"),
	)
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condGatewaySynced)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("GatewaySynced = %+v, want False", cond)
	}
	if !strings.Contains(cond.Message, "model-router") {
		t.Fatalf("message = %s", cond.Message)
	}
	if got := getPlugin(t, c, "model-router"); len(got) != 0 {
		t.Fatalf("the platform's model-router was written %d rule(s)", len(got))
	}
}

// ai-statistics is overridable, which means "a fleet may want different accounting than OUR
// default". Where we write no default it is the platform's metering, and overridable must not
// hand it back to the fleet.
func TestExtraPluginsCannotReachAnUnmanagedBuiltin(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-glm")
	f.Spec.Gateway.ExtraPlugins = map[string]apiextensionsv1.JSON{
		"ai-statistics": {Raw: []byte(`{"attributes":[]}`)},
	}
	platformStats := wasmPlugin("ai-statistics",
		map[string]any{"ingress": []any{"platform-route-glm"}, "config": map[string]any{"attributes": []any{"theirs"}}})

	r, c := sharedGatewayReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(), platformStats,
	)
	// extra-plugins-allowed=any on purpose: with "none" the allowance alone would refuse this
	// and the test would pass without the built-in guard ever being consulted. The guard that
	// has to hold here is "a built-in we no longer manage is still not a passthrough plugin".
	p, err := ParsePluginPolicy("ai-backend-router,ai-stream-guard", "any")
	if err != nil {
		t.Fatal(err)
	}
	r.Plugins, r.ConsumersServed = p, false
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condGatewaySynced)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("GatewaySynced = %+v, want False", cond)
	}
	rules := getPlugin(t, c, "ai-statistics")
	if len(rules) != 1 {
		t.Fatalf("ai-statistics has %d rule(s)", len(rules))
	}
	attrs, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "config", "attributes")
	if len(attrs) != 1 || attrs[0] != "theirs" {
		t.Fatalf("the platform's metering was overwritten: %v", attrs)
	}
}

// "No guard on this route" used to be indistinguishable from "guarded" unless somebody read
// the prose in GatewaySynced. An alert rule matches a condition, so there is one.
func TestStreamGuardAbsenceIsReportedAsACondition(t *testing.T) {
	r, c := sharedGatewayReconciler(t,
		sharedGatewayFleet("higress-system/platform-route-glm"),
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), // ai-stream-guard is not installed on this gateway
	)
	reconcileFleet(t, r)

	// The fleet still publishes: the guard's absence costs the guard and nothing else.
	if cond := fleetCond(t, c, condGatewaySynced); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("GatewaySynced = %+v, want True", cond)
	}
	cond := fleetCond(t, c, condStreamGuard)
	if cond == nil {
		t.Fatal("no StreamGuardActive condition: the absence is unreportable again")
	}
	if cond.Status != metav1.ConditionFalse || cond.Reason != "PluginAbsent" {
		t.Fatalf("StreamGuardActive = %s/%s, want False/PluginAbsent", cond.Status, cond.Reason)
	}
}

func TestStreamGuardActiveIsReportedAsACondition(t *testing.T) {
	r, c := sharedGatewayReconciler(t,
		sharedGatewayFleet("higress-system/platform-route-glm"),
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condStreamGuard)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "Active" {
		t.Fatalf("StreamGuardActive = %+v, want True/Active", cond)
	}
}

// A guard the gateway owner runs, or does not, is not this controller's to claim either way.
func TestStreamGuardNotManagedIsSaidPlainly(t *testing.T) {
	r, c := sharedGatewayReconciler(t,
		sharedGatewayFleet("higress-system/platform-route-glm"),
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"),
	)
	p, err := ParsePluginPolicy("ai-backend-router", "none")
	if err != nil {
		t.Fatal(err)
	}
	r.Plugins, r.ConsumersServed = p, false
	reconcileFleet(t, r)

	cond := fleetCond(t, c, condStreamGuard)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "NotManagedHere" {
		t.Fatalf("StreamGuardActive = %+v, want False/NotManagedHere", cond)
	}
}

// Deleting such a fleet withdraws its rules and touches no Ingress — there is none of ours to
// delete, and the platform's must survive the fleet.
func TestExternalRouteCleanupWithdrawsRulesAndLeavesTheRoute(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-glm")
	deleting(f)
	f.Status.AppliedExternalRoutes = applied("higress-system", "platform-route-glm", "ai-backend-router")

	r, c := sharedGatewayReconciler(t, f,
		wasmPlugin("ai-backend-router",
			map[string]any{"ingress": []any{"platform-route-glm"}, "config": map[string]any{"decisions": map[string]any{}}}),
		streamGuardPlugin(),
	)
	reconcileFleet(t, r)

	if got := getPlugin(t, c, "ai-backend-router"); len(got) != 0 {
		t.Fatalf("ai-backend-router still carries %d rule(s)", len(got))
	}
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "higress-system", Name: "platform-route-glm"}, &ing); err != nil {
		t.Fatalf("the platform's Ingress was deleted with the fleet: %v", err)
	}
}

// Moving a live fleet onto a gateway-owned route: its own Ingress goes, and so do the rules
// bound to it. Leaving either behind means a route still serving from the table it was last
// written, with nothing pointing at it any more.
func TestExternalRouteMoveTakesDownTheFleetsOwnRoute(t *testing.T) {
	f := sharedGatewayFleet("higress-system/platform-route-glm")
	ownIngress := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{
		Name: "llm-fleet-glm-5.3", Namespace: "llm-route"}}

	r, c := sharedGatewayReconciler(t, f, ownIngress,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router",
			map[string]any{"ingress": []any{"llm-route/llm-fleet-glm-5.3"},
				"config": map[string]any{"decisions": map[string]any{}}}),
		streamGuardPlugin(),
	)
	// Twice: the first pass deletes the Ingress and requeues if it is not gone yet.
	reconcileFleet(t, r)
	reconcileFleet(t, r)

	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "llm-fleet-glm-5.3"}, &ing); err == nil {
		t.Fatal("the fleet's own Ingress is still live after the move")
	}
	rules := getPlugin(t, c, "ai-backend-router")
	if len(rules) != 1 {
		t.Fatalf("ai-backend-router has %d rule(s), want only the gateway route's", len(rules))
	}
	ings, _, _ := unstructured.NestedStringSlice(rules[0].(map[string]any), "ingress")
	if len(ings) != 1 || ings[0] != "platform-route-glm" {
		t.Fatalf("rule bound to %v, want [platform-route-glm]", ings)
	}
}
