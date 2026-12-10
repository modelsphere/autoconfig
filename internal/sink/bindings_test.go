package sink

import (
	"reflect"
	"strings"
	"testing"
)

const gw = "higress-system"

var (
	fast   = BindingFleet{Namespace: "llm-route", Name: "qwen-fast", ModelName: "qwen-fast", GatewayNS: gw}
	slow   = BindingFleet{Namespace: "llm-route", Name: "qwen-slow", ModelName: "qwen-slow", GatewayNS: gw}
	public = BindingFleet{Namespace: "llm-route", Name: "open", ModelName: "open-model", GatewayNS: gw, Public: true}
	other  = BindingFleet{Namespace: "llm-route", Name: "elsewhere", ModelName: "elsewhere", GatewayNS: "gw-2"}
	fleets = []BindingFleet{fast, slow, public, other}
)

func consumer(name string, models ...BindingSpec) BindingConsumer {
	return BindingConsumer{Key: "llm-route/" + name, Namespace: "llm-route", Consumer: name, Models: models,
		Programmed: true}
}

func bind(name, fleet string) BindingSpec { return BindingSpec{Name: name, Fleet: fleet} }

// The two needs this exists for: one name, a fleet per consumer; one fleet, a name per consumer.
func TestPlanSameNameDifferentFleets(t *testing.T) {
	plan := PlanBindings(gw, []BindingConsumer{
		consumer("tenant-a", bind("qwen", "qwen-fast"), bind("qwen3.5-35b", "qwen-fast")),
		consumer("tenant-b", bind("qwen", "qwen-slow"), bind("qwen-3.5-35b-a3b", "qwen-fast")),
	}, fleets, "")

	want := map[string]map[string]string{
		"qwen":             {"tenant-a": "llm-route/qwen-fast", "tenant-b": "llm-route/qwen-slow"},
		"qwen3.5-35b":      {"tenant-a": "llm-route/qwen-fast"},
		"qwen-3.5-35b-a3b": {"tenant-b": "llm-route/qwen-fast"},
	}
	if !reflect.DeepEqual(plan.NameRoutes, want) {
		t.Fatalf("name routes = %v, want %v", plan.NameRoutes, want)
	}
	if got := plan.Bound["llm-route/qwen-fast"]; !reflect.DeepEqual(got, []string{"tenant-a", "tenant-b"}) {
		t.Errorf("fast bound allow = %v", got)
	}
	if got := plan.Bound["llm-route/qwen-slow"]; !reflect.DeepEqual(got, []string{"tenant-b"}) {
		t.Errorf("slow bound allow = %v: only tenant-b may land on it", got)
	}
	for _, key := range []string{"llm-route/tenant-a", "llm-route/tenant-b"} {
		for _, v := range plan.Verdicts[key] {
			if !v.Accepted {
				t.Errorf("%s: %s refused: %s", key, v.Name, v.Message)
			}
		}
	}
}

// Binding a fleet's own name needs no name route: the consumer joins the direct route.
func TestPlanOwnModelNameJoinsTheDirectRoute(t *testing.T) {
	plan := PlanBindings(gw, []BindingConsumer{consumer("tenant-a", bind("qwen-fast", "qwen-fast"))}, fleets, "")
	if len(plan.NameRoutes) != 0 {
		t.Errorf("name routes = %v, want none", plan.NameRoutes)
	}
	if got := plan.ByModelName["llm-route/qwen-fast"]; !reflect.DeepEqual(got, []string{"tenant-a"}) {
		t.Errorf("by model name = %v", got)
	}
	if len(plan.Bound) != 0 {
		t.Errorf("bound = %v, want none: the bound route is for other names", plan.Bound)
	}
}

func TestPlanRefusals(t *testing.T) {
	plan := PlanBindings(gw, []BindingConsumer{consumer("tenant-a",
		bind("a", "missing"),
		bind("b", "elsewhere"),
		bind("c", "open"),
		bind("qwen-slow", "qwen-fast"), // another fleet's own name
		bind("ok", "qwen-fast"),
	)}, fleets, "")
	want := []string{BindingFleetNotFound, BindingFleetOtherGateway, BindingFleetPublic, BindingNameIsAnotherFleet, ""}
	got := plan.Verdicts["llm-route/tenant-a"]
	if len(got) != len(want) {
		t.Fatalf("verdicts = %+v", got)
	}
	for i, v := range got {
		if v.Reason != want[i] || v.Accepted != (want[i] == "") {
			t.Errorf("%s: accepted=%v reason=%q, want reason %q", v.Name, v.Accepted, v.Reason, want[i])
		}
	}
	// Refused bindings route nowhere: not as a name route, not on any allow list.
	if !reflect.DeepEqual(plan.NameRoutes, map[string]map[string]string{"ok": {"tenant-a": "llm-route/qwen-fast"}}) {
		t.Errorf("name routes = %v", plan.NameRoutes)
	}
	for ref, list := range plan.Bound {
		if ref != "llm-route/qwen-fast" {
			t.Errorf("refused binding put %v on %s", list, ref)
		}
	}
	if len(plan.ByModelName) != 0 {
		t.Errorf("by model name = %v", plan.ByModelName)
	}
}

// A consumer's fleets are in its own namespace: a same-named fleet elsewhere is not found.
func TestPlanFleetIsLookedUpInTheConsumersNamespace(t *testing.T) {
	c := BindingConsumer{Key: "team-x/tenant-a", Namespace: "team-x", Consumer: "tenant-a",
		Models: []BindingSpec{bind("qwen", "qwen-fast")}, Programmed: true}
	plan := PlanBindings(gw, []BindingConsumer{c}, fleets, "")
	if v := plan.Verdicts["team-x/tenant-a"][0]; v.Accepted || v.Reason != BindingFleetNotFound {
		t.Errorf("verdict = %+v", v)
	}
}

// Two objects with one consumer name: the gateway carries the incumbent's credentials, so
// only its bindings count - never the other object's, even one that sorts first. An impostor
// must neither steer the consumer's traffic nor, by having bindings, take it off allow lists.
func TestPlanOnlyTheProgrammedObjectSpeaksForAConsumer(t *testing.T) {
	incumbent := consumer("tenant-a", bind("qwen", "qwen-fast"))
	impostor := BindingConsumer{Key: "llm-route/aaa-impostor", Namespace: "llm-route", Consumer: "tenant-a",
		Models: []BindingSpec{bind("qwen", "qwen-slow")}}
	plan := PlanBindings(gw, []BindingConsumer{impostor, incumbent}, fleets, "")
	if got := plan.NameRoutes["qwen"]["tenant-a"]; got != "llm-route/qwen-fast" {
		t.Errorf("tenant-a's qwen = %q, want the incumbent's fleet", got)
	}
	v := plan.Verdicts["llm-route/aaa-impostor"]
	if len(v) != 1 || v[0].Accepted || v[0].Reason != BindingNotProgrammed {
		t.Errorf("impostor verdicts = %+v", v)
	}

	// An impostor alone, with bindings, must not take the consumer off its fleets.
	plan = PlanBindings(gw, []BindingConsumer{impostor}, fleets, "")
	if plan.WithModels["tenant-a"] {
		t.Error("an unprogrammed object's bindings took tenant-a off authConsumers")
	}
	if got := plan.DirectAllow("llm-route/qwen-fast", []string{"tenant-a"}); !reflect.DeepEqual(got, []string{"tenant-a"}) {
		t.Errorf("direct allow = %v", got)
	}
}

// Two programmed objects with one name cannot happen through the consumer reconciler; if it
// ever does, the first keeps its bindings and the second gets none - never a merge.
func TestPlanConsumerNameConflict(t *testing.T) {
	a := consumer("tenant-a", bind("qwen", "qwen-fast"))
	b := BindingConsumer{Key: "llm-route/zz-other", Namespace: "llm-route", Consumer: "tenant-a",
		Models: []BindingSpec{bind("qwen", "qwen-slow")}, Programmed: true}
	plan := PlanBindings(gw, []BindingConsumer{b, a}, fleets, "")
	if got := plan.NameRoutes["qwen"]["tenant-a"]; got != "llm-route/qwen-fast" {
		t.Errorf("tenant-a's qwen = %q", got)
	}
	v := plan.Verdicts["llm-route/zz-other"]
	if len(v) != 1 || v[0].Accepted || v[0].Reason != BindingConsumerConflict ||
		!strings.Contains(v[0].Message, "llm-route/tenant-a") {
		t.Errorf("second object's verdicts = %+v", v)
	}
}

func TestDirectAllow(t *testing.T) {
	plan := PlanBindings(gw, []BindingConsumer{
		consumer("tenant-a", bind("qwen", "qwen-fast")),      // has bindings: authConsumers no longer applies
		consumer("tenant-b", bind("qwen-fast", "qwen-fast")), // bound the fleet's own name
		consumer("legacy"), // no bindings: as before
	}, fleets, "")
	got := plan.DirectAllow("llm-route/qwen-fast", []string{"tenant-a", "legacy", "chart-only"})
	want := []string{"chart-only", "legacy", "tenant-b"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("direct allow = %v, want %v", got, want)
	}
	if got := plan.DirectAllow("llm-route/qwen-slow", nil); len(got) != 0 {
		t.Errorf("direct allow with nobody = %v, want empty (never nil semantics here)", got)
	}
}

func TestPlanIsDeterministic(t *testing.T) {
	cs := []BindingConsumer{
		consumer("tenant-b", bind("qwen", "qwen-slow")),
		consumer("tenant-a", bind("qwen", "qwen-fast")),
	}
	first := PlanBindings(gw, cs, fleets, "")
	cs[0], cs[1] = cs[1], cs[0]
	if second := PlanBindings(gw, cs, fleets, ""); !reflect.DeepEqual(first, second) {
		t.Errorf("order changed the plan:\n%+v\n%+v", first, second)
	}
}

func TestNameRouteIngress(t *testing.T) {
	a, b := NameRouteIngress(gw, "Qwen/Qwen3.5:latest"), NameRouteIngress(gw, "qwen")
	if a == b || len(a) != len("llm-name-")+16 || strings.ToLower(a) != a || strings.ContainsAny(a, "/:") {
		t.Errorf("ingress names %q, %q", a, b)
	}
	if NameRouteIngress(gw, "qwen") != b {
		t.Error("not stable")
	}
	// Two gateways, one bound name: name routes live in the fleets' namespace, so the same
	// object name would make the two gateways overwrite each other's route on every pass.
	if NameRouteIngress("gw-tenant-b", "qwen") == b {
		t.Error("two gateways get the same name route for one bound name")
	}
}

// A consumer whose bindings are all refused keeps exactly the access it had through
// authConsumers: bindings that are not in effect must not change an allow list. Each case is
// a correct binding broken by someone else's change - the fleet deleted, made public, or its
// name taken by another fleet - plus a plain typo.
func TestPlanAllRefusedKeepsAuthConsumers(t *testing.T) {
	for _, b := range []BindingSpec{
		bind("qwen", "qwen-fat"),       // FleetNotFound (typo, or the fleet was deleted)
		bind("qwen", "open"),           // FleetIsPublic
		bind("qwen-slow", "qwen-fast"), // NameIsAnotherFleet
	} {
		plan := PlanBindings(gw, []BindingConsumer{consumer("tenant-a", b)}, fleets, "")
		if v := plan.Verdicts["llm-route/tenant-a"]; len(v) != 1 || v[0].Accepted {
			t.Fatalf("%+v: verdicts = %+v, want refused", b, v)
		}
		if plan.WithModels["tenant-a"] {
			t.Errorf("%+v: a refused binding took tenant-a off authConsumers", b)
		}
		if got := plan.DirectAllow("llm-route/qwen-fast", []string{"tenant-a"}); !reflect.DeepEqual(got, []string{"tenant-a"}) {
			t.Errorf("%+v: direct allow = %v, want [tenant-a]", b, got)
		}
	}
	// One binding in effect is enough: then authConsumers no longer applies.
	plan := PlanBindings(gw, []BindingConsumer{consumer("tenant-a",
		bind("qwen", "qwen-fat"), bind("qwen", "qwen-slow"))}, fleets, "")
	if !plan.WithModels["tenant-a"] {
		t.Error("an accepted binding did not take tenant-a off authConsumers")
	}
}

// Without the plugins an alias needs, every alias is refused - in the plan, so the fleet
// reconciler sees it too and leaves the consumer on authConsumers. A binding of a fleet's
// own name needs no plugin and stays in effect.
func TestPlanAliasesBlockedWithoutThePlugin(t *testing.T) {
	plan := PlanBindings(gw, []BindingConsumer{
		consumer("tenant-a", bind("qwen", "qwen-fast")),
		consumer("tenant-b", bind("qwen", "qwen-fast"), bind("qwen-fast", "qwen-fast")),
	}, fleets, "no model-binding plugin")
	if v := plan.Verdicts["llm-route/tenant-a"][0]; v.Accepted || v.Reason != BindingPluginMissing ||
		v.Message != "no model-binding plugin" {
		t.Errorf("alias verdict = %+v", v)
	}
	if len(plan.NameRoutes) != 0 || len(plan.Bound) != 0 {
		t.Errorf("name routes = %v, bound = %v, want none", plan.NameRoutes, plan.Bound)
	}
	if plan.WithModels["tenant-a"] {
		t.Error("an alias that cannot be served took tenant-a off authConsumers")
	}
	if v := plan.Verdicts["llm-route/tenant-b"][1]; !v.Accepted {
		t.Errorf("own-name verdict = %+v, want accepted", v)
	}
	if !plan.WithModels["tenant-b"] {
		t.Error("tenant-b's own-name binding is in effect, so authConsumers no longer applies")
	}
}

// An alias of a fleet in the gateway's own namespace cannot be served: its name route would
// have to live there, where Higress names routes without a namespace and the route's
// "<ns>/<name>" rules never match. It is refused in the plan, so the fleet reconciler does
// not count it as in effect either - the consumer keeps its authConsumers access. A binding
// of the fleet's own name needs no name route and stays in effect.
func TestPlanAliasOfAFleetInTheGatewayNamespace(t *testing.T) {
	inGW := BindingFleet{Namespace: gw, Name: "qwen-fast", ModelName: "qwen-fast", GatewayNS: gw}
	tenant := func(name string, models ...BindingSpec) BindingConsumer {
		return BindingConsumer{Key: gw + "/" + name, Namespace: gw, Consumer: name, Models: models,
			Programmed: true}
	}
	plan := PlanBindings(gw, []BindingConsumer{
		tenant("tenant-a", bind("qwen", "qwen-fast")),
		tenant("tenant-b", bind("qwen", "qwen-fast"), bind("qwen-fast", "qwen-fast")),
	}, []BindingFleet{inGW}, "")
	if v := plan.Verdicts[gw+"/tenant-a"][0]; v.Accepted || v.Reason != BindingFleetInGatewayNS {
		t.Errorf("alias verdict = %+v, want refused with %s", v, BindingFleetInGatewayNS)
	}
	if len(plan.NameRoutes) != 0 || len(plan.Bound) != 0 {
		t.Errorf("name routes = %v, bound = %v, want none", plan.NameRoutes, plan.Bound)
	}
	if plan.WithModels["tenant-a"] {
		t.Error("an alias that cannot be served took tenant-a off authConsumers")
	}
	// tenant-a by authConsumers, tenant-b by binding the fleet's own name.
	if got := plan.DirectAllow(inGW.Ref(), []string{"tenant-a"}); !reflect.DeepEqual(got, []string{"tenant-a", "tenant-b"}) {
		t.Errorf("direct allow = %v, want [tenant-a tenant-b]", got)
	}
	if v := plan.Verdicts[gw+"/tenant-b"][1]; !v.Accepted {
		t.Errorf("own-name verdict = %+v, want accepted", v)
	}
	if got := plan.BoundTo(inGW.Ref()); !reflect.DeepEqual(got, []string{"tenant-b"}) {
		t.Errorf("bound to = %v, want [tenant-b]: only the own-name binding is in effect", got)
	}
}

// An alias of a fleet whose route rewrites no model name (no upstream credential, so no
// ai-proxy rule) would reach the backend as sent and answer 404. It is refused, and leaves
// the consumer's authConsumers access alone. The fleet's own name needs no rewrite.
func TestPlanAliasOfAFleetWithoutModelMapping(t *testing.T) {
	bare := fast
	bare.NoModelMapping = true
	plan := PlanBindings(gw, []BindingConsumer{
		consumer("tenant-a", bind("qwen", "qwen-fast")),
		consumer("tenant-b", bind("qwen-fast", "qwen-fast")),
	}, []BindingFleet{bare}, "")
	if v := plan.Verdicts["llm-route/tenant-a"][0]; v.Accepted || v.Reason != BindingFleetNoModelMapping {
		t.Errorf("alias verdict = %+v, want refused with %s", v, BindingFleetNoModelMapping)
	}
	if len(plan.NameRoutes) != 0 || len(plan.Bound) != 0 {
		t.Errorf("name routes = %v, bound = %v, want none", plan.NameRoutes, plan.Bound)
	}
	if plan.WithModels["tenant-a"] {
		t.Error("an alias that cannot be rewritten took tenant-a off authConsumers")
	}
	if v := plan.Verdicts["llm-route/tenant-b"][0]; !v.Accepted {
		t.Errorf("own-name verdict = %+v, want accepted", v)
	}
}
