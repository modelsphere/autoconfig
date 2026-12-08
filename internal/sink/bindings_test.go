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
	}, fleets)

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
	plan := PlanBindings(gw, []BindingConsumer{consumer("tenant-a", bind("qwen-fast", "qwen-fast"))}, fleets)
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
	)}, fleets)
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
	plan := PlanBindings(gw, []BindingConsumer{c}, fleets)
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
	plan := PlanBindings(gw, []BindingConsumer{impostor, incumbent}, fleets)
	if got := plan.NameRoutes["qwen"]["tenant-a"]; got != "llm-route/qwen-fast" {
		t.Errorf("tenant-a's qwen = %q, want the incumbent's fleet", got)
	}
	v := plan.Verdicts["llm-route/aaa-impostor"]
	if len(v) != 1 || v[0].Accepted || v[0].Reason != BindingNotProgrammed {
		t.Errorf("impostor verdicts = %+v", v)
	}

	// An impostor alone, with bindings, must not take the consumer off its fleets.
	plan = PlanBindings(gw, []BindingConsumer{impostor}, fleets)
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
	plan := PlanBindings(gw, []BindingConsumer{b, a}, fleets)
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
	}, fleets)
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
	first := PlanBindings(gw, cs, fleets)
	cs[0], cs[1] = cs[1], cs[0]
	if second := PlanBindings(gw, cs, fleets); !reflect.DeepEqual(first, second) {
		t.Errorf("order changed the plan:\n%+v\n%+v", first, second)
	}
}

func TestNameRouteIngress(t *testing.T) {
	a, b := NameRouteIngress("Qwen/Qwen3.5:latest"), NameRouteIngress("qwen")
	if a == b || len(a) != len("llm-name-")+16 || strings.ToLower(a) != a || strings.ContainsAny(a, "/:") {
		t.Errorf("ingress names %q, %q", a, b)
	}
	if NameRouteIngress("qwen") != b {
		t.Error("not stable")
	}
}
