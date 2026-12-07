package sink

import (
	"encoding/json"
	"testing"
)

func mem(name string, tier, weight int32, ready bool) FleetMemberView {
	return FleetMemberView{Name: name, Path: "/" + name, Tier: tier, Weight: weight, Ready: ready}
}

// Every tier's effective weights must sum to exactly weightTotal, so a reader can treat them as
// basis points and so a dead member's share is visibly redistributed rather than lost.
func TestEffectiveWeightsRenormalisePerTier(t *testing.T) {
	got := EffectiveWeights([]FleetMemberView{
		mem("h100", 0, 8000, true),
		mem("ascend", 0, 2000, true),
		mem("rtx6000d", 1, 10000, true),
	})
	if got["h100"] != 8000 || got["ascend"] != 2000 {
		t.Fatalf("tier 0 split changed: %v", got)
	}
	// A tier with a single member gets the whole total, whatever its raw weight was.
	if got["rtx6000d"] != weightTotal {
		t.Fatalf("tier 1 sole member = %d, want %d", got["rtx6000d"], weightTotal)
	}
}

func TestEffectiveWeightsRedistributeWhenMemberUnready(t *testing.T) {
	got := EffectiveWeights([]FleetMemberView{
		mem("h100", 0, 8000, true),
		mem("ascend", 0, 2000, false), // dead
		mem("rtx6000d", 1, 10000, true),
	})
	if got["ascend"] != 0 {
		t.Fatalf("unready member kept weight %d", got["ascend"])
	}
	// h100 is now alone in tier 0: it must absorb ascend's share, not keep 8000 and leak 2000.
	if got["h100"] != weightTotal {
		t.Fatalf("h100 = %d, want %d (ascend's share redistributed)", got["h100"], weightTotal)
	}
}

// Thirds do not divide evenly; largest-remainder must still land on the exact total.
func TestEffectiveWeightsSumExactly(t *testing.T) {
	got := EffectiveWeights([]FleetMemberView{
		mem("a", 0, 1, true), mem("b", 0, 1, true), mem("c", 0, 1, true),
	})
	sum := got["a"] + got["b"] + got["c"]
	if sum != weightTotal {
		t.Fatalf("sum = %d, want %d (%v)", sum, weightTotal, got)
	}
}

// Zero weight means "take me out", and that must not be confused with "unset".
func TestEffectiveWeightsZeroIsDrained(t *testing.T) {
	got := EffectiveWeights([]FleetMemberView{
		mem("h100", 0, 10000, true), mem("ascend", 0, 0, true),
	})
	if got["ascend"] != 0 || got["h100"] != weightTotal {
		t.Fatalf("zero-weight member not drained: %v", got)
	}
}

// With no policy at all every weight is 0, so the table carries only the default member. This
// is the safety property behind "a fleet with no decision yet does not spray traffic".
func TestRenderDecisionTableNoPolicyKeepsOnlyDefault(t *testing.T) {
	tbl, err := RenderDecisionTable("glm-5.3", "h100", []FleetMemberView{
		mem("h100", 0, 0, true), mem("ascend", 0, 0, true),
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	be := tbl.Decisions.Static.Models["glm-5.3"].Backends
	if len(be) != 1 || be[0].ID != "h100" {
		t.Fatalf("backends = %+v, want only the default member", be)
	}
}

// The default member stays in the table even when it is unready: the plugin resolves `default`
// by id against this list, and dropping it turns "nothing selectable" into a gateway error.
func TestRenderDecisionTableKeepsUnreadyDefault(t *testing.T) {
	tbl, err := RenderDecisionTable("glm-5.3", "h100", []FleetMemberView{
		mem("h100", 0, 8000, false), mem("ascend", 0, 2000, true),
	}, 7)
	if err != nil {
		t.Fatal(err)
	}
	m := tbl.Decisions.Static.Models["glm-5.3"]
	if m.Default != "h100" {
		t.Fatalf("default = %q", m.Default)
	}
	var sawH100 bool
	for _, b := range m.Backends {
		if b.ID == "h100" {
			sawH100 = true
			if b.Weight != 0 {
				t.Fatalf("unready default has weight %d, want 0", b.Weight)
			}
		}
	}
	if !sawH100 {
		t.Fatal("default member dropped from the table")
	}
}

// An unready non-default member must be absent, not present at weight 0: a zero-weight entry is
// still a legal overflow target, and overflowing into a member with no backends turns a
// degraded fleet into a failing one.
func TestRenderDecisionTableDropsUnreadyMember(t *testing.T) {
	tbl, _ := RenderDecisionTable("glm-5.3", "h100", []FleetMemberView{
		mem("h100", 0, 8000, true), mem("ascend", 1, 2000, false),
	}, 0)
	for _, b := range tbl.Decisions.Static.Models["glm-5.3"].Backends {
		if b.ID == "ascend" {
			t.Fatal("unready member present in the table")
		}
	}
}

func TestRenderDecisionTableRejectsUnknownDefault(t *testing.T) {
	if _, err := RenderDecisionTable("glm-5.3", "nope", []FleetMemberView{mem("h100", 0, 1, true)}, 0); err == nil {
		t.Fatal("want error for a defaultMember that is not a member")
	}
}

// The rendered JSON must match the shape the plugin accepts, field for field: it validates at
// the gateway, not at the API server, so a typo here is a config push that stops updating
// every plugin on that gateway rather than a rejected apply.
func TestRenderDecisionTableWireShape(t *testing.T) {
	tbl, err := RenderDecisionTable("qwen-trial", "qwen-trial", []FleetMemberView{
		{Name: "qwen-trial", Path: "/qwen-trial", Tier: 0, Weight: 100, Ready: true},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(tbl)
	var got map[string]any
	_ = json.Unmarshal(b, &got)

	models := got["decisions"].(map[string]any)["static"].(map[string]any)["models"].(map[string]any)
	entry := models["qwen-trial"].(map[string]any)
	backend := entry["backends"].([]any)[0].(map[string]any)
	if backend["id"] != "qwen-trial" {
		t.Fatalf("backend id: %v", backend["id"])
	}
	if backend["target"].(map[string]any)["path"] != "/qwen-trial" {
		t.Fatalf("target.path: %v", backend["target"])
	}
	if entry["default"] != "qwen-trial" {
		t.Fatalf("default: %v", entry["default"])
	}
	if _, ok := got["limits"].(map[string]any)["maxRequestBodyBytes"]; !ok {
		t.Fatal("limits.maxRequestBodyBytes missing")
	}
	if got["retry"].(map[string]any)["exclude"] != "tier" {
		t.Fatalf("retry.exclude: %v", got["retry"])
	}
}

// Identical input must render byte-identical output, or every resync rewrites the WasmPlugin
// and every rewrite is a config push across the data plane.
func TestRenderDecisionTableStable(t *testing.T) {
	in := []FleetMemberView{mem("b", 0, 1, true), mem("a", 0, 1, true), mem("c", 1, 5, true)}
	a, _ := RenderDecisionTable("m", "a", in, 3)
	b, _ := RenderDecisionTable("m", "a", in, 3)
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	if string(ab) != string(bb) {
		t.Fatalf("unstable render:\n%s\n%s", ab, bb)
	}
}

// ...and a changed table must change the version string, so a stale push is visible on the
// live gateway without diffing the whole config.
func TestDecisionTableVersionTracksContent(t *testing.T) {
	a, _ := RenderDecisionTable("m", "a", []FleetMemberView{mem("a", 0, 1, true)}, 1)
	b, _ := RenderDecisionTable("m", "a", []FleetMemberView{mem("a", 0, 2, true), mem("x", 1, 1, true)}, 1)
	if a.Decisions.Static.Version == b.Decisions.Static.Version {
		t.Fatal("version did not change with the table")
	}
}

func TestRenderAIProxyRejectsEmptyToken(t *testing.T) {
	if _, err := RenderAIProxy("  ", "m"); err == nil {
		t.Fatal("want error for an empty upstream token")
	}
}

func TestRenderKeyAuthSorts(t *testing.T) {
	got := RenderKeyAuth([]string{"tenant-a", "ops"})
	if got.Allow[0] != "ops" || got.Allow[1] != "tenant-a" {
		t.Fatalf("allow = %v", got.Allow)
	}
}

// An empty allow-list has to serialise as [] and never as null. The plugin reads an empty
// array as "nobody is allowed" and answers 403, which is what an omitted allow-list must
// mean; `allow: null` fails its array parse, and a rule it could not parse denies nobody.
func TestRenderKeyAuthEmptyIsAnEmptyArrayNotNull(t *testing.T) {
	for _, in := range [][]string{nil, {}} {
		b, err := json.Marshal(RenderKeyAuth(in))
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != `{"allow":[]}` {
			t.Fatalf("RenderKeyAuth(%v) = %s, want {\"allow\":[]}", in, b)
		}
	}
}

// With no policy at all the default member serves every request through the plugin's
// fallback, so status must say 10000 even though its table entry reads 0. Reporting 0 would
// hand decision-gen a member that looks idle while it carries the whole fleet.
func TestTrafficSharesNoPolicyCreditsDefaultMember(t *testing.T) {
	ms := []FleetMemberView{mem("h100", 0, 0, true), mem("ascend", 0, 0, true)}
	got := TrafficShares(ms, "h100")
	if got["h100"] != weightTotal || got["ascend"] != 0 {
		t.Fatalf("shares = %v, want h100 credited with the whole fleet", got)
	}
	// ...while the table itself still carries the raw 0, which is what the plugin needs for
	// `default` to resolve.
	tbl, err := RenderDecisionTable("m", "h100", ms, 0)
	if err != nil {
		t.Fatal(err)
	}
	if w := tbl.Decisions.Static.Models["m"].Backends[0].Weight; w != 0 {
		t.Fatalf("table weight = %d, want 0", w)
	}
}

// Once any member has real weight, shares are just the renormalised weights again - the
// default member gets no special credit.
func TestTrafficSharesWithPolicyIsPlainRenormalisation(t *testing.T) {
	got := TrafficShares([]FleetMemberView{
		mem("h100", 0, 8000, true), mem("ascend", 0, 2000, true),
	}, "h100")
	if got["h100"] != 8000 || got["ascend"] != 2000 {
		t.Fatalf("shares = %v", got)
	}
}

// Every weight zeroed is "send it all to the default member", not "stop serving", and the
// status has to say so or an operator reads the fleet as drained when it is not.
func TestTrafficSharesAllZeroedIsNotADrain(t *testing.T) {
	got := TrafficShares([]FleetMemberView{
		mem("h100", 0, 0, true), mem("ascend", 0, 0, true),
	}, "ascend")
	if got["ascend"] != weightTotal {
		t.Fatalf("shares = %v, want the default member credited", got)
	}
}

// A whole tier down must not drag its share out of the live tiers: weights renormalise within
// a tier, so tier 1 going dark leaves tier 0 exactly as it was.
func TestEffectiveWeightsWholeTierDownLeavesOtherTiersAlone(t *testing.T) {
	got := EffectiveWeights([]FleetMemberView{
		mem("h100", 0, 8000, true), mem("ascend", 0, 2000, true),
		mem("spare-a", 1, 5000, false), mem("spare-b", 1, 5000, false),
	})
	if got["h100"] != 8000 || got["ascend"] != 2000 {
		t.Fatalf("tier 0 changed when tier 1 went down: %v", got)
	}
	if got["spare-a"] != 0 || got["spare-b"] != 0 {
		t.Fatalf("a dead tier still carries weight: %v", got)
	}
}

// The default member being down does not make it the recipient of everything: the others are
// serving, so the shares are theirs. (It stays in the table at weight 0 — that is
// RenderDecisionTable's job, tested there — but it must not be credited with traffic.)
func TestTrafficSharesUnreadyDefaultIsNotCredited(t *testing.T) {
	got := TrafficShares([]FleetMemberView{
		mem("h100", 0, 5000, false), mem("ascend", 0, 5000, true),
	}, "h100")
	if got["ascend"] != weightTotal {
		t.Fatalf("the live member should carry everything: %v", got)
	}
	if got["h100"] != 0 {
		t.Fatalf("a dead default member was credited with %d", got["h100"])
	}
}

// What makes a member "full" and a retry go to the NEXT tier rather than a peer in this one.
// These are the plugin's overflow semantics, and getting them wrong is a fleet that either
// never spills or spills to its own siblings.
func TestRenderDecisionTableRetryAndLimits(t *testing.T) {
	tbl, err := RenderDecisionTable("m", "a", []FleetMemberView{mem("a", 0, 1, true)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := tbl.Retry.Codes; len(got) != 4 ||
		got[0] != 429 || got[1] != 502 || got[2] != 503 || got[3] != 504 {
		t.Fatalf("retry.codes = %v, want 429/502/503/504", got)
	}
	if tbl.Retry.Exclude != "tier" {
		t.Fatalf("retry.exclude = %q, want tier (a retry inside the tier hits an equally full peer)", tbl.Retry.Exclude)
	}
	if tbl.Limits.MaxRequestBodyBytes != 16*1024*1024 {
		t.Fatalf("limits.maxRequestBodyBytes = %d", tbl.Limits.MaxRequestBodyBytes)
	}
}

// The version string is an audit label read off the live gateway, so it has to move when the
// table moves - including when only a TIER changed and every weight stayed the same. A hash
// over the weights alone would call two different fallback orders the same table.
func TestDecisionTableVersionTracksTiersToo(t *testing.T) {
	a, _ := RenderDecisionTable("m", "x", []FleetMemberView{
		mem("x", 0, 5000, true), mem("y", 0, 5000, true)}, 1)
	b, _ := RenderDecisionTable("m", "x", []FleetMemberView{
		mem("x", 0, 5000, true), mem("y", 1, 5000, true)}, 1)
	if a.Decisions.Static.Version == b.Decisions.Static.Version {
		t.Fatal("moving a member to another tier did not change the version")
	}
}

// ai-statistics' config is what makes a request show up in the access log under the model the
// caller asked for. The plugin validates it at the gateway, not at the API server, so a
// renamed field here is a config push that stops updating every plugin on that gateway.
func TestRenderAIStatisticsWireShape(t *testing.T) {
	b, err := json.Marshal(RenderAIStatistics())
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"attributes":[{"key":"requested_model","value":"model",` +
		`"value_source":"request_body","apply_to_log":true}]}`
	if string(b) != want {
		t.Fatalf("rendered %s\nwant     %s", b, want)
	}
}

// Same for ai-proxy: the credential the gateway presents upstream, in the shape that plugin
// reads. "openai" is the protocol, not a destination - openresty speaks it.
func TestRenderAIProxyWireShape(t *testing.T) {
	cfg, err := RenderAIProxy("sk-upstream", "qwen-fast")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(cfg)
	// modelMapping "*": a request bound to this fleet under another name (APIConsumer
	// spec.models) must reach the engine and ai-backend-router as the fleet's own name.
	const want = `{"provider":{"type":"openai","apiTokens":["sk-upstream"],"modelMapping":{"*":"qwen-fast"}}}`
	if string(b) != want {
		t.Fatalf("rendered %s\nwant     %s", b, want)
	}
	cfg, _ = RenderAIProxy("sk-upstream", "")
	if b, _ := json.Marshal(cfg); string(b) != `{"provider":{"type":"openai","apiTokens":["sk-upstream"]}}` {
		t.Fatalf("no model name: rendered %s", b)
	}
}

// ToMap is what turns a rendered config into the unstructured blob the WasmPlugin stores.
// Numbers must survive as numbers: the comparison that decides whether to write at all comes
// back from the API server, and a float where the live object has an int rewrites the plugin
// on every resync forever.
func TestToMapKeepsNumbersComparable(t *testing.T) {
	tbl, err := RenderDecisionTable("m", "a", []FleetMemberView{mem("a", 0, 1, true)}, 7)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ToMap(tbl)
	if err != nil {
		t.Fatal(err)
	}
	// A round trip through JSON, which is what the API server does to it, must be stable.
	once, _ := json.Marshal(m)
	var back map[string]any
	if err := json.Unmarshal(once, &back); err != nil {
		t.Fatal(err)
	}
	twice, _ := json.Marshal(back)
	if string(once) != string(twice) {
		t.Fatalf("not stable across a round trip:\n%s\n%s", once, twice)
	}
}
