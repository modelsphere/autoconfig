package controller

import (
	"context"
	"strings"
	"testing"
)

// A name outside the built-in table is refused at parse time rather than ignored. An ignored
// entry is the dangerous reading: "ai-statistic" would mean "do not manage ai-statistics",
// which drops token accounting for every route on the install with nothing to say so.
func TestParsePluginPolicyRefusesAnUnknownName(t *testing.T) {
	_, err := ParsePluginPolicy("ai-backend-router,ai-statistic", "any")
	if err == nil {
		t.Fatal("a misspelled plugin name must fail at startup")
	}
	if !strings.Contains(err.Error(), "ai-statistic") || !strings.Contains(err.Error(), "ai-statistics") {
		t.Fatalf("the error must name both what was written and what exists: %v", err)
	}
}

// The backend router carries the decision table. A controller running without it would
// reconcile fleets that route nothing and report them synced.
func TestParsePluginPolicyRequiresTheBackendRouter(t *testing.T) {
	if _, err := ParsePluginPolicy("key-auth,ai-stream-guard", "any"); err == nil {
		t.Fatal("a managed set without the backend router must be refused")
	}
}

// The defaults are today's behaviour: every built-in managed, any passthrough accepted. This
// is the property every existing deployment depends on, so it is asserted rather than assumed.
func TestParsePluginPolicyDefaultsToStandalone(t *testing.T) {
	for _, managed := range []string{"all", " all "} {
		p, err := ParsePluginPolicy(managed, "any")
		if err != nil {
			t.Fatalf("managed=%q: %v", managed, err)
		}
		if p.Managed != nil {
			t.Fatalf("managed=%q: Managed = %v, want nil (every built-in)", managed, p.Managed)
		}
		for _, name := range knownNames() {
			if !p.ManagesPlugin(name) {
				t.Fatalf("managed=%q: %s is not managed", managed, name)
			}
		}
		if !p.allowsExtra("some-other-plugin") {
			t.Fatalf("managed=%q: passthrough must be unrestricted by default", managed)
		}
	}
	// And the zero value, which is what a reconciler constructed without the flag gets.
	var zero PluginPolicy
	if !zero.ManagesPlugin(pluginKeyAuth) || !zero.allowsExtra("anything") {
		t.Fatal("the zero value must be a standalone install")
	}
	if got := len(zero.builtins()); got != len(fleetPlugins()) {
		t.Fatalf("zero value renders %d plugins, want all %d", got, len(fleetPlugins()))
	}
}

// Narrowing the set narrows what the render loop and every withdrawal path walk.
func TestParsePluginPolicyNarrowsTheBuiltinTable(t *testing.T) {
	p, err := ParsePluginPolicy("ai-backend-router,ai-stream-guard", "none")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{pluginKeyAuth, pluginAIProxy, pluginAIStatistics} {
		if p.ManagesPlugin(name) {
			t.Fatalf("%s must not be managed", name)
		}
	}
	for _, fp := range p.builtins() {
		if fp.name == pluginKeyAuth || fp.name == pluginAIProxy || fp.name == pluginAIStatistics {
			t.Fatalf("builtins() still carries %s", fp.name)
		}
	}
	if p.allowsExtra("model-router") {
		t.Fatal("extra-plugins-allowed=none must refuse the platform's own plugins")
	}
	if got := p.extraAllowance(); got != "none" {
		t.Fatalf("extraAllowance = %q", got)
	}
}

// An allowance naming a plugin this controller renders is a contradiction: that name can never
// reach the passthrough path, so accepting it would record an allowance that does nothing.
func TestParsePluginPolicyRefusesABuiltinInTheExtraAllowance(t *testing.T) {
	if _, err := ParsePluginPolicy("all", "ai-proxy"); err == nil {
		t.Fatal("a built-in in --extra-plugins-allowed must be refused")
	}
}

func TestParsePluginPolicyAllowsNamedExtras(t *testing.T) {
	p, err := ParsePluginPolicy("all", "ai-token-ratelimit, context-admission")
	if err != nil {
		t.Fatal(err)
	}
	if !p.allowsExtra("ai-token-ratelimit") || !p.allowsExtra("context-admission") {
		t.Fatal("both named plugins must be allowed")
	}
	if p.allowsExtra("model-binding") {
		t.Fatal("a name outside the allowance must be refused")
	}
	if got := p.extraAllowance(); got != "ai-token-ratelimit, context-admission" {
		t.Fatalf("extraAllowance = %q", got)
	}
}

// A fleet on a gateway-owned route names that gateway's namespace only to find the plugin
// objects it attaches its own rules to. Reading ownership into that would let the consumer
// sweep take over the key-auth of a gateway this install was told not to touch - on the
// strength of a field that says nothing about who owns it.
func TestGatewayNamespacesInUseSkipsExternalRouteFleets(t *testing.T) {
	own := fleetFixture()
	own.Name, own.Namespace = "ours", "llm-route"
	own.Spec.Gateway.Namespace = "our-gateway"

	external := fleetFixture()
	external.Name, external.Namespace = "theirs", "llm-route"
	external.Spec.Gateway.Namespace = "platform-gateway"
	external.Spec.Gateway.ExternalRoute = "platform-gateway/platform-route-glm"

	r, _ := newConsumerReconciler(t, own, external)
	ns, err := r.gatewayNamespacesInUse(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !ns["our-gateway"] {
		t.Fatalf("a fleet with its own Ingress must still claim its gateway: %v", ns)
	}
	if ns["platform-gateway"] {
		t.Fatalf("a gateway-owned route must not make its namespace ours: %v", ns)
	}
}
