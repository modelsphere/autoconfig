package controller

import (
	"fmt"
	"sort"
	"strings"

	routingv1 "autoconfig/api/v1alpha1"
)

// PluginPolicy: which gateway plugins THIS INSTALLATION writes, and which plugins a fleet may
// pass through. It is install-level rather than per fleet because it describes who owns the
// gateway, and a gateway cannot be half owned: two fleets on one gateway disagreeing about
// who writes key-auth is not a state anything can resolve.
//
// The zero value is a standalone install - every built-in managed, any passthrough accepted -
// which is the behaviour this controller has always had.
//
// What it does NOT decide is whether a fleet creates its own Ingress. That is per fleet
// (spec.gateway.externalRoute), because the route a fleet attaches to is the fleet's own
// fact. The two knobs were one "shared gateway mode" in the first draft of this, and that
// conflated an install-wide ownership boundary with a per-object address.
type PluginPolicy struct {
	// Managed: the built-in plugins this install writes, by name. Nil means every one of
	// them.
	//
	// Narrowing it is not the same as tolerating a missing plugin. On a platform-owned
	// gateway those plugins EXIST, so the "it is there, so edit its rule" path runs: a nil
	// config makes upsertMatchRule DELETE the platform's key-auth or ai-proxy rule for this
	// route, and ai-statistics is overwritten unconditionally. Opting out therefore has to
	// mean the entry is not in the table at all.
	Managed map[string]bool
	// ExtraRestricted: gateway.extraPlugins is limited to ExtraAllowed. False - the zero
	// value - accepts any plugin that is not a built-in, as before.
	//
	// extraPlugins exists so that a plugin this controller knows nothing about can be
	// configured without a release of this controller, and on a standalone gateway the fleet
	// author owning that decision is right. On a shared gateway it is not: the names in
	// reach include the platform's own model-router, model-binding and whatever auth or
	// rate-limit plugins it runs. What changes there is WHO decides, not whether anyone does,
	// so the decision moves to the install instead of being removed.
	ExtraRestricted bool
	// ExtraAllowed: the non-built-in plugin names this install permits in extraPlugins. Read
	// only when ExtraRestricted is set; empty then means none.
	ExtraAllowed map[string]bool
}

// ParsePluginPolicy builds the policy from the two flags. An unrecognised name is an error
// rather than an ignored entry: a typo like "ai-statistic" would otherwise read as "do not
// manage ai-statistics", silently dropping token accounting for every route on this install,
// with nothing anywhere to say so.
func ParsePluginPolicy(managed, extraAllowed string) (PluginPolicy, error) {
	var p PluginPolicy
	known := map[string]bool{}
	for _, fp := range fleetPlugins() {
		known[fp.name] = true
	}
	if s := strings.TrimSpace(managed); s != "" && s != "all" {
		p.Managed = map[string]bool{}
		for _, name := range splitNames(s) {
			if !known[name] {
				return p, fmt.Errorf("--managed-plugins: %q is not a plugin this controller "+
					"renders; it is one of %s (a name outside that set would silently mean "+
					"\"do not manage\" a plugin that is in it)", name, strings.Join(knownNames(), ", "))
			}
			p.Managed[name] = true
		}
		// The backend router is the table every split is read from. Without its rule a fleet
		// publishes nothing at all, so a controller left running with it excluded would
		// reconcile fleets that route no traffic and report them synced.
		if !p.Managed[pluginBackendRouter] {
			return p, fmt.Errorf("--managed-plugins must include %s: it carries the decision "+
				"table, so a fleet without its rule routes nothing. To run this install "+
				"without ModelFleet at all, do not install the ModelFleet CRD", pluginBackendRouter)
		}
	}
	switch s := strings.TrimSpace(extraAllowed); s {
	case "", "any":
		// Any non-built-in name, as before.
	case "none":
		p.ExtraRestricted, p.ExtraAllowed = true, map[string]bool{}
	default:
		p.ExtraRestricted, p.ExtraAllowed = true, map[string]bool{}
		for _, name := range splitNames(s) {
			if known[name] {
				return p, fmt.Errorf("--extra-plugins-allowed: %q is rendered by this "+
					"controller, so it is never a passthrough plugin; this flag governs the "+
					"names extraPlugins may carry, which are the ones it does not render", name)
			}
			p.ExtraAllowed[name] = true
		}
	}
	return p, nil
}

func splitNames(s string) []string {
	out := []string{}
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func knownNames() []string {
	seen := map[string]bool{}
	out := []string{}
	for _, fp := range fleetPlugins() {
		if !seen[fp.name] {
			out, seen[fp.name] = append(out, fp.name), true
		}
	}
	sort.Strings(out)
	return out
}

// ManagesPlugin: does this install write this built-in plugin's rules? Exported because the
// startup gate on the consumer-side controllers is the same question, asked from main.
func (p PluginPolicy) ManagesPlugin(name string) bool {
	return p.Managed == nil || p.Managed[name]
}

// builtins: the built-in table, narrowed to what this install manages. Everything that writes
// or withdraws a rule goes through this rather than fleetPlugins() directly.
func (p PluginPolicy) builtins() []fleetPlugin {
	all := fleetPlugins()
	if p.Managed == nil {
		return all
	}
	out := make([]fleetPlugin, 0, len(all))
	for _, fp := range all {
		if p.Managed[fp.name] {
			out = append(out, fp)
		}
	}
	return out
}

// allowsExtra: may a fleet pass this plugin through? Built-ins are refused here as well as by
// renderedPlugins, so narrowing Managed cannot open one up.
func (p PluginPolicy) allowsExtra(name string) bool {
	if !p.ExtraRestricted {
		return true
	}
	return p.ExtraAllowed[name]
}

// extraAllowance: the flag's value in words, for the message a refusal carries.
func (p PluginPolicy) extraAllowance() string {
	if !p.ExtraRestricted {
		return "any"
	}
	if len(p.ExtraAllowed) == 0 {
		return "none"
	}
	out := make([]string, 0, len(p.ExtraAllowed))
	for name := range p.ExtraAllowed {
		out = append(out, name)
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

// pluginsEverWritten: every plugin this fleet could have a rule in - the built-ins this
// install manages, the passthrough keys in the spec, and the ones status says were written.
// Used wherever rules have to be taken back rather than written.
//
// It starts from the MANAGED built-ins: withdrawing from a plugin this install does not
// manage would delete the platform's own rule for this route, which is the same mistake as
// writing one.
//
// The names from status are kept whatever the current policy says. A rule written while the
// policy was wider is still live on the gateway, and forgetting it there is how a rule
// outlives the object that asked for it.
func (p PluginPolicy) pluginsEverWritten(fleet *routingv1.ModelFleet) []fleetPlugin {
	plugins := p.builtins()
	seen := map[string]bool{}
	for _, fp := range plugins {
		seen[fp.name] = true
	}
	for name := range fleet.Spec.Gateway.ExtraPlugins {
		if !seen[name] {
			plugins, seen[name] = append(plugins, fleetPlugin{name: name}), true
		}
	}
	for _, name := range fleet.Status.AppliedExtraPlugins {
		if !seen[name] {
			plugins, seen[name] = append(plugins, fleetPlugin{name: name}), true
		}
	}
	return plugins
}
