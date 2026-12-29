package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	routingv1 "autoconfig/api/v1alpha1"
)

// externalRouteRef: the name a WasmPlugin match rule uses for the gateway-owned route this
// fleet attaches to, or "" for a fleet that owns its own Ingress.
//
// The field is always written "<namespace>/<ingressName>" and normalized here, rather than
// asking whoever writes it to know Higress's own rule: Higress names a route from an Ingress
// INSIDE the gateway's namespace without the prefix, and from anywhere else with it. Getting
// that wrong produces a rule that matches nothing, with no error from the API server, from
// Higress or from this controller - the route simply never gets a decision table while the
// fleet reports a healthy sync. One format in, normalization inside.
func externalRouteRef(f *routingv1.ModelFleet) (string, error) {
	raw := strings.TrimSpace(f.Spec.Gateway.ExternalRoute)
	if raw == "" {
		return "", nil
	}
	ns, name, ok := strings.Cut(raw, "/")
	if !ok || ns == "" || name == "" || strings.Contains(name, "/") {
		return "", fmt.Errorf("gateway.externalRoute %q: write it as \"<namespace>/<ingressName>\", "+
			"naming the Ingress the gateway owns; the controller drops the namespace itself "+
			"where Higress expects a bare name", raw)
	}
	if ns == gatewayNamespace(f) {
		return name, nil
	}
	return ns + "/" + name, nil
}

// checkExternalRouteSpec refuses the spec fields that cannot mean anything once the gateway
// owns the route, and requires the field in the one case where leaving it out would WEAKEN a
// route rather than leave it alone.
//
// Refusing beats ignoring. A fleet carrying authConsumers on an install that does not manage
// key-auth has an allow-list nothing reads: it looks like access control, it is a comment.
func (r *ModelFleetReconciler) checkExternalRouteSpec(fleet *routingv1.ModelFleet, external bool) error {
	g := &fleet.Spec.Gateway
	var refused []string
	if external && r.Plugins.ManagesPlugin(pluginKeyAuth) {
		// The allow-list would be ours on a route that is not. Taking the fleet off that route
		// withdraws it, the route stays live, and with global_auth false a route with no rule
		// is open - and there is no order of operations that avoids it, because the Ingress is
		// not ours to delete first.
		return fmt.Errorf("gateway.externalRoute is not accepted on this install: it manages %s, "+
			"and a route somebody else owns has to keep its own caller authentication after this "+
			"fleet leaves it. Run with --managed-plugins naming only what is yours on that "+
			"gateway (for example %s,%s)", pluginKeyAuth, pluginBackendRouter, pluginStreamGuard)
	}
	if external {
		if g.Service != "" {
			refused = append(refused, "gateway.service (the gateway's own Ingress chooses the backend)")
		}
	}
	// These three are refused by what the install manages, not by externalRoute: a standalone
	// install with a narrowed plugin set has the same problem.
	if len(g.AuthConsumers) > 0 && !r.Plugins.ManagesPlugin(pluginKeyAuth) {
		refused = append(refused, "gateway.authConsumers (this install does not manage "+
			pluginKeyAuth+", so nothing reads the allow-list)")
	}
	if g.UpstreamAuthSecretRef != "" && !r.Plugins.ManagesPlugin(pluginAIProxy) {
		refused = append(refused, "gateway.upstreamAuthSecretRef (this install does not manage "+
			pluginAIProxy+", so no credential is rendered anywhere)")
	}
	if g.StreamGuard != nil && !r.Plugins.ManagesPlugin(pluginStreamGuard) {
		refused = append(refused, "gateway.streamGuard (this install does not manage "+
			pluginStreamGuard+")")
	}
	if len(refused) > 0 {
		return fmt.Errorf("fields that have no effect on this install: %s", strings.Join(refused, "; "))
	}
	// The one combination that is worse than inert. With key-auth unmanaged and no external
	// route, this controller still creates llm-fleet-<name> and writes no key-auth rule for
	// it - and the gateway runs with global_auth false, so a route with no rule is OPEN, not
	// denied. Publishing that is worse than publishing nothing.
	if !external && !r.Plugins.ManagesPlugin(pluginKeyAuth) {
		return fmt.Errorf("gateway.externalRoute is required on this install: it does not manage %s, "+
			"so an Ingress created here would be published with no allow-list - and this gateway "+
			"denies nothing by default, which makes that an open route rather than a closed one. "+
			"Name the route the gateway owns", pluginKeyAuth)
	}
	return nil
}

// noteGuard records the repetition guard's outcome for this route. The last answer wins: a
// round starts from what it is about to try and corrects that with what happened.
func (rend *fleetRender) noteGuard(active bool, reason, msg string) {
	rend.guardActive, rend.guardReason, rend.guardMsg = active, reason, msg
}

// streamGuardCondition: the guard's state as a condition, or no condition at all when this
// round never got as far as deciding.
//
// Unknown is deliberately not reported as False: "the guard is off" and "we did not get to
// look" are different facts, and an alert that cannot tell them apart fires on every failed
// reconcile.
func streamGuardCondition(rend *fleetRender) (metav1.ConditionStatus, string, string, bool) {
	if rend == nil || rend.guardReason == "" {
		return metav1.ConditionUnknown, "", "", false
	}
	st := metav1.ConditionFalse
	if rend.guardActive {
		st = metav1.ConditionTrue
	}
	return st, rend.guardReason, rend.guardMsg, true
}

// allowedFleetAnnotation, on the Ingress externalRoute names, is its owner's consent:
// "<namespace>/<name>" of the one fleet that may attach to it.
//
// One, because a plugin rule is replaced whole: two fleets on a route would overwrite each
// other's decision table every resync.
const allowedFleetAnnotation = "routing.modelsphere.dev/allowed-fleet"

// attachExternalRoute checks that this fleet may write to the route it names, and records in
// status what is about to be written there. Nothing may be written before it returns nil.
func (r *ModelFleetReconciler) attachExternalRoute(ctx context.Context, rend *fleetRender) (*routingv1.AppliedExternalRoute, error) {
	const unchanged = "(nothing was written; any rules this fleet already has on the gateway are unchanged)"
	fleet := rend.fleet
	raw := fleet.Spec.Gateway.ExternalRoute
	ns, name, _ := strings.Cut(strings.TrimSpace(raw), "/") // shape checked by externalRouteRef

	var ing networkingv1.Ingress
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &ing); err != nil {
		if isAbsent(err) {
			// A rule naming a route that does not exist is accepted everywhere and matches
			// nothing, so this is the only place a typo can be caught.
			return nil, fmt.Errorf("gateway.externalRoute %q: there is no such Ingress %s", raw, unchanged)
		}
		return nil, fmt.Errorf("gateway.externalRoute %q: %w", raw, err)
	}
	if ing.Labels["app.kubernetes.io/managed-by"] == "autoconfig" {
		return nil, fmt.Errorf("gateway.externalRoute %q is an Ingress this controller publishes "+
			"itself, for another fleet or a bound model name; name a route the gateway's owner "+
			"publishes %s", raw, unchanged)
	}
	switch allowed := strings.TrimSpace(ing.Annotations[allowedFleetAnnotation]); allowed {
	case fleetRef(fleet):
	case "":
		// Not treated as a revocation. An annotation goes missing by accident - a re-apply of
		// a manifest that never had it - and taking a live model down over that is worse than
		// leaving its last table in place and saying so.
		return nil, fmt.Errorf("gateway.externalRoute %q does not allow this fleet: its owner has "+
			"to annotate that Ingress with %s: %s %s", raw, allowedFleetAnnotation, fleetRef(fleet), unchanged)
	default:
		// Somebody else's name is a decision, and the fleet it names cannot have the route
		// until this one lets go of it.
		if err := r.releaseExternalRoute(ctx, fleet, rend.ingressRef); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("gateway.externalRoute %q now allows ModelFleet %s, not this one, so "+
			"this fleet's rules have been taken off it", raw, allowed)
	}

	// Held by a fleet that still has rules there. Read live for the reason Reconcile does: the
	// entry is what makes a rule theirs.
	gwNS := gatewayNamespace(fleet)
	var fleets routingv1.ModelFleetList
	if err := r.reader().List(ctx, &fleets); err != nil {
		return nil, fmt.Errorf("list ModelFleets to see who holds the external route: %w", err)
	}
	for i := range fleets.Items {
		other := &fleets.Items[i]
		if other.Namespace == fleet.Namespace && other.Name == fleet.Name {
			continue
		}
		if findExternalRoute(other, gwNS, rend.ingressRef) != nil {
			return nil, fmt.Errorf("gateway.externalRoute %q still carries rules of ModelFleet %s; "+
				"this fleet takes it over once that one has withdrawn them %s", raw, fleetRef(other), unchanged)
		}
	}

	want := routingv1.AppliedExternalRoute{GatewayNamespace: gwNS, Route: rend.ingressRef,
		Plugins: r.plannedPlugins(rend)}
	// Recorded as the union with what was there: a plugin about to be withdrawn is still
	// carrying our rule until it has been.
	claim := *want.DeepCopy()
	routes := []routingv1.AppliedExternalRoute{}
	for _, a := range fleet.Status.AppliedExternalRoutes {
		if a.GatewayNamespace == gwNS && a.Route == rend.ingressRef {
			claim.Plugins = append(claim.Plugins, a.Plugins...)
			continue
		}
		routes = append(routes, a)
	}
	slices.Sort(claim.Plugins)
	claim.Plugins = slices.Compact(claim.Plugins)
	if err := r.saveExternalRoutes(ctx, fleet, append(routes, claim)); err != nil {
		return nil, err
	}
	return &want, nil
}

// plannedPlugins: the plugins this round means to leave a rule in, sorted. Refused passthrough
// entries are not among them, so they never become something teardown would "take back".
func (r *ModelFleetReconciler) plannedPlugins(rend *fleetRender) []string {
	extra := rend.fleet.Spec.Gateway.ExtraPlugins
	rendered := r.renderedPlugins()
	builtin := map[string]bool{}
	for _, p := range fleetPlugins() {
		builtin[p.name] = true
	}
	var out []string
	for _, p := range r.Plugins.builtins() {
		if _, overridden := extra[p.name]; overridden && !rendered[p.name] {
			continue // counted below
		}
		if p.bound {
			continue // a bound route is an Ingress of ours
		}
		if cfg, err := p.config(rend); err != nil || cfg != nil {
			out = append(out, p.name)
		}
	}
	for name := range extra {
		if !rendered[name] && (builtin[name] || r.Plugins.allowsExtra(name)) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// releaseExternalRoutes withdraws this fleet's rules from every external route status records,
// except what keep says belongs there, and forgets each entry once its rules are gone. nil
// keeps nothing.
func (r *ModelFleetReconciler) releaseExternalRoutes(ctx context.Context, fleet *routingv1.ModelFleet,
	keep *routingv1.AppliedExternalRoute) error {
	return r.releaseWhere(ctx, fleet, func(a routingv1.AppliedExternalRoute, plugin string) bool {
		return keep == nil || a.GatewayNamespace != keep.GatewayNamespace || a.Route != keep.Route ||
			!slices.Contains(keep.Plugins, plugin)
	})
}

// releaseExternalRoute releases one route, in the gateway namespace the spec names.
func (r *ModelFleetReconciler) releaseExternalRoute(ctx context.Context, fleet *routingv1.ModelFleet, route string) error {
	return r.releaseWhere(ctx, fleet, func(a routingv1.AppliedExternalRoute, _ string) bool {
		return a.GatewayNamespace == gatewayNamespace(fleet) && a.Route == route
	})
}

func (r *ModelFleetReconciler) releaseWhere(ctx context.Context, fleet *routingv1.ModelFleet,
	release func(a routingv1.AppliedExternalRoute, plugin string) bool) error {
	var errs []string
	left := []routingv1.AppliedExternalRoute{}
	for _, a := range fleet.Status.AppliedExternalRoutes {
		at := &fleetRender{fleet: fleet, external: true, ingressRef: a.Route, gatewayNS: a.GatewayNamespace}
		var plugins []string
		for _, name := range a.Plugins {
			if release(a, name) {
				err := r.upsertMatchRule(ctx, at, fleetPlugin{name: name}, nil)
				if err == nil || isAbsent(err) {
					continue
				}
				errs = append(errs, fmt.Sprintf("%s in %s for route %q: %v", name, a.GatewayNamespace, a.Route, err))
			}
			plugins = append(plugins, name)
		}
		if len(plugins) > 0 {
			a.Plugins = plugins
			left = append(left, a)
		}
	}
	if err := r.saveExternalRoutes(ctx, fleet, left); err != nil {
		errs = append(errs, err.Error())
	}
	if len(errs) > 0 {
		return fmt.Errorf("withdraw rules from external routes: %s", strings.Join(errs, "; "))
	}
	return nil
}

// saveExternalRoutes writes status.appliedExternalRoutes alone, now. Not left to
// setFleetStatus, which logs a failed write and carries on: this one has to be on the object
// before any rule is on the gateway.
func (r *ModelFleetReconciler) saveExternalRoutes(ctx context.Context, fleet *routingv1.ModelFleet,
	routes []routingv1.AppliedExternalRoute) error {
	if len(routes) == 0 {
		routes = nil
	}
	if equality.Semantic.DeepEqual(fleet.Status.AppliedExternalRoutes, routes) {
		return nil
	}
	before := fleet.DeepCopy()
	fleet.Status.AppliedExternalRoutes = routes
	if err := r.Status().Patch(ctx, fleet, client.MergeFrom(before)); err != nil {
		fleet.Status.AppliedExternalRoutes = before.Status.AppliedExternalRoutes
		return fmt.Errorf("record the external routes this fleet writes to: %w", err)
	}
	return nil
}

func findExternalRoute(fleet *routingv1.ModelFleet, gwNS, route string) *routingv1.AppliedExternalRoute {
	for i := range fleet.Status.AppliedExternalRoutes {
		if a := &fleet.Status.AppliedExternalRoutes[i]; a.GatewayNamespace == gwNS && a.Route == route {
			return a
		}
	}
	return nil
}

// holdsRule: does status say this fleet may have a rule in this plugin, on the external route
// it is attached to?
func holdsRule(rend *fleetRender, plugin string) bool {
	a := findExternalRoute(rend.fleet, gatewayNamespace(rend.fleet), rend.ingressRef)
	return a != nil && slices.Contains(a.Plugins, plugin)
}

func bindsOnly(item any, route string) bool {
	m, _ := item.(map[string]any)
	list, _, _ := unstructured.NestedStringSlice(m, "ingress")
	return len(list) == 1 && list[0] == route
}

// pluginsOnOwnRoute: every plugin that could have a rule bound to an Ingress this fleet
// publishes itself. The FULL built-in table, whatever this install manages today: the Ingress
// is named after the fleet, so a rule bound to it is ours, and one left from when the install
// managed more - ai-proxy's carries the upstream credential - is exactly what must not stay.
//
// key-auth last, so that if the Ingress is ever still live when this runs, the rule keeping it
// closed is the last to go.
func pluginsOnOwnRoute(fleet *routingv1.ModelFleet) []fleetPlugin {
	plugins := fleetPlugins()
	seen := map[string]bool{}
	for _, p := range plugins {
		seen[p.name] = true
	}
	add := func(name string) {
		if !seen[name] {
			plugins, seen[name] = append(plugins, fleetPlugin{name: name}), true
		}
	}
	for name := range fleet.Spec.Gateway.ExtraPlugins {
		add(name)
	}
	for _, name := range fleet.Status.AppliedExtraPlugins {
		add(name)
	}
	slices.SortStableFunc(plugins, func(a, b fleetPlugin) int {
		return cmp.Compare(btoi(a.name == pluginKeyAuth), btoi(b.name == pluginKeyAuth))
	})
	return plugins
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// withdrawOwnRoute takes this fleet's rules off the Ingresses it publishes itself, in the
// gateway namespace it uses now and the one it last synced to. Those Ingresses must be gone.
func (r *ModelFleetReconciler) withdrawOwnRoute(ctx context.Context, fleet *routingv1.ModelFleet) error {
	namespaces := []string{gatewayNamespace(fleet)}
	if old := fleet.Status.AppliedGatewayNamespace; old != "" && old != namespaces[0] {
		namespaces = append(namespaces, old)
	}
	var errs []string
	for _, ns := range namespaces {
		own := &fleetRender{fleet: fleet, gatewayNS: ns,
			ingressRef:      fleet.Namespace + "/" + ingressName(fleet),
			boundIngressRef: fleet.Namespace + "/" + boundIngressName(fleet)}
		for _, p := range pluginsOnOwnRoute(fleet) {
			if err := r.upsertMatchRule(ctx, own, p, nil); err != nil && !isAbsent(err) {
				errs = append(errs, fmt.Sprintf("%s in %s: %v", p.name, ns, err))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("withdraw rules from this fleet's own route: %s", strings.Join(errs, "; "))
	}
	return nil
}
