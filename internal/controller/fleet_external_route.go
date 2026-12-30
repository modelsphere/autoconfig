package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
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
	for _, own := range []string{ingressName(fleet), boundIngressName(fleet)} {
		if strings.TrimSpace(g.ExternalRoute) == fleet.Namespace+"/"+own {
			return fmt.Errorf("gateway.externalRoute %q is the name this controller gives this "+
				"fleet's own Ingress, which it takes down when the fleet moves to an external "+
				"route; the gateway's owner has to publish the route under another name", g.ExternalRoute)
		}
	}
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
		if !isFleetRef(allowed) {
			return nil, fmt.Errorf("gateway.externalRoute %q: its annotation %s is %q, which has to be "+
				"one \"<namespace>/<name>\" %s", raw, allowedFleetAnnotation, allowed, unchanged)
		}
		// releaseHandedOver has already let go of it.
		has := "has no rules on it"
		if findExternalRoute(fleet, gatewayNamespace(fleet), rend.ingressRef) != nil {
			has = "still has to withdraw its rules from it"
		}
		return nil, fmt.Errorf("gateway.externalRoute %q allows ModelFleet %s, not this one, which %s", raw, allowed, has)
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

	plugins, err := r.claimable(ctx, rend)
	if err != nil {
		return nil, fmt.Errorf("gateway.externalRoute %q: %w %s", raw, err, unchanged)
	}
	want := routingv1.AppliedExternalRoute{GatewayNamespace: gwNS, Route: rend.ingressRef, Plugins: plugins}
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

// claimable: the planned plugins this fleet can record as its own on the route, by name.
//
// One that is not installed, or whose own config cannot carry a rule, is left out: nothing will
// be written there, and a claim with no rule behind it is one that later deletes the owner's.
// One where the route ALREADY has a rule this fleet has no record of is refused. Rules are
// replaced whole, so writing ours would destroy it, and leaving would not bring it back. Unless
// the route works without ours: this runs every round, and refusing then would keep a drained
// member's traffic coming over a guard the owner added later.
func (r *ModelFleetReconciler) claimable(ctx context.Context, rend *fleetRender) ([]string, error) {
	var out, taken []string
	for _, p := range r.plannedPlugins(rend) {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(wasmPluginGVK)
		if err := r.reader().Get(ctx, types.NamespacedName{Namespace: gatewayNamespace(rend.fleet), Name: p.name}, obj); err != nil {
			if isAbsent(err) {
				continue
			}
			return nil, fmt.Errorf("read plugin %s: %w", p.name, err)
		}
		if !holdsRule(rend, p.name) {
			rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
			if err != nil {
				return nil, fmt.Errorf("read plugin %s: matchRules: %w", p.name, err)
			}
			if slices.ContainsFunc(rules, func(item any) bool { return ruleBindsTo(item, rend.ingressRef) }) {
				if p.yields {
					if rend.ownersRule == nil {
						rend.ownersRule = map[string]bool{}
					}
					rend.ownersRule[p.name] = true
				} else {
					taken = append(taken, p.name)
				}
				continue
			}
		}
		if p.unusable != nil && p.unusable(obj) != "" {
			continue
		}
		out = append(out, p.name)
	}
	if len(taken) > 0 {
		return nil, fmt.Errorf("the route already has a rule this fleet did not write in %s; its "+
			"owner has to remove it first, or this fleet has to stop configuring that plugin",
			strings.Join(taken, ", "))
	}
	return out, nil
}

// plannedPlugins: the plugins this round means to leave a rule in, sorted by name. One it will
// refuse to write - not allowed, or a config that does not render - is not among them unless its
// last good rule is still there: a claim with no rule behind it is one that later takes the
// owner's.
func (r *ModelFleetReconciler) plannedPlugins(rend *fleetRender) []fleetPlugin {
	extra := rend.fleet.Spec.Gateway.ExtraPlugins
	rendered := r.renderedPlugins()
	var out []fleetPlugin
	for _, p := range r.Plugins.builtins() {
		if _, overridden := extra[p.name]; overridden && !rendered[p.name] {
			continue // counted below
		}
		if p.bound {
			continue // a bound route is an Ingress of ours
		}
		if cfg, err := p.config(rend); (err == nil && cfg != nil) || (err != nil && holdsRule(rend, p.name)) {
			out = append(out, p)
		}
	}
	for name := range extra {
		if _, err := passthroughConfig(rend.fleet, name); r.mayPassThrough(name) && (err == nil || holdsRule(rend, name)) {
			out = append(out, fleetPlugin{name: name})
		}
	}
	slices.SortFunc(out, func(a, b fleetPlugin) int { return cmp.Compare(a.name, b.name) })
	return out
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

// releaseHandedOver releases every recorded route whose owner's annotation now names another
// fleet, wherever the spec points. Naming somebody else is a decision; a missing annotation or
// Ingress, or a value that names no single fleet, is not, and leaves the rules in place.
//
// The note says what became of them, for whatever this round goes on to report.
func (r *ModelFleetReconciler) releaseHandedOver(ctx context.Context, fleet *routingv1.ModelFleet) string {
	handed := map[string]bool{}
	var names []string
	note := ""
	for _, a := range fleet.Status.AppliedExternalRoutes {
		ns, name, ok := strings.Cut(a.Route, "/")
		if !ok {
			ns, name = a.GatewayNamespace, a.Route // Higress's spelling inside the gateway's namespace
		}
		var ing networkingv1.Ingress
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &ing); err != nil {
			if !isAbsent(err) {
				note += fmt.Sprintf("; could not see who external route %s/%s allows: %v", ns, name, err)
			}
			continue
		}
		if allowed := strings.TrimSpace(ing.Annotations[allowedFleetAnnotation]); isFleetRef(allowed) && allowed != fleetRef(fleet) {
			handed[a.GatewayNamespace+"\x00"+a.Route] = true
			names = append(names, ns+"/"+name)
		}
	}
	if len(handed) == 0 {
		return note
	}
	err := r.releaseWhere(ctx, fleet, func(a routingv1.AppliedExternalRoute, _ string) bool {
		return handed[a.GatewayNamespace+"\x00"+a.Route]
	})
	if err != nil {
		return note + fmt.Sprintf("; the owner of %s now allows another fleet, but this fleet's rules "+
			"there could not all be withdrawn: %v", strings.Join(names, ", "), err)
	}
	return note + "; this fleet's rules on " + strings.Join(names, ", ") + " were withdrawn first, " +
		"because its owner now allows another fleet"
}

// isFleetRef: "<namespace>/<name>", once.
func isFleetRef(s string) bool {
	ns, name, ok := strings.Cut(s, "/")
	return ok && len(validation.IsDNS1123Label(ns)) == 0 && len(validation.IsDNS1123Subdomain(name)) == 0
}

// servedNowhere: the fleet has rules on no external route and publishes none of its own.
func (r *ModelFleetReconciler) servedNowhere(ctx context.Context, fleet *routingv1.ModelFleet) bool {
	if len(fleet.Status.AppliedExternalRoutes) > 0 {
		return false
	}
	var ing networkingv1.Ingress
	err := r.Get(ctx, types.NamespacedName{Namespace: fleet.Namespace, Name: ingressName(fleet)}, &ing)
	return isAbsent(err) || (err == nil && !madeByUs(&ing, fleet))
}

// madeByUs: did this controller create the Ingress that has one of this fleet's names?
func madeByUs(ing *networkingv1.Ingress, fleet *routingv1.ModelFleet) bool {
	return ing.Labels["app.kubernetes.io/managed-by"] == "autoconfig" || metav1.IsControlledBy(ing, fleet)
}

// allMembersDisabled: "take this model offline", and the only way to mean it is to stop
// publishing the route. The plugin cannot express "serve nobody": when nothing is selectable it
// routes to `default` unconditionally - not even `enabled: false` stops it. Leaving the route
// up would send 100% of traffic to a member someone had just drained, and on a single-member
// fleet the kill switch would do nothing at all.
func allMembersDisabled(fleet *routingv1.ModelFleet) bool {
	return len(fleet.Spec.Members) > 0 && !slices.ContainsFunc(fleet.Spec.Members,
		func(m routingv1.FleetMember) bool { return !m.Disabled })
}

// offlineRender: enough for the status of a fleet whose members are all disabled and whose spec
// does not resolve.
func offlineRender(fleet *routingv1.ModelFleet) *fleetRender {
	rend := &fleetRender{fleet: fleet, modelName: fleet.Spec.ModelName, defaultMember: fleet.Spec.DefaultMember,
		external: fleet.Spec.Gateway.ExternalRoute != "", appliedExtras: fleet.Status.AppliedExtraPlugins}
	if rend.modelName == "" {
		rend.modelName = fleet.Name
	}
	if rend.defaultMember == "" {
		rend.defaultMember = fleet.Spec.Members[0].Name
	}
	return rend
}

// withdrawUnmanaged takes the rules of built-in plugins this install has STOPPED managing off
// the fleet's own route: ai-proxy's carries the upstream credential, and would stay there
// without ever being rotated again.
//
// Only what a previous sync recorded. A plugin this install never managed may well have a rule
// for this Ingress - written by whoever does manage it.
func (r *ModelFleetReconciler) withdrawUnmanaged(ctx context.Context, rend *fleetRender) error {
	var errs []string
	for _, p := range fleetPlugins() {
		if r.Plugins.ManagesPlugin(p.name) || !slices.Contains(rend.fleet.Status.AppliedBuiltinPlugins, p.name) {
			continue
		}
		if err := r.upsertMatchRule(ctx, rend, p, nil); err != nil && !isAbsent(err) {
			errs = append(errs, fmt.Sprintf("%s: withdraw, no longer managed: %v", p.name, err))
			continue
		}
		rend.droppedBuiltins = append(rend.droppedBuiltins, p.name)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// ensureBuiltinRecord fills in status.appliedBuiltinPlugins before anything is written, and
// reports whether the record is there. A fleet reconciled before the field existed was so by a
// controller that managed all of them, and may have written some without ever completing a sync.
//
// It is not when the CRD in the cluster predates the field: `helm upgrade` does not touch crds/,
// and the API server drops what the schema does not have. Taking the missing record for an old
// fleet would then withdraw the gateway owner's rules again on every round.
func (r *ModelFleetReconciler) ensureBuiltinRecord(ctx context.Context, fleet *routingv1.ModelFleet) (bool, error) {
	if len(fleet.Status.AppliedBuiltinPlugins) > 0 {
		return true, nil
	}
	saved := fleet.DeepCopy()
	if lacksBuiltinRecord(&fleet.Status) {
		saved.Status.AppliedBuiltinPlugins = knownNames()
	} else {
		saved.Status.AppliedBuiltinPlugins = r.appliedBuiltins(&fleet.Status, nil, true)
	}
	if err := r.Status().Patch(ctx, saved, client.MergeFrom(fleet)); err != nil {
		return false, fmt.Errorf("record the plugins this fleet may have rules in: %w", err)
	}
	fleet.Status.AppliedBuiltinPlugins = saved.Status.AppliedBuiltinPlugins
	fleet.ResourceVersion = saved.ResourceVersion
	return len(saved.Status.AppliedBuiltinPlugins) > 0, nil
}

// lacksBuiltinRecord: reconciled before, with no record of what that round managed.
func lacksBuiltinRecord(st *routingv1.ModelFleetStatus) bool {
	return len(st.AppliedBuiltinPlugins) == 0 && (st.AppliedGatewayNamespace != "" || len(st.Conditions) > 0)
}

// appliedBuiltins: the record after this round. A failed round may have written some rules, so it
// adds what is managed and drops only what it is known to have withdrawn.
func (r *ModelFleetReconciler) appliedBuiltins(st *routingv1.ModelFleetStatus, rend *fleetRender, synced bool) []string {
	if lacksBuiltinRecord(st) {
		return nil // the CRD does not store it; setting it would look like a change every round
	}
	var out []string
	if !synced {
		out = slices.DeleteFunc(slices.Clone(st.AppliedBuiltinPlugins), func(name string) bool {
			return rend != nil && slices.Contains(rend.droppedBuiltins, name)
		})
	}
	for _, p := range r.Plugins.builtins() {
		out = append(out, p.name)
	}
	slices.Sort(out)
	return slices.Compact(out)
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
	// On a copy: the response overwrites the object it is given, spec included, and the rest of
	// this round has to act on the spec it recorded these routes for.
	saved := fleet.DeepCopy()
	saved.Status.AppliedExternalRoutes = routes
	if err := r.Status().Patch(ctx, saved, client.MergeFrom(fleet)); err != nil {
		return fmt.Errorf("record the external routes this fleet writes to: %w", err)
	}
	fleet.Status.AppliedExternalRoutes = routes
	fleet.ResourceVersion = saved.ResourceVersion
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
// this render writes to?
func holdsRule(rend *fleetRender, plugin string) bool {
	ns := rend.gatewayNS
	if ns == "" {
		ns = gatewayNamespace(rend.fleet)
	}
	a := findExternalRoute(rend.fleet, ns, rend.ingressRef)
	return a != nil && slices.Contains(a.Plugins, plugin)
}

// coversOthers: the rule names an Ingress that is not one of this render's routes, so it was
// written by the gateway's owner: ours never do.
func coversOthers(item any, rend *fleetRender) bool {
	m, _ := item.(map[string]any)
	list, _, _ := unstructured.NestedStringSlice(m, "ingress")
	return slices.ContainsFunc(list, func(ref string) bool {
		return ref != rend.ingressRef && ref != rend.boundIngressRef
	})
}

// pluginsOnOwnRoute: every plugin that may carry a rule of ours bound to an Ingress this fleet
// publishes itself: the built-in ones this install manages or a previous sync recorded - one it
// has stopped managing, ai-proxy's with the upstream credential above all, must not stay - and
// the passthrough ones. A rule there in any other plugin is the gateway owner's.
//
// key-auth last, so that if the Ingress is ever still live when this runs, the rule keeping it
// closed is the last to go.
func (r *ModelFleetReconciler) pluginsOnOwnRoute(fleet *routingv1.ModelFleet) []fleetPlugin {
	var plugins []fleetPlugin
	seen := map[string]bool{}
	recorded := fleet.Status.AppliedBuiltinPlugins
	for _, p := range fleetPlugins() {
		if r.Plugins.ManagesPlugin(p.name) || slices.Contains(recorded, p.name) {
			plugins, seen[p.name] = append(plugins, p), true
		}
	}
	add := func(name string) {
		if !seen[name] {
			plugins, seen[name] = append(plugins, fleetPlugin{name: name}), true
		}
	}
	for name := range fleet.Spec.Gateway.ExtraPlugins {
		if r.mayPassThrough(name) {
			add(name)
		}
	}
	for _, name := range fleet.Status.AppliedExtraPlugins {
		add(name)
	}
	slices.SortStableFunc(plugins, func(a, b fleetPlugin) int {
		return cmp.Compare(btoi(a.name == pluginKeyAuth), btoi(b.name == pluginKeyAuth))
	})
	return plugins
}

// passthroughConfig: one gateway.extraPlugins entry, which has to be an object.
func passthroughConfig(fleet *routingv1.ModelFleet, name string) (map[string]any, error) {
	var raw map[string]any
	if err := json.Unmarshal(fleet.Spec.Gateway.ExtraPlugins[name].Raw, &raw); err != nil {
		return nil, fmt.Errorf("config is not an object: %w", err)
	}
	if raw == nil {
		// `plugin: null` unmarshals cleanly into a nil map, which downstream means "withdraw
		// our rule" - so an emptied entry would quietly take the plugin off a live route while
		// reporting a healthy sync. Declaring a plugin means giving it a config; removing the
		// key is how you take it away.
		return nil, errors.New("config is null; remove the key to withdraw the rule")
	}
	return raw, nil
}

// mayPassThrough: would a gateway.extraPlugins entry of this name be written?
func (r *ModelFleetReconciler) mayPassThrough(name string) bool {
	return !r.renderedPlugins()[name] && (slices.Contains(knownNames(), name) || r.Plugins.allowsExtra(name))
}

// hasRulesOn: is any rule that could be ours bound to this one of the fleet's Ingress names?
func (r *ModelFleetReconciler) hasRulesOn(ctx context.Context, fleet *routingv1.ModelFleet, ref string) (bool, error) {
	for _, ns := range distinctNamespaces(gatewayNamespace(fleet), fleet.Status.AppliedGatewayNamespace) {
		for _, p := range r.pluginsOnOwnRoute(fleet) {
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(wasmPluginGVK)
			if err := r.reader().Get(ctx, types.NamespacedName{Namespace: ns, Name: p.name}, obj); err != nil {
				if isAbsent(err) {
					continue
				}
				return false, err
			}
			rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
			if err != nil {
				return false, err
			}
			if slices.ContainsFunc(rules, func(item any) bool { return ruleBindsTo(item, ref) }) {
				return true, nil
			}
		}
	}
	return false, nil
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
		for _, p := range r.pluginsOnOwnRoute(fleet) {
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
