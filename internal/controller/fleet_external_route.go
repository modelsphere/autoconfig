package controller

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

// checkExternalRouteIsUnique refuses a fleet that targets a route another fleet already has.
//
// upsertMatchRule identifies a rule by the route it binds to and replaces it whole, so two
// fleets on one route do not merge: each resync one of them overwrites the other's decision
// table, and the gateway is served whichever table was written last. Nothing about that is
// visible on either object.
//
// The incumbent wins - the older creationTimestamp, as checkModelNameIsUnique does it - so
// the fleet that is already serving traffic is the one that keeps it. A second fleet pointed
// at a live route is a mistake being made, not a handover being performed.
func (r *ModelFleetReconciler) checkExternalRouteIsUnique(ctx context.Context, fleet *routingv1.ModelFleet, ref string) error {
	if ref == "" {
		return nil
	}
	var fleets routingv1.ModelFleetList
	if err := r.List(ctx, &fleets); err != nil {
		return fmt.Errorf("list ModelFleets to check the external route is unique: %w", err)
	}
	for i := range fleets.Items {
		other := &fleets.Items[i]
		if other.Name == fleet.Name && other.Namespace == fleet.Namespace {
			continue
		}
		if !other.DeletionTimestamp.IsZero() {
			continue
		}
		otherRef, err := externalRouteRef(other)
		if err != nil || otherRef != ref {
			continue
		}
		// Same route only counts when it is the same gateway: two gateways can each own an
		// Ingress of that name, and their plugin objects are different objects.
		if gatewayNamespace(other) != gatewayNamespace(fleet) {
			continue
		}
		if olderThan(other, fleet) {
			return fmt.Errorf("gateway.externalRoute %q is already used by ModelFleet %s/%s, "+
				"which was created first: the rule for a route is replaced whole, so both "+
				"fleets would overwrite each other's decision table every resync. Point this "+
				"fleet at a route of its own", fleet.Spec.Gateway.ExternalRoute, other.Namespace, other.Name)
		}
	}
	return nil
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

// noteGuard records the repetition guard's outcome for this route, first answer wins.
//
// First rather than last so that a reason established before the render loop - the install
// does not manage the plugin, or this fleet passes it through itself - is not overwritten by
// what the loop would have said about a rule it never wrote.
func (rend *fleetRender) noteGuard(active bool, reason, msg string) {
	if rend.guardReason != "" {
		return
	}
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

// withdrawFromOwnRoute takes this fleet's rules off the Ingress IT used to publish, after
// spec.gateway.externalRoute moved it onto one the gateway owns.
//
// The Ingress itself is deleted by the reconcile loop before this runs. Its rules would
// otherwise stay on the gateway for good: nothing names them any more, and status records the
// external route rather than the one that was left behind.
func (r *ModelFleetReconciler) withdrawFromOwnRoute(ctx context.Context, rend *fleetRender) error {
	if !rend.external {
		return nil
	}
	own := &fleetRender{
		fleet:           rend.fleet,
		ingressRef:      rend.fleet.Namespace + "/" + ingressName(rend.fleet),
		boundIngressRef: rend.fleet.Namespace + "/" + boundIngressName(rend.fleet),
		gatewayNS:       rend.gatewayNS,
	}
	var errs []string
	for _, p := range r.Plugins.pluginsEverWritten(rend.fleet) {
		if err := r.upsertMatchRule(ctx, own, p, nil); err != nil && !isAbsent(err) {
			errs = append(errs, fmt.Sprintf("%s: %v", p.name, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("withdraw rules from the route this fleet published before it was "+
			"moved onto a gateway-owned one: %s", strings.Join(errs, "; "))
	}
	return nil
}
