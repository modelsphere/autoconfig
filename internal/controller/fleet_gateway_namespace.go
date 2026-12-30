package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	routingv1 "autoconfig/api/v1alpha1"
)

// errNamespaceNotRecorded: the API server dropped status.appliedGatewayNamespaces.
var errNamespaceNotRecorded = errors.New("moving a fleet to another gateway namespace needs the " +
	"ModelFleet CRD of this version, and helm upgrade does not update CRDs: apply it with kubectl " +
	"apply --server-side")

// recordedNamespaces: the gateway namespaces that may hold rules for this fleet's own route.
// With no list - a fleet last written by an older version, or an older CRD - the namespace the
// last completed sync was in is all there is to go by.
func recordedNamespaces(fleet *routingv1.ModelFleet) []string {
	if len(fleet.Status.AppliedGatewayNamespaces) > 0 {
		return slices.Clone(fleet.Status.AppliedGatewayNamespaces)
	}
	if old := fleet.Status.AppliedGatewayNamespace; old != "" {
		return []string{old}
	}
	return nil
}

// ownRouteNamespaces: the recorded namespaces, and the one the spec names now.
func ownRouteNamespaces(fleet *routingv1.ModelFleet) []string {
	out, now := recordedNamespaces(fleet), gatewayNamespace(fleet)
	if !slices.Contains(out, now) {
		out = append(out, now)
	}
	return out
}

// recordGatewayNamespace puts the namespace this round is about to write to on the object,
// before the first rule is in it.
//
// An older CRD drops the field. A fleet that stays where it is needs no list, so only a move is
// refused: that is what would leave rules nothing remembers. One that has never completed a sync
// cannot be told from a new one there, and is let through.
func (r *ModelFleetReconciler) recordGatewayNamespace(ctx context.Context, fleet *routingv1.ModelFleet) error {
	now := gatewayNamespace(fleet)
	if slices.Contains(fleet.Status.AppliedGatewayNamespaces, now) {
		return nil
	}
	if err := r.saveGatewayNamespaces(ctx, fleet, ownRouteNamespaces(fleet)); err != nil {
		return err
	}
	if old := fleet.Status.AppliedGatewayNamespace; old != "" && old != now &&
		!slices.Contains(fleet.Status.AppliedGatewayNamespaces, now) {
		return errNamespaceNotRecorded
	}
	return nil
}

// saveGatewayNamespaces writes the list alone, now, for the reasons saveExternalRoutes gives.
// What is kept in memory is what the API server stored, which on an older CRD is nothing.
func (r *ModelFleetReconciler) saveGatewayNamespaces(ctx context.Context, fleet *routingv1.ModelFleet, list []string) error {
	if len(list) == 0 {
		list = nil
	}
	if slices.Equal(fleet.Status.AppliedGatewayNamespaces, list) {
		return nil
	}
	saved := fleet.DeepCopy()
	saved.Status.AppliedGatewayNamespaces = list
	if err := r.Status().Patch(ctx, saved, client.MergeFrom(fleet)); err != nil {
		return fmt.Errorf("record the gateway namespaces this fleet writes to: %w", err)
	}
	fleet.Status.AppliedGatewayNamespaces = saved.Status.AppliedGatewayNamespaces
	fleet.ResourceVersion = saved.ResourceVersion
	return nil
}

// oldGatewayNamespaces: the recorded namespaces other than the one the spec names now.
func oldGatewayNamespaces(fleet *routingv1.ModelFleet) []string {
	return slices.DeleteFunc(recordedNamespaces(fleet), func(ns string) bool {
		return ns == gatewayNamespace(fleet)
	})
}

func unionSorted(a, b []string) []string {
	out := slices.Concat(a, b)
	slices.Sort(out)
	return slices.Compact(out)
}

// withdrawFromOldGatewayNamespaces takes this fleet's rules out of every gateway namespace it
// has written to except the one it uses now. The spec only ever says where it is now, so
// without this the old rules stay bound to this fleet's Ingress reference for good - ai-proxy's
// with the upstream key in it.
//
// Only once the current namespace has all of its rules. The Ingress is live throughout, and
// taking the old key-auth rule away before the new one is in leaves it open for as long as the
// new one cannot be written.
func (r *ModelFleetReconciler) withdrawFromOldGatewayNamespaces(ctx context.Context, fleet *routingv1.ModelFleet) error {
	if err := r.withdrawOwnRulesIn(ctx, fleet, oldGatewayNamespaces(fleet)); err != nil {
		return fmt.Errorf("the rules in a previous gateway namespace could not be withdrawn: %w", err)
	}
	return nil
}

// withdrawOwnRoute takes this fleet's rules off the Ingresses it publishes itself, in every
// gateway namespace they may be in. Those Ingresses must be gone.
func (r *ModelFleetReconciler) withdrawOwnRoute(ctx context.Context, fleet *routingv1.ModelFleet) error {
	if err := r.withdrawOwnRulesIn(ctx, fleet, ownRouteNamespaces(fleet)); err != nil {
		return fmt.Errorf("withdraw rules from this fleet's own route: %w", err)
	}
	return nil
}

// withdrawOwnRulesIn withdraws the rules for this fleet's own route from these namespaces, and
// drops from the record the ones that came clean.
func (r *ModelFleetReconciler) withdrawOwnRulesIn(ctx context.Context, fleet *routingv1.ModelFleet, namespaces []string) error {
	var errs, clean []string
	for _, ns := range namespaces {
		own := &fleetRender{fleet: fleet, gatewayNS: ns,
			ingressRef:      fleet.Namespace + "/" + ingressName(fleet),
			boundIngressRef: fleet.Namespace + "/" + boundIngressName(fleet)}
		failed := false
		for _, p := range r.pluginsOnOwnRoute(fleet) { // key-auth comes last
			if failed && p.name == pluginKeyAuth {
				// After a move the Ingress is still live, and that gateway may still serve it:
				// without this rule it would be open, with ai-proxy's upstream key attached.
				continue
			}
			if err := r.upsertMatchRule(ctx, own, p, nil); err != nil && !isAbsent(err) {
				errs, failed = append(errs, fmt.Sprintf("%s in %s: %v", p.name, ns, err)), true
			}
		}
		if !failed {
			clean = append(clean, ns)
		}
	}
	left := slices.DeleteFunc(slices.Clone(fleet.Status.AppliedGatewayNamespaces), func(ns string) bool {
		return slices.Contains(clean, ns)
	})
	if err := r.saveGatewayNamespaces(ctx, fleet, left); err != nil {
		errs = append(errs, err.Error())
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}
