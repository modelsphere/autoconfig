package controller

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/sink"
)

// Per-consumer model bindings (APIConsumer.spec.models). See sink/bindings.go for the plan
// itself; this file loads its inputs, and names the objects both reconcilers write.

const (
	// fleetHeader: the model-binding plugin writes the resolved fleet ("ns/name") into it, and
	// a fleet's bound route matches on it. The gateway chart strips any client copy.
	fleetHeader = "x-higress-llm-fleet"
	// bindingPlugin: the WasmPlugin that resolves (consumer, name) -> fleet on a name route.
	bindingPlugin = "model-binding"
)

// boundIngressName: the fleet's second route, reached only through a binding. Same backend
// and rules as the direct route; it matches on fleetHeader instead of the model name.
func boundIngressName(f *routingv1.ModelFleet) string { return ingressName(f) + "-bound" }

func fleetRef(f *routingv1.ModelFleet) string { return f.Namespace + "/" + f.Name }

func effectiveModelName(f *routingv1.ModelFleet) string {
	if f.Spec.ModelName != "" {
		return f.Spec.ModelName
	}
	return f.Name
}

// bindingPlan resolves the bindings of every consumer on gateway gwNS, from the cache.
//
// A cluster without the APIConsumer CRD (an autoconfig upgraded before its CRDs) has no
// bindings, which is exactly today's behaviour - not an error that would stop every fleet
// from publishing.
func bindingPlan(ctx context.Context, c client.Reader, gwNS string) (sink.BindingPlan, error) {
	var consumers routingv1.APIConsumerList
	if err := c.List(ctx, &consumers); err != nil && !isAbsent(err) {
		return sink.BindingPlan{}, fmt.Errorf("list APIConsumers: %w", err)
	}
	var fleets routingv1.ModelFleetList
	if err := c.List(ctx, &fleets); err != nil {
		return sink.BindingPlan{}, fmt.Errorf("list ModelFleets: %w", err)
	}
	views := make([]sink.BindingConsumer, 0, len(consumers.Items))
	for i := range consumers.Items {
		c := &consumers.Items[i]
		// A consumer being deleted is having its key revoked: its bindings go with it.
		if consumerGatewayNamespace(c) != gwNS || !c.DeletionTimestamp.IsZero() {
			continue
		}
		v := sink.BindingConsumer{
			Key: c.Namespace + "/" + c.Name, Namespace: c.Namespace, Consumer: consumerName(c),
		}
		for _, m := range c.Spec.Models {
			v.Models = append(v.Models, sink.BindingSpec{Name: m.Name, Fleet: m.Fleet})
		}
		views = append(views, v)
	}
	fviews := make([]sink.BindingFleet, 0, len(fleets.Items))
	for i := range fleets.Items {
		f := &fleets.Items[i]
		// A fleet being deleted is about to have no route: a binding to it would publish a
		// name that leads nowhere. (A fleet with every member disabled stays bindable: its
		// routes are withdrawn, so a bound name answers 404 exactly like its own name does.)
		if !f.DeletionTimestamp.IsZero() {
			continue
		}
		fviews = append(fviews, sink.BindingFleet{
			Namespace: f.Namespace, Name: f.Name, ModelName: effectiveModelName(f),
			GatewayNS: gatewayNamespace(f), Public: isPublicRoute(f),
		})
	}
	return sink.PlanBindings(gwNS, views, fviews), nil
}
