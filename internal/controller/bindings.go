package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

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

// consumerProgrammed: the consumer reconciler put this object's credentials into the gateway
// under its current name. Of two objects claiming one consumer name, only the one it keeps
// (the incumbent) is programmed - so only that one's bindings count.
func consumerProgrammed(c *routingv1.APIConsumer) bool {
	cond := meta.FindStatusCondition(c.Status.Conditions, condProgrammed)
	// notManagedHere says changes no longer reach the gateway, not that the key was taken out.
	// Reading it as unprogrammed would drop every live name route when an install takes key-auth
	// back, until each consumer has been through a round.
	return cond != nil && (cond.Status == metav1.ConditionTrue || cond.Reason == notManagedHere) &&
		c.Status.ConsumerName == consumerName(c) &&
		c.Status.AppliedGatewayNamespace == consumerGatewayNamespace(c)
}

// bindingPlan resolves the bindings of every consumer on gateway gwNS, from the cache.
//
// A cluster without the APIConsumer CRD (an autoconfig upgraded before its CRDs) has no
// bindings, which is exactly today's behaviour - not an error that would stop every fleet
// from publishing.
func bindingPlan(ctx context.Context, c client.Reader, gwNS string, plugins PluginPolicy) (sink.BindingPlan, error) {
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
			Programmed: consumerProgrammed(c),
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
			// ai-proxy does the rewrite, so an install that does not manage it has none for any
			// fleet, whatever the fleet's own spec says.
			NoModelMapping: f.Spec.Gateway.UpstreamAuthSecretRef == upstreamAuthNone ||
				!plugins.ManagesPlugin(pluginAIProxy),
			ExternalRoute: onExternalRoute(f),
		})
	}
	blocked, err := aliasesBlocked(ctx, c, gwNS)
	if err != nil {
		return sink.BindingPlan{}, err
	}
	return sink.PlanBindings(gwNS, views, fviews, blocked), nil
}

// onExternalRoute: the fleet publishes no route of its own. The spec alone does not say so: an
// install that manages key-auth refuses externalRoute, and a fleet that was live before the
// field was set keeps its own route - and everything that depends on it - until it has moved.
func onExternalRoute(f *routingv1.ModelFleet) bool {
	return f.Spec.Gateway.ExternalRoute != "" && f.Status.AppliedGatewayNamespace == ""
}

// aliasesBlocked: empty when the gateway can serve a bound name other than a fleet's own -
// key-auth to guard its name route, model-binding to leave it, and ai-proxy to rewrite the
// name to the fleet's modelName on the bound route are all installed - otherwise why not.
// (ai-proxy may be missing where no fleet names an upstream Secret: the fleet tolerates that,
// but then nothing maps an alias, and the backend answers 404 for it.) Both reconcilers get it through bindingPlan, so an alias that cannot be
// served is refused for both: the name-route reconciler publishes nothing for it, and the
// fleet reconciler leaves the consumer on its authConsumers routes. Upgrading autoconfig
// before the gateway carries the plugin must not cut anyone off.
func aliasesBlocked(ctx context.Context, c client.Reader, gwNS string) (string, error) {
	for _, name := range []string{"key-auth", bindingPlugin, "ai-proxy"} {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(wasmPluginGVK)
		if err := c.Get(ctx, types.NamespacedName{Namespace: gwNS, Name: name}, obj); err != nil {
			if isAbsent(err) {
				return fmt.Sprintf("the %s plugin is not installed in %q; a name other than "+
					"the fleet's own cannot be served without it", name, gwNS), nil
			}
			return "", fmt.Errorf("get WasmPlugin %s/%s: %w", gwNS, name, err)
		}
	}
	return "", nil
}

// consumerBindingChanged: the APIConsumer updates that can change a binding plan - its spec,
// its deletion, and whether (and where) the gateway carries it. Not the status heartbeat the
// consumer reconciler writes every resync: each one would re-render every fleet on the
// gateway, every fleet reconcile reading its upstream Secret uncached.
var consumerBindingChanged = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
	o, ok1 := e.ObjectOld.(*routingv1.APIConsumer)
	n, ok2 := e.ObjectNew.(*routingv1.APIConsumer)
	if !ok1 || !ok2 {
		return true
	}
	return o.Generation != n.Generation ||
		!o.DeletionTimestamp.Equal(n.DeletionTimestamp) ||
		consumerProgrammed(o) != consumerProgrammed(n) ||
		o.Status.ConsumerName != n.Status.ConsumerName ||
		o.Status.AppliedGatewayNamespace != n.Status.AppliedGatewayNamespace
}}

// fleetBindingChanged: the ModelFleet updates that can change a binding plan (its spec,
// its deletion, the gateway it was applied to), not its status heartbeat.
var fleetBindingChanged = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
	o, ok1 := e.ObjectOld.(*routingv1.ModelFleet)
	n, ok2 := e.ObjectNew.(*routingv1.ModelFleet)
	if !ok1 || !ok2 {
		return true
	}
	return o.Generation != n.Generation ||
		!o.DeletionTimestamp.Equal(n.DeletionTimestamp) ||
		o.Status.AppliedGatewayNamespace != n.Status.AppliedGatewayNamespace
}}
