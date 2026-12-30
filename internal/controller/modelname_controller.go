package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/sink"
)

// The name routes of per-consumer model bindings (APIConsumer.spec.models).
//
// A bound name that is no fleet's own modelName ("qwen", bound by tenant-a to the fast fleet
// and by tenant-b to the slow one) gets one route per gateway: an Ingress matching the name,
// a key-auth rule allowing every consumer bound to it, and a model-binding rule mapping each
// of them to its fleet. model-binding then sends the request on to that fleet's bound route
// (see the fleet reconciler), where everything else is the fleet's own configuration.
//
// One reconcile per gateway namespace, because a name route belongs to no single object: it
// is the union of every consumer that binds the name. The same ordering rules as the fleet
// routes apply, for the same reason - a live route without its key-auth rule is an open one:
// rules are written before the route exists, and a route is taken down before its rules go.

const (
	nameRouteLabel = "routing.modelsphere.dev/name-route"
	// nameRouteGateway: which gateway's reconcile owns a name route. Name routes live in
	// their fleets' namespace, not the gateway's, so the label is how one gateway finds -
	// and cleans up - its own and nobody else's.
	nameRouteGateway = "routing.modelsphere.dev/gateway"
	nameRouteNote    = "routing.modelsphere.dev/model-name"
	// nameRouteKey: the request name of the one reconcile per gateway namespace.
	nameRouteKey = "model-names"
	// unresolvedService: where every name route points. It has no selector and so no
	// endpoints: a request still on a name route was never resolved by model-binding, has
	// none of the fleet's rules - in particular ai-proxy has not swapped the caller's key -
	// and must therefore never reach an engine. Envoy answers 503.
	unresolvedService = "llm-name-unresolved"

	condModelsResolved = "ModelsResolved"
	// nameRouteNotPublished: the binding is valid, but its name route could not be published
	// this round (see the message). Not in effect, so not reported as accepted.
	nameRouteNotPublished = "NameRouteNotPublished"

	nameRouteResync = 30 * time.Second
)

// ModelNameReconciler publishes the name routes of one gateway namespace.
type ModelNameReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// Plugins: the same policy ModelFleetReconciler has. Both compute the binding plan, and
	// they have to reach the same answer.
	Plugins PluginPolicy
	// WithdrawOnly: this install does not manage key-auth (any more). No name route is
	// published, and the ones it published before go as soon as they lead nowhere.
	WithdrawOnly bool
}

// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=extensions.higress.io,resources=wasmplugins,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=apiconsumers,verbs=get;list;watch
// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=apiconsumers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=modelfleets,verbs=get;list;watch

func (r *ModelNameReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	gwNS := req.Namespace
	if r.WithdrawOnly {
		return r.withdrawUnserved(ctx, gwNS)
	}

	// An alias needs three plugins: key-auth to guard the name route, model-binding to leave
	// it, ai-proxy to rewrite it to the fleet's modelName. Without any of them, the plan
	// refuses every alias (BindingPluginMissing), so there is no name route to publish - and
	// each binding says why.
	plan, err := bindingPlan(ctx, r.Client, gwNS, r.Plugins)
	if err != nil {
		return ctrl.Result{}, err
	}
	desired := plan.NameRoutes
	class, err := r.gatewayClass(ctx, gwNS)
	if err != nil {
		return ctrl.Result{}, err
	}

	var errs []string
	// Where each name route lives. Not the gateway's namespace: Higress names the routes of
	// Ingresses in its own namespace without the namespace, so a match rule written as
	// "<ns>/<name>" would never match them - the route would run with no key-auth rule and
	// no binding. The fleets' namespace is where every fleet route already lives.
	routeNS := map[string]string{}
	names := make([]string, 0, len(desired))
	for n := range desired {
		names = append(names, n)
	}
	sort.Strings(names)
	serviceOK := map[string]error{}
	// notPublished: names with a valid binding whose route could not be published this
	// round, and why. Their bindings are not in effect, and the status says so.
	notPublished := map[string]string{}
	skip := func(name, why string) {
		notPublished[name] = why
		errs = append(errs, fmt.Sprintf("%q: %s", name, why))
	}
	for _, name := range names {
		// Never gwNS: the plan refuses an alias of a fleet in the gateway's own namespace
		// (sink.BindingFleetInGatewayNS), so no bound fleet of a name route lives there.
		ns := nameRouteNamespace(desired[name])
		if _, done := serviceOK[ns]; !done {
			serviceOK[ns] = r.ensureUnresolvedService(ctx, ns)
		}
		if err := serviceOK[ns]; err != nil {
			// No dead end to point at: publish nothing rather than something worse.
			skip(name, fmt.Sprintf("service %s/%s: %v", ns, unresolvedService, err))
			continue
		}
		routeNS[name] = ns
	}
	// Publish: rules first, then the route.
	for _, name := range names {
		ns, ok := routeNS[name]
		if !ok {
			continue
		}
		if err := r.publish(ctx, gwNS, ns, class, name, desired[name]); err != nil {
			errs = append(errs, fmt.Sprintf("%q: %v", name, err))
		}
	}
	// Withdraw: the route first, its rules once it is gone.
	want := map[string]bool{}
	for name, ns := range routeNS {
		want[nameRouteRef(gwNS, ns, name)] = true
	}
	pending, err := r.withdrawStale(ctx, gwNS, want)
	if err != nil {
		errs = append(errs, err.Error())
	}

	r.writeStatuses(ctx, gwNS, plan, notPublished, errs)
	if len(errs) > 0 {
		log.Info("name routes not fully synced", "gateway", gwNS, "errors", strings.Join(errs, "; "))
	}
	if pending {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return ctrl.Result{RequeueAfter: nameRouteResync}, nil
}

// gatewayClass: the ingress class the gateway's fleets use. Name routes go to the same
// gateway as the fleets they lead to.
func (r *ModelNameReconciler) gatewayClass(ctx context.Context, gwNS string) (string, error) {
	var fleets routingv1.ModelFleetList
	if err := r.List(ctx, &fleets); err != nil {
		return "", err
	}
	classes := map[string]bool{}
	for i := range fleets.Items {
		if gatewayNamespace(&fleets.Items[i]) == gwNS {
			classes[gatewayClass(&fleets.Items[i])] = true
		}
	}
	if len(classes) > 1 {
		return "", fmt.Errorf("fleets on gateway %q use different ingress classes; a name route "+
			"has to pick one", gwNS)
	}
	for c := range classes {
		return c, nil
	}
	return "higress", nil
}

func (r *ModelNameReconciler) ensureUnresolvedService(ctx context.Context, ns string) error {
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: unresolvedService, Namespace: ns}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		if svc.Labels == nil {
			svc.Labels = map[string]string{}
		}
		svc.Labels["app.kubernetes.io/managed-by"] = "autoconfig"
		// No selector: no endpoints, ever. That is the whole point of this Service.
		svc.Spec.Selector = nil
		svc.Spec.Ports = []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(80)}}
		return nil
	})
	return err
}

func nameRouteRef(gwNS, ns, name string) string { return ns + "/" + sink.NameRouteIngress(gwNS, name) }

// isNameRouteRef: a match-rule Ingress ref naming one of our name routes, in any namespace.
func isNameRouteRef(ref string) bool {
	i := strings.Index(ref, "/")
	return i >= 0 && strings.HasPrefix(ref[i+1:], "llm-name-")
}

// nameRouteNamespace: the namespace a name route lives in - its target fleets' (bindings
// values are "ns/fleet"). Fleets of one gateway normally share one namespace, the
// openresty one; if they do not, the first one in order is as good as any: the route only
// has to be matchable and lead to a dead end, it never reaches a fleet's backend itself.
func nameRouteNamespace(bindings map[string]string) string {
	var out string
	for _, ref := range bindings {
		ns, _ := splitRef(ref, "")
		if out == "" || ns < out {
			out = ns
		}
	}
	return out
}

// publish writes one name route: its key-auth and model-binding rules, then its Ingress.
func (r *ModelNameReconciler) publish(ctx context.Context, gwNS, ns, class, name string, bindings map[string]string) error {
	ref := nameRouteRef(gwNS, ns, name)
	consumers := make([]string, 0, len(bindings))
	table := map[string]any{}
	for c, fleet := range bindings {
		consumers = append(consumers, c)
		table[c] = fleet
	}
	allow, err := sink.ToMap(sink.RenderKeyAuth(consumers))
	if err != nil {
		return err
	}
	if err := upsertRouteRule(ctx, r.Client, gwNS, "key-auth", ref, allow); err != nil {
		return fmt.Errorf("key-auth: %w", err)
	}
	if err := upsertRouteRule(ctx, r.Client, gwNS, bindingPlugin, ref, map[string]any{"bindings": table}); err != nil {
		return fmt.Errorf("%s: %w", bindingPlugin, err)
	}
	ing := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{Name: sink.NameRouteIngress(gwNS, name), Namespace: ns}}
	pathType := networkingv1.PathTypePrefix
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, ing, func() error {
		if ing.Annotations == nil {
			ing.Annotations = map[string]string{}
		}
		ing.Annotations["higress.io/exact-match-header-"+modelHeader] = name
		ing.Annotations[nameRouteNote] = name
		if ing.Labels == nil {
			ing.Labels = map[string]string{}
		}
		ing.Labels["app.kubernetes.io/managed-by"] = "autoconfig"
		ing.Labels[nameRouteLabel] = "true"
		ing.Labels[nameRouteGateway] = gwNS
		ing.Spec.IngressClassName = strPtr(class)
		ing.Spec.Rules = []networkingv1.IngressRule{{
			IngressRuleValue: networkingv1.IngressRuleValue{HTTP: &networkingv1.HTTPIngressRuleValue{
				Paths: []networkingv1.HTTPIngressPath{{
					Path:     "/",
					PathType: &pathType,
					Backend: networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{
						Name: unresolvedService,
						Port: networkingv1.ServiceBackendPort{Number: 80},
					}},
				}},
			}},
		}}
		return nil
	})
	return err
}

// withdrawStale takes down the name routes nobody binds any more: the Ingress first, and its
// rules on a later pass, once the Ingress is gone. Reports whether something is still on its
// way out, so the caller comes back soon rather than at the next resync.
func (r *ModelNameReconciler) withdrawStale(ctx context.Context, gwNS string, want map[string]bool) (bool, error) {
	var ings networkingv1.IngressList
	if err := r.List(ctx, &ings, client.MatchingLabels{nameRouteLabel: "true", nameRouteGateway: gwNS}); err != nil {
		return false, fmt.Errorf("list name routes: %w", err)
	}
	live := map[string]bool{}
	pending := false
	var errs []string
	for i := range ings.Items {
		ing := &ings.Items[i]
		ref := ing.Namespace + "/" + ing.Name
		live[ref] = true
		if want[ref] {
			continue
		}
		pending = true
		if ing.DeletionTimestamp.IsZero() {
			if err := r.Delete(ctx, ing); err != nil && !isAbsent(err) {
				errs = append(errs, fmt.Sprintf("delete %s: %v", ref, err))
			}
		}
	}
	// Rules whose route is gone and not wanted. Only rules on our own name routes (the
	// llm-name- prefix), which keeps this away from every other rule in key-auth. The plugins
	// are this gateway's, so every name-route rule in them is this gateway's too.
	for _, plugin := range []string{"key-auth", bindingPlugin} {
		refs, err := ruleRefs(ctx, r.Client, gwNS, plugin)
		if err != nil {
			if !isAbsent(err) {
				errs = append(errs, fmt.Sprintf("%s: %v", plugin, err))
			}
			continue
		}
		for _, ref := range refs {
			if want[ref] || live[ref] {
				continue
			}
			if err := upsertRouteRule(ctx, r.Client, gwNS, plugin, ref, nil); err != nil && !isAbsent(err) {
				errs = append(errs, fmt.Sprintf("%s: withdraw %s: %v", plugin, ref, err))
			}
		}
	}
	if len(errs) > 0 {
		return pending, fmt.Errorf("withdraw stale name routes: %s", strings.Join(errs, "; "))
	}
	return pending, nil
}

// withdrawUnserved takes down the name routes left from when this install managed key-auth.
// Nothing else would: they carry no owner reference, and would go on matching their model name
// ahead of whatever the gateway's new owner publishes for it.
//
// Not while one still works. A name route leads to its fleets' bound routes, and those stay up
// until each fleet has moved, so taking the name away first would cut its callers off early.
func (r *ModelNameReconciler) withdrawUnserved(ctx context.Context, gwNS string) (ctrl.Result, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(wasmPluginGVK)
	if err := r.Get(ctx, types.NamespacedName{Namespace: gwNS, Name: bindingPlugin}, obj); err != nil && !isAbsent(err) {
		return ctrl.Result{}, err
	}
	rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("read matchRules: %w", err)
	}
	serving := map[string]bool{}
	for _, item := range rules {
		m, _ := item.(map[string]any)
		refs, _, _ := unstructured.NestedStringSlice(m, "ingress")
		bindings, _, _ := unstructured.NestedStringMap(m, "config", "bindings")
		if len(refs) != 1 || !isNameRouteRef(refs[0]) {
			continue
		}
		for _, target := range bindings {
			ns, name := splitRef(target, "")
			fleet := &routingv1.ModelFleet{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
			err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: boundIngressName(fleet)}, &networkingv1.Ingress{})
			if err != nil && !isAbsent(err) {
				return ctrl.Result{}, err
			}
			if err == nil {
				serving[refs[0]] = true
			}
		}
	}
	pending, err := r.withdrawStale(ctx, gwNS, serving)
	switch {
	case err != nil:
		return ctrl.Result{}, err
	case pending:
		return ctrl.Result{RequeueAfter: time.Second}, nil
	case len(serving) > 0:
		return ctrl.Result{RequeueAfter: nameRouteResync}, nil
	}
	return ctrl.Result{}, nil
}

// ruleRefs: the name-route Ingress refs the plugin's rules bind to.
func ruleRefs(ctx context.Context, c client.Client, ns, plugin string) ([]string, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(wasmPluginGVK)
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: plugin}, obj); err != nil {
		return nil, err
	}
	rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
	if err != nil {
		return nil, err
	}
	var out []string
	for _, item := range rules {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		list, _, _ := unstructured.NestedStringSlice(m, "ingress")
		for _, ref := range list {
			if isNameRouteRef(ref) {
				out = append(out, ref)
			}
		}
	}
	return out, nil
}

// upsertRouteRule replaces the rule bound to ref inside one WasmPlugin, keeping its position
// and every other rule; cfg == nil withdraws it. The same read-modify-write as the fleet
// reconciler's upsertMatchRule (matchRules is atomic under Server-Side Apply), without its
// fleet-specific cases. An unchanged list is not written: every write is a config push.
func upsertRouteRule(ctx context.Context, c client.Client, ns, plugin, ref string, cfg map[string]any) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(wasmPluginGVK)
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: plugin}, obj); err != nil {
			return err
		}
		rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
		if err != nil {
			return fmt.Errorf("read matchRules: %w", err)
		}
		var mine map[string]any
		if cfg != nil {
			mine = map[string]any{"ingress": []any{ref}, "configDisable": false, "config": cfg}
		}
		kept := make([]any, 0, len(rules)+1)
		placed := false
		for _, item := range rules {
			if !ruleBindsTo(item, ref) {
				kept = append(kept, item)
				continue
			}
			if mine != nil && !placed {
				kept = append(kept, mine)
				placed = true
			}
		}
		if mine != nil && !placed {
			kept = append(kept, mine)
		}
		if sameRules(rules, kept) {
			return nil
		}
		if err := unstructured.SetNestedSlice(obj.Object, kept, "spec", "matchRules"); err != nil {
			return err
		}
		return c.Update(ctx, obj)
	})
}

// writeStatuses records, on every consumer of the gateway, which of its bindings is in effect.
func (r *ModelNameReconciler) writeStatuses(ctx context.Context, gwNS string, plan sink.BindingPlan,
	notPublished map[string]string, errs []string) {
	log := logf.FromContext(ctx)
	var consumers routingv1.APIConsumerList
	if err := r.List(ctx, &consumers); err != nil {
		log.Error(err, "list APIConsumers for status")
		return
	}
	for i := range consumers.Items {
		c := &consumers.Items[i]
		if consumerGatewayNamespace(c) != gwNS || !c.DeletionTimestamp.IsZero() {
			continue
		}
		verdicts := plan.Verdicts[c.Namespace+"/"+c.Name]
		models := make([]routingv1.ModelBindingStatus, 0, len(verdicts))
		var refused []string
		for _, v := range verdicts {
			st := routingv1.ModelBindingStatus{Name: v.Name, Fleet: v.Fleet, Accepted: v.Accepted,
				Reason: v.Reason, Message: v.Message}
			// accepted means "in effect on the gateway": an alias whose name route could not
			// be published this round is not, however valid the binding.
			if why, skipped := notPublished[v.Name]; v.Accepted && skipped {
				st.Accepted, st.Reason, st.Message = false, nameRouteNotPublished, why
			}
			if !st.Accepted {
				refused = append(refused, v.Name+": "+st.Reason)
			}
			models = append(models, st)
		}
		if err := r.setModelsStatus(ctx, c, models, refused, errs); err != nil && !apierrors.IsNotFound(err) {
			log.Error(err, "update APIConsumer models status", "consumer", c.Namespace+"/"+c.Name)
		}
	}
}

func (r *ModelNameReconciler) setModelsStatus(ctx context.Context, obj *routingv1.APIConsumer,
	models []routingv1.ModelBindingStatus, refused, errs []string) error {
	nn := types.NamespacedName{Namespace: obj.Namespace, Name: obj.Name}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var c routingv1.APIConsumer
		if err := r.Get(ctx, nn, &c); err != nil {
			return err
		}
		prev := c.Status.DeepCopy()
		st := &c.Status
		if len(c.Spec.Models) == 0 {
			st.Models = nil
			meta.RemoveStatusCondition(&st.Conditions, condModelsResolved)
		} else {
			st.Models = models
			cond := metav1.Condition{Type: condModelsResolved, Status: metav1.ConditionTrue,
				Reason: "Resolved", Message: "every binding is in effect", ObservedGeneration: c.Generation}
			switch {
			case len(refused) > 0:
				cond.Status, cond.Reason = metav1.ConditionFalse, "BindingsRefused"
				cond.Message = "not in effect, and routed nowhere: " + strings.Join(refused, "; ")
			case len(errs) > 0:
				cond.Status, cond.Reason = metav1.ConditionFalse, "SyncError"
				cond.Message = strings.Join(errs, "; ")
			}
			meta.SetStatusCondition(&st.Conditions, cond)
		}
		if equality.Semantic.DeepEqual(prev, st) {
			return nil // nothing changed: no write, no event, no config churn
		}
		return r.Status().Update(ctx, &c)
	})
}

// gatewaysOf: the reconcile requests for the gateway namespaces an object touches - the one
// it names, and the one it was last applied to (a move must clean up behind itself).
func gatewaysOf(current, applied string) []reconcile.Request {
	out := []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: current, Name: nameRouteKey}}}
	if applied != "" && applied != current {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: applied, Name: nameRouteKey}})
	}
	return out
}

func (r *ModelNameReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.WithdrawOnly {
		// The routes themselves are the trigger: whoever they were published for may be gone.
		return ctrl.NewControllerManagedBy(mgr).
			Named("modelname").
			Watches(&networkingv1.Ingress{}, handler.EnqueueRequestsFromMapFunc(
				func(_ context.Context, obj client.Object) []reconcile.Request {
					gw := obj.GetLabels()[nameRouteGateway]
					if obj.GetLabels()[nameRouteLabel] != "true" || gw == "" {
						return nil
					}
					return gatewaysOf(gw, "")
				})).
			Complete(r)
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("modelname").
		Watches(&routingv1.APIConsumer{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, obj client.Object) []reconcile.Request {
				c, ok := obj.(*routingv1.APIConsumer)
				if !ok {
					return nil
				}
				return gatewaysOf(consumerGatewayNamespace(c), c.Status.AppliedGatewayNamespace)
			}), builder.WithPredicates(consumerBindingChanged)).
		Watches(&routingv1.ModelFleet{}, handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, obj client.Object) []reconcile.Request {
				f, ok := obj.(*routingv1.ModelFleet)
				if !ok {
					return nil
				}
				return gatewaysOf(gatewayNamespace(f), f.Status.AppliedGatewayNamespace)
			}), builder.WithPredicates(fleetBindingChanged)).
		Complete(r)
}
