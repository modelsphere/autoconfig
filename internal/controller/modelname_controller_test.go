package controller

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/sink"
)

const (
	gwNS = "higress-system"
	// routeNS: where name routes live - their fleets' namespace, never the gateway's.
	routeNS = "llm-route"
)

// namedFleet: a fleet that presents an upstream credential, so its route carries the ai-proxy
// rule that rewrites an alias to its modelName. (The plan reads only the reference; this
// reconciler never reads the Secret.)
func namedFleet(name string) *routingv1.ModelFleet {
	f := fleetFixture()
	f.Name, f.Spec.ModelName = name, name
	f.Spec.Gateway.UpstreamAuthSecretRef = "openresty-keys:gateway"
	return f
}

func newNameReconciler(t *testing.T, objs ...client.Object) (*ModelNameReconciler, client.Client) {
	t.Helper()
	s := fleetScheme(t)
	c := ctrlfake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
		WithStatusSubresource(&routingv1.APIConsumer{}).Build()
	return &ModelNameReconciler{Client: c, Scheme: s}, c
}

func reconcileNames(t *testing.T, r *ModelNameReconciler) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: gwNS, Name: nameRouteKey}})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return res
}

// ruleFor returns the config of the rule bound to ref in a gateway plugin.
func ruleFor(t *testing.T, c client.Client, plugin, ref string) (map[string]any, bool) {
	t.Helper()
	for _, item := range getPluginIn(t, c, gwNS, plugin) {
		if ruleBindsTo(item, ref) {
			cfg, _, _ := unstructured.NestedMap(item.(map[string]any), "config")
			return cfg, true
		}
	}
	return nil, false
}

func nameIngress(t *testing.T, c client.Client, name string) (*networkingv1.Ingress, bool) {
	t.Helper()
	var ing networkingv1.Ingress
	err := c.Get(context.Background(), types.NamespacedName{Namespace: routeNS, Name: sink.NameRouteIngress(gwNS, name)}, &ing)
	return &ing, err == nil
}

func consumerStatus(t *testing.T, c client.Client, name string) routingv1.APIConsumerStatus {
	t.Helper()
	var obj routingv1.APIConsumer
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: name}, &obj); err != nil {
		t.Fatal(err)
	}
	return obj.Status
}

func twoTenants() []client.Object {
	return []client.Object{
		namedFleet("qwen-fast"), namedFleet("qwen-slow"),
		wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin), wasmPluginIn(gwNS, "ai-proxy"),
		apiConsumer("tenant-a", modelBinding("qwen", "qwen-fast")),
		apiConsumer("tenant-b", modelBinding("qwen", "qwen-slow")),
	}
}

func TestNameRouteIsPublished(t *testing.T) {
	r, c := newNameReconciler(t, twoTenants()...)
	reconcileNames(t, r)
	ref := nameRouteRef(gwNS, routeNS, "qwen")

	allow, ok := ruleFor(t, c, "key-auth", ref)
	if !ok {
		t.Fatal("no key-auth rule on the name route")
	}
	if got := allow["allow"]; !reflect.DeepEqual(got, []any{"tenant-a", "tenant-b"}) {
		t.Errorf("allow = %v", got)
	}
	binding, ok := ruleFor(t, c, bindingPlugin, ref)
	if !ok {
		t.Fatal("no model-binding rule on the name route")
	}
	want := map[string]any{"tenant-a": "llm-route/qwen-fast", "tenant-b": "llm-route/qwen-slow"}
	if got := binding["bindings"]; !reflect.DeepEqual(got, want) {
		t.Errorf("bindings = %v, want %v", got, want)
	}

	ing, ok := nameIngress(t, c, "qwen")
	if !ok {
		t.Fatal("no name route Ingress")
	}
	if got := ing.Annotations["higress.io/exact-match-header-"+modelHeader]; got != "qwen" {
		t.Errorf("model header match = %q", got)
	}
	// The name route must lead nowhere: a request still on it was never resolved, and has
	// none of the fleet's rules (ai-proxy has not swapped the caller's key).
	be := ing.Spec.Rules[0].HTTP.Paths[0].Backend.Service
	if be.Name != unresolvedService {
		t.Errorf("backend = %s, want the no-endpoint %s", be.Name, unresolvedService)
	}
	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: routeNS, Name: unresolvedService}, &svc); err != nil {
		t.Fatalf("unresolved service: %v", err)
	}
	if len(svc.Spec.Selector) != 0 {
		t.Errorf("selector = %v: the dead end must have no endpoints", svc.Spec.Selector)
	}

	for _, who := range []string{"tenant-a", "tenant-b"} {
		st := consumerStatus(t, c, who)
		if len(st.Models) != 1 || !st.Models[0].Accepted {
			t.Errorf("%s models status = %+v", who, st.Models)
		}
		if !meta.IsStatusConditionTrue(st.Conditions, condModelsResolved) {
			t.Errorf("%s: ModelsResolved not true: %+v", who, st.Conditions)
		}
	}
}

// Nothing changed, nothing written: every plugin write is a config push to the gateway.
func TestNameRoutesSettle(t *testing.T) {
	r, c := newNameReconciler(t, twoTenants()...)
	reconcileNames(t, r)
	versions := func() []string {
		var out []string
		for _, p := range []string{"key-auth", bindingPlugin} {
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(wasmPluginGVK)
			_ = c.Get(context.Background(), types.NamespacedName{Namespace: gwNS, Name: p}, obj)
			out = append(out, obj.GetResourceVersion())
		}
		ing, _ := nameIngress(t, c, "qwen")
		var a routingv1.APIConsumer
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "tenant-a"}, &a)
		return append(out, ing.ResourceVersion, a.ResourceVersion)
	}
	before := versions()
	reconcileNames(t, r)
	reconcileNames(t, r)
	if after := versions(); !reflect.DeepEqual(before, after) {
		t.Errorf("objects rewritten with nothing changed: %v -> %v", before, after)
	}
}

// Binding a fleet's own name needs no name route; the fleet's direct route serves it.
func TestOwnModelNameGetsNoNameRoute(t *testing.T) {
	r, c := newNameReconciler(t, namedFleet("qwen-fast"),
		wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin), wasmPluginIn(gwNS, "ai-proxy"),
		apiConsumer("tenant-a", modelBinding("qwen-fast", "qwen-fast")))
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen-fast"); ok {
		t.Error("a name route for a fleet's own name")
	}
	if st := consumerStatus(t, c, "tenant-a"); len(st.Models) != 1 || !st.Models[0].Accepted {
		t.Errorf("status = %+v", st.Models)
	}
}

// ai-proxy rewrites an alias to the fleet's modelName on the bound route. A gateway without
// it (allowed where no fleet names an upstream Secret) cannot serve an alias: refused.
func TestNoAIProxyPublishesNoNameRoute(t *testing.T) {
	r, c := newNameReconciler(t, namedFleet("qwen-fast"),
		wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin),
		apiConsumer("tenant-a", modelBinding("qwen", "qwen-fast")))
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Fatal("name route published without ai-proxy")
	}
	st := consumerStatus(t, c, "tenant-a")
	if len(st.Models) != 1 {
		t.Fatalf("status.models = %+v", st.Models)
	}
	if m := st.Models[0]; m.Accepted || m.Reason != sink.BindingPluginMissing ||
		!strings.Contains(m.Message, "ai-proxy") {
		t.Errorf("alias status = %+v, want refused with %s naming ai-proxy", m, sink.BindingPluginMissing)
	}
}

// Without the model-binding plugin an alias cannot be served: no route, and the binding says
// why - while a binding of a fleet's own name is unaffected.
func TestNoBindingPluginPublishesNoNameRoute(t *testing.T) {
	r, c := newNameReconciler(t, namedFleet("qwen-fast"), wasmPluginIn(gwNS, "key-auth"),
		apiConsumer("tenant-a", modelBinding("qwen", "qwen-fast"), modelBinding("qwen-fast", "qwen-fast")))
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Fatal("name route published without model-binding")
	}
	if _, ok := ruleFor(t, c, "key-auth", nameRouteRef(gwNS, routeNS, "qwen")); ok {
		t.Fatal("key-auth rule for an unpublished name route")
	}
	st := consumerStatus(t, c, "tenant-a")
	byName := map[string]routingv1.ModelBindingStatus{}
	for _, m := range st.Models {
		byName[m.Name] = m
	}
	if m := byName["qwen"]; m.Accepted || m.Reason != sink.BindingPluginMissing {
		t.Errorf("alias status = %+v", m)
	}
	if m := byName["qwen-fast"]; !m.Accepted {
		t.Errorf("own-name status = %+v", m)
	}
	if meta.IsStatusConditionTrue(st.Conditions, condModelsResolved) {
		t.Error("ModelsResolved true with a binding not in effect")
	}
}

// A refused binding is reported, and publishes nothing.
func TestRefusedBindingIsReported(t *testing.T) {
	r, c := newNameReconciler(t, namedFleet("qwen-fast"),
		wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin), wasmPluginIn(gwNS, "ai-proxy"),
		apiConsumer("tenant-a", modelBinding("qwen", "no-such-fleet")))
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Fatal("name route for a refused binding")
	}
	st := consumerStatus(t, c, "tenant-a")
	if len(st.Models) != 1 || st.Models[0].Accepted || st.Models[0].Reason != sink.BindingFleetNotFound {
		t.Errorf("status = %+v", st.Models)
	}
	cond := meta.FindStatusCondition(st.Conditions, condModelsResolved)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "BindingsRefused" {
		t.Errorf("condition = %+v", cond)
	}
}

// A name nobody binds any more: the route goes first, its rules on the next pass - never a
// live route without its key-auth rule.
func TestStaleNameRouteGoesRouteFirst(t *testing.T) {
	objs := twoTenants()
	r, c := newNameReconciler(t, objs...)
	reconcileNames(t, r)
	ref := nameRouteRef(gwNS, routeNS, "qwen")

	for _, who := range []string{"tenant-a", "tenant-b"} {
		var a routingv1.APIConsumer
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: who}, &a)
		a.Spec.Models = nil
		if err := c.Update(context.Background(), &a); err != nil {
			t.Fatal(err)
		}
	}
	res := reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Fatal("stale name route still live after the first pass")
	}
	if _, ok := ruleFor(t, c, "key-auth", ref); !ok {
		t.Fatal("key-auth rule withdrawn in the same pass as its route")
	}
	if res.RequeueAfter == 0 || res.RequeueAfter > nameRouteResync/2 {
		t.Errorf("requeue = %v, want a quick return to finish the withdrawal", res.RequeueAfter)
	}
	reconcileNames(t, r)
	for _, p := range []string{"key-auth", bindingPlugin} {
		if _, ok := ruleFor(t, c, p, ref); ok {
			t.Errorf("%s rule still there after the route was gone", p)
		}
	}
	// The consumers have no bindings any more: no models status, no condition.
	st := consumerStatus(t, c, "tenant-a")
	if st.Models != nil || meta.FindStatusCondition(st.Conditions, condModelsResolved) != nil {
		t.Errorf("status = %+v", st)
	}
}

// Rules that are not ours stay: another fleet's key-auth rule, and foreign rules in general.
func TestNameRoutesLeaveOtherRulesAlone(t *testing.T) {
	foreign := map[string]any{"ingress": []any{"llm-route/llm-fleet-qwen-fast"}, "configDisable": false,
		"config": map[string]any{"allow": []any{"ops"}}}
	objs := twoTenants()
	objs[2] = wasmPluginIn(gwNS, "key-auth", foreign)
	r, c := newNameReconciler(t, objs...)
	reconcileNames(t, r)
	for _, who := range []string{"tenant-a", "tenant-b"} {
		var a routingv1.APIConsumer
		_ = c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: who}, &a)
		a.Spec.Models = nil
		_ = c.Update(context.Background(), &a)
	}
	reconcileNames(t, r)
	reconcileNames(t, r)
	if _, ok := ruleFor(t, c, "key-auth", "llm-route/llm-fleet-qwen-fast"); !ok {
		t.Error("a fleet's key-auth rule was removed by the name-route cleanup")
	}
}

// Higress names the routes of Ingresses in its own namespace without the namespace, so a match
// rule "higress-system/<name>" never matches them: a name route there would run with no
// key-auth and no binding. It has to live with its fleets.
func TestNameRouteIsNeverInTheGatewayNamespace(t *testing.T) {
	r, c := newNameReconciler(t, twoTenants()...)
	reconcileNames(t, r)
	var ings networkingv1.IngressList
	if err := c.List(context.Background(), &ings, client.InNamespace(gwNS)); err != nil {
		t.Fatal(err)
	}
	if len(ings.Items) != 0 {
		t.Fatalf("Ingresses in the gateway namespace: %v", ings.Items[0].Name)
	}
	ing, ok := nameIngress(t, c, "qwen")
	if !ok || ing.Labels[nameRouteGateway] != gwNS {
		t.Fatalf("name route missing from %s, or not labelled with its gateway: %+v", routeNS, ing.Labels)
	}
	for _, p := range []string{"key-auth", bindingPlugin} {
		if _, ok := ruleFor(t, c, p, routeNS+"/"+sink.NameRouteIngress(gwNS, "qwen")); !ok {
			t.Errorf("%s rule does not name the route where it lives", p)
		}
	}
}

// An alias of a fleet in the gateway's own namespace cannot be served: its name route would
// sit where Higress names routes without a namespace. The plan refuses it, so no route is
// published and the status says why - with the same verdict the fleet reconciler acts on.
func TestAliasOfAFleetInTheGatewayNamespaceIsRefused(t *testing.T) {
	f := namedFleet("qwen-fast")
	f.Namespace = gwNS
	tenant := apiConsumer("tenant-a", modelBinding("qwen", "qwen-fast"))
	tenant.Namespace = gwNS
	r, c := newNameReconciler(t, f, tenant, wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin), wasmPluginIn(gwNS, "ai-proxy"))
	reconcileNames(t, r)
	var ings networkingv1.IngressList
	if err := c.List(context.Background(), &ings, client.MatchingLabels{nameRouteLabel: "true"}); err != nil {
		t.Fatal(err)
	}
	if len(ings.Items) != 0 {
		t.Fatalf("a name route was published: %s/%s", ings.Items[0].Namespace, ings.Items[0].Name)
	}
	var obj routingv1.APIConsumer
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: gwNS, Name: "tenant-a"}, &obj); err != nil {
		t.Fatal(err)
	}
	if len(obj.Status.Models) != 1 {
		t.Fatalf("status.models = %+v", obj.Status.Models)
	}
	if m := obj.Status.Models[0]; m.Accepted || m.Reason != sink.BindingFleetInGatewayNS ||
		!strings.Contains(m.Message, "gateway's own namespace") {
		t.Errorf("binding status = %+v, want not accepted with %s", m, sink.BindingFleetInGatewayNS)
	}
	if meta.IsStatusConditionTrue(obj.Status.Conditions, condModelsResolved) {
		t.Error("ModelsResolved true with a binding refused")
	}
}

// "accepted" means in effect on the gateway. A valid alias whose name route could not be
// published this round - here the dead-end Service cannot be written - is not in effect, and
// its status must not say it is.
func TestUnpublishedNameRouteIsNotReportedAccepted(t *testing.T) {
	s := fleetScheme(t)
	c := ctrlfake.NewClientBuilder().WithScheme(s).WithObjects(twoTenants()...).
		WithStatusSubresource(&routingv1.APIConsumer{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Service); ok {
					return errors.New("services is forbidden")
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).Build()
	r := &ModelNameReconciler{Client: c, Scheme: s}
	reconcileNames(t, r)
	if _, ok := nameIngress(t, c, "qwen"); ok {
		t.Fatal("a name route was published with no dead-end Service to point at")
	}
	for _, name := range []string{"tenant-a", "tenant-b"} {
		var obj routingv1.APIConsumer
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: routeNS, Name: name}, &obj); err != nil {
			t.Fatal(err)
		}
		if len(obj.Status.Models) != 1 {
			t.Fatalf("%s: status.models = %+v", name, obj.Status.Models)
		}
		if m := obj.Status.Models[0]; m.Accepted || m.Reason != nameRouteNotPublished ||
			!strings.Contains(m.Message, "services is forbidden") {
			t.Errorf("%s: binding status = %+v, want not accepted with %s", name, m, nameRouteNotPublished)
		}
		if meta.IsStatusConditionTrue(obj.Status.Conditions, condModelsResolved) {
			t.Errorf("%s: ModelsResolved true with a binding not in effect", name)
		}
	}
}

// Only the object the gateway carries credentials for speaks for a consumer: a second object
// claiming tenant-a's name, unprogrammed, gets no say in where tenant-a's qwen goes.
func TestNameRouteFollowsTheProgrammedObject(t *testing.T) {
	impostor := apiConsumer("aaa-impostor", modelBinding("qwen", "qwen-slow"))
	impostor.Spec.ConsumerName = "tenant-a"
	impostor.Status = routingv1.APIConsumerStatus{}
	r, c := newNameReconciler(t, namedFleet("qwen-fast"), namedFleet("qwen-slow"),
		wasmPluginIn(gwNS, "key-auth"), wasmPluginIn(gwNS, bindingPlugin), wasmPluginIn(gwNS, "ai-proxy"),
		apiConsumer("tenant-a", modelBinding("qwen", "qwen-fast")), impostor)
	reconcileNames(t, r)
	binding, _ := ruleFor(t, c, bindingPlugin, nameRouteRef(gwNS, routeNS, "qwen"))
	if got := binding["bindings"]; !reflect.DeepEqual(got, map[string]any{"tenant-a": "llm-route/qwen-fast"}) {
		t.Errorf("bindings = %v", got)
	}
	st := consumerStatus(t, c, "aaa-impostor")
	if len(st.Models) != 1 || st.Models[0].Accepted || st.Models[0].Reason != sink.BindingNotProgrammed {
		t.Errorf("impostor status = %+v", st.Models)
	}
}

func TestGatewaysOfAnObject(t *testing.T) {
	got := gatewaysOf("gw-new", "gw-old")
	var ns []string
	for _, r := range got {
		ns = append(ns, r.Namespace)
		if r.Name != nameRouteKey {
			t.Errorf("request name %q", r.Name)
		}
	}
	sort.Strings(ns)
	if !reflect.DeepEqual(ns, []string{"gw-new", "gw-old"}) {
		t.Errorf("gateways = %v: a move must clean up the old one too", ns)
	}
	if len(gatewaysOf("gw", "gw")) != 1 || len(gatewaysOf("gw", "")) != 1 {
		t.Error("duplicate requests for one gateway")
	}
}
