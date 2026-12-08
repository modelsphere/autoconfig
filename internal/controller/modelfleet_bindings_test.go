package controller

import (
	"context"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	routingv1 "autoconfig/api/v1alpha1"
)

// The fleet side of APIConsumer.spec.models: who is on the allow list of each of the fleet's
// two routes, the bound route itself, and the model name the upstream is sent.

func apiConsumer(name string, models ...routingv1.ModelBinding) *routingv1.APIConsumer {
	// Programmed, as the consumer reconciler leaves it once the gateway carries its key:
	// only a programmed object's bindings count.
	return &routingv1.APIConsumer{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "llm-route"},
		Spec:       routingv1.APIConsumerSpec{CredentialsSecretRef: name + "-keys", Models: models},
		Status: routingv1.APIConsumerStatus{
			ConsumerName: name, AppliedGatewayNamespace: "higress-system",
			Conditions: []metav1.Condition{{Type: condProgrammed, Status: metav1.ConditionTrue,
				Reason: "Programmed", LastTransitionTime: metav1.Now()}},
		},
	}
}

func modelBinding(name, fleet string) routingv1.ModelBinding {
	return routingv1.ModelBinding{Name: name, Fleet: fleet}
}

// allowOf returns the allow list of the key-auth rule bound to ingressRef, and whether
// there is one.
func allowOf(t *testing.T, c client.Client, ingressRef string) ([]string, bool) {
	t.Helper()
	for _, item := range getPlugin(t, c, "key-auth") {
		if !ruleBindsTo(item, ingressRef) {
			continue
		}
		allow, _, _ := unstructured.NestedStringSlice(item.(map[string]any), "config", "allow")
		if allow == nil {
			allow = []string{}
		}
		return allow, true
	}
	return nil, false
}

func fleetWithBindings(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	f := fleetFixture()
	f.Spec.Gateway.AuthConsumers = []string{"ops", "tenant-a", "tenant-b"}
	base := []client.Object{f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops", "tenant-a": "sk-a", "tenant-b": "sk-b"}),
	}
	r, c := newFleetReconciler(t, append(base, objs...)...)
	reconcileFleet(t, r)
	return c
}

func TestFleetAllowListsFollowBindings(t *testing.T) {
	c := fleetWithBindings(t,
		apiConsumer("ops"), // no bindings: authConsumers applies, as before
		apiConsumer("tenant-a", modelBinding("glm", "glm-5.3")),     // an alias
		apiConsumer("tenant-b", modelBinding("glm-5.3", "glm-5.3")), // the fleet's own name
	)
	direct, ok := allowOf(t, c, "llm-route/llm-fleet-glm-5.3")
	if !ok {
		t.Fatal("no key-auth rule on the direct route")
	}
	// tenant-a is in authConsumers but has bindings, and did not bind this fleet's own name:
	// it may call the fleet only as "glm", i.e. only through the bound route.
	if want := []string{"ops", "tenant-b"}; !reflect.DeepEqual(direct, want) {
		t.Errorf("direct allow = %v, want %v", direct, want)
	}
	bound, ok := allowOf(t, c, "llm-route/llm-fleet-glm-5.3-bound")
	if !ok {
		t.Fatal("no key-auth rule on the bound route")
	}
	if want := []string{"tenant-a"}; !reflect.DeepEqual(bound, want) {
		t.Errorf("bound allow = %v, want %v", bound, want)
	}
}

// A consumer that has bindings, none of them to this fleet, is off it entirely - even though
// the fleet's authConsumers still lists it.
func TestFleetConsumerBoundElsewhereIsOffTheFleet(t *testing.T) {
	other := fleetFixture()
	other.Name, other.Spec.ModelName = "other", "other-model"
	c := fleetWithBindings(t, other, apiConsumer("tenant-a", modelBinding("x", "other")))
	direct, _ := allowOf(t, c, "llm-route/llm-fleet-glm-5.3")
	for _, who := range direct {
		if who == "tenant-a" {
			t.Fatalf("direct allow = %v: tenant-a's bindings do not include this fleet", direct)
		}
	}
	if bound, _ := allowOf(t, c, "llm-route/llm-fleet-glm-5.3-bound"); len(bound) != 0 {
		t.Fatalf("bound allow = %v, want empty", bound)
	}
}

// Without the CRD's objects - or with no consumer using the field - nothing changes: the
// direct allow list is exactly authConsumers.
func TestFleetWithoutBindingsAllowsAuthConsumers(t *testing.T) {
	c := fleetWithBindings(t)
	direct, _ := allowOf(t, c, "llm-route/llm-fleet-glm-5.3")
	if want := []string{"ops", "tenant-a", "tenant-b"}; !reflect.DeepEqual(direct, want) {
		t.Errorf("direct allow = %v, want %v", direct, want)
	}
}

func TestFleetPublishesItsBoundRoute(t *testing.T) {
	c := fleetWithBindings(t)
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route",
		Name: "llm-fleet-glm-5.3-bound"}, &ing); err != nil {
		t.Fatalf("bound route: %v", err)
	}
	if got := ing.Annotations["higress.io/exact-match-header-"+fleetHeader]; got != "llm-route/glm-5.3" {
		t.Errorf("fleet header match = %q", got)
	}
	// It must never match a client's model name: that is the name route's job, and a client
	// that could reach the bound route by name would skip the binding.
	if _, ok := ing.Annotations["higress.io/exact-match-header-"+modelHeader]; ok {
		t.Error("the bound route must not match on the model header")
	}
	if ing.Labels["routing.modelsphere.dev/route"] != "bound" {
		t.Errorf("labels = %v", ing.Labels)
	}
	var direct networkingv1.Ingress
	_ = c.Get(context.Background(), types.NamespacedName{Namespace: "llm-route", Name: "llm-fleet-glm-5.3"}, &direct)
	if !reflect.DeepEqual(direct.Spec, ing.Spec) {
		t.Errorf("bound route backend differs from the direct one:\n%+v\n%+v", direct.Spec, ing.Spec)
	}
}

// The engine and ai-backend-router look a request up by the fleet's own name; a bound
// consumer sent another.
func TestFleetAIProxyMapsEveryNameToTheFleets(t *testing.T) {
	c := fleetWithBindings(t, wasmPlugin("ai-proxy"), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "openresty-keys", Namespace: "llm-route"},
		Data:       map[string][]byte{"gateway": []byte("sk-up")},
	})
	_ = c // the fixture opts out of the upstream key; set one and reconcile again
	f := fleetFixture()
	f.Spec.Gateway.UpstreamAuthSecretRef = "openresty-keys:gateway"
	r, c := newFleetReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"), wasmPlugin("ai-proxy"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops"}),
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "openresty-keys", Namespace: "llm-route"},
			Data:       map[string][]byte{"gateway": []byte("sk-up")},
		},
	)
	reconcileFleet(t, r)
	rule := getPlugin(t, c, "ai-proxy")[0].(map[string]any)
	mapping, _, _ := unstructured.NestedStringMap(rule, "config", "provider", "modelMapping")
	if !reflect.DeepEqual(mapping, map[string]string{"*": "glm-5.3"}) {
		t.Errorf("modelMapping = %v", mapping)
	}
}

// A consumer edit re-renders every fleet on its gateway - including ones it no longer names.
func TestConsumerChangeRequeuesTheGatewaysFleets(t *testing.T) {
	mine, otherGW := fleetFixture(), fleetFixture()
	otherGW.Name, otherGW.Spec.ModelName, otherGW.Spec.Gateway.Namespace = "elsewhere", "elsewhere", "gw-2"
	r, _ := newFleetReconciler(t, mine, otherGW)
	reqs := r.fleetsForConsumer(context.Background(), apiConsumer("tenant-a"))
	if len(reqs) != 1 || reqs[0].Name != "glm-5.3" {
		t.Errorf("requeued %v, want the one fleet on the consumer's gateway", reqs)
	}
	moved := apiConsumer("tenant-a")
	moved.Status.AppliedGatewayNamespace = "gw-2"
	if reqs := r.fleetsForConsumer(context.Background(), moved); len(reqs) != 2 {
		t.Errorf("requeued %v, want both: the consumer moved from gw-2", reqs)
	}
}

// Without the APIConsumer CRD (ConsumersServed false) bindings do not exist: the direct allow
// list is exactly authConsumers, whatever objects a test or a stale cache might hold.
func TestFleetIgnoresBindingsWhenConsumersAreNotServed(t *testing.T) {
	f := fleetFixture()
	f.Spec.Gateway.AuthConsumers = []string{"ops", "tenant-a"}
	r, c := newFleetReconciler(t, f,
		modelRoute("glm-53-h100", "llm-route", "glm-53-h100", 2, true),
		modelRoute("glm-53-ascend", "llm-route", "glm-53-ascend", 1, true),
		wasmPlugin("ai-backend-router"),
		keyAuthPlugin(map[string]string{"ops": "sk-ops", "tenant-a": "sk-a"}),
		apiConsumer("tenant-a", modelBinding("glm", "glm-5.3")),
	)
	r.ConsumersServed = false
	reconcileFleet(t, r)
	direct, _ := allowOf(t, c, "llm-route/llm-fleet-glm-5.3")
	if want := []string{"ops", "tenant-a"}; !reflect.DeepEqual(direct, want) {
		t.Errorf("direct allow = %v, want %v", direct, want)
	}
}

// The binding watches ignore status heartbeats: each one would re-render every fleet on the
// gateway. A spec edit, or the consumer becoming programmed, does reach them.
func TestBindingWatchesIgnoreHeartbeats(t *testing.T) {
	old := apiConsumer("tenant-a", modelBinding("qwen", "glm-5.3"))
	old.Generation = 1
	beat := old.DeepCopy()
	now := metav1.Now()
	beat.Status.LastSyncTime = &now
	if consumerBindingChanged.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: beat}) {
		t.Error("a status heartbeat triggers the binding reconcilers")
	}
	edit := old.DeepCopy()
	edit.Generation = 2
	if !consumerBindingChanged.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: edit}) {
		t.Error("a spec edit does not trigger them")
	}
	unprogrammed := old.DeepCopy()
	unprogrammed.Status.Conditions[0].Status = metav1.ConditionFalse
	if !consumerBindingChanged.Update(event.UpdateEvent{ObjectOld: unprogrammed, ObjectNew: old}) {
		t.Error("becoming programmed does not trigger them")
	}
	f := fleetFixture()
	fbeat := f.DeepCopy()
	fbeat.Status.ObservedGeneration = 9
	if fleetBindingChanged.Update(event.UpdateEvent{ObjectOld: f, ObjectNew: fbeat}) {
		t.Error("a fleet status write triggers the name-route reconciler")
	}
	fedit := f.DeepCopy()
	fedit.Generation++
	if !fleetBindingChanged.Update(event.UpdateEvent{ObjectOld: f, ObjectNew: fedit}) {
		t.Error("a fleet spec edit does not trigger it")
	}
}
