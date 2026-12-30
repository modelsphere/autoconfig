package main

import (
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes/fake"

	"autoconfig/internal/controller"
)

// A cluster without Higress must not stop this binary from starting. The key-auth watch is a
// For() watch, so its informer is built at startup and blocks on the cache syncing: register
// it where the kind is not served and the manager exits when CacheSyncTimeout runs out, the
// pod crash-loops, and ModelRoute goes down with it - openresty peers, CART workers,
// monitor.conf. Most clusters are in that state, since enabled.higress is false by default
// while this release ships the APIConsumer CRD everywhere.
//
// So "is WasmPlugin served" has to be answerable, and a missing group has to be an answer
// rather than an error.
func TestKindServed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		resources []*metav1.APIResourceList
		want      bool
	}{
		{
			name: "higress installed",
			resources: []*metav1.APIResourceList{{
				GroupVersion: wasmPluginGroupVersion,
				APIResources: []metav1.APIResource{{Kind: "WasmPlugin"}, {Kind: "McpBridge"}},
			}},
			want: true,
		},
		{
			// The common case: no Higress at all. Must come back false, not an error.
			name:      "group absent",
			resources: nil,
			want:      false,
		},
		{
			// The group exists but not this kind - an older or trimmed Higress.
			name: "group without the kind",
			resources: []*metav1.APIResourceList{{
				GroupVersion: wasmPluginGroupVersion,
				APIResources: []metav1.APIResource{{Kind: "McpBridge"}},
			}},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs := fake.NewSimpleClientset()
			cs.Discovery().(*fakediscovery.FakeDiscovery).Resources = tc.resources
			got, err := kindServed(cs, wasmPluginGroupVersion, "WasmPlugin")
			if err != nil {
				t.Fatalf("a cluster without Higress must not be an error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("kindServed = %v, want %v", got, tc.want)
			}
		})
	}
}

// The gate itself. Trivial today, and separate because what it decides is not: the key-auth
// watch is a For(), so its informer is built at startup and waited on, and registering it
// where Higress is absent makes the manager exit - crash-looping the pod and taking
// ModelRoute down with it. If this ever grows a second condition, it has a place to go and a
// test that says what it is for.
func TestKeyAuthWatchWanted(t *testing.T) {
	if keyAuthWatchWanted(false) {
		t.Fatal("the key-auth watch would be registered on a cluster without Higress")
	}
	if !keyAuthWatchWanted(true) {
		t.Fatal("the key-auth watch would be skipped on a cluster that has Higress - then " +
			"nothing creates key-auth's consumers key and the gateway stays FAIL_CLOSE")
	}
}

// The name-route reconciler watches both binding kinds, so it is registered only when both
// CRDs are served. ModelFleet without APIConsumer is a real state (CRDs from an older chart):
// registering it there blocks the cache sync and crash-loops the manager.
func TestNameRoutesWanted(t *testing.T) {
	for _, tc := range []struct {
		served map[string]bool
		want   bool
	}{
		{map[string]bool{"ModelRoute": true}, false},
		{map[string]bool{"ModelRoute": true, "ModelFleet": true}, false},
		{map[string]bool{"ModelRoute": true, "APIConsumer": true}, false},
		{map[string]bool{"ModelRoute": true, "ModelFleet": true, "APIConsumer": true}, true},
	} {
		if got := nameRoutesWanted(tc.served); got != tc.want {
			t.Errorf("nameRoutesWanted(%v) = %v, want %v", tc.served, got, tc.want)
		}
	}
}

// A discovery failure for a group this project does not own must not stop the binary. The
// gate's own plumbing used to return the error, which aborted startup - so one flaky call
// crash-looped the pod and took ModelRoute down with it, the exact outcome the gate exists to
// prevent. There is no unit hook on runController, so this pins the contract where it can be
// pinned: the decision function treats "cannot tell" the same as "not served".
func TestDiscoveryFailureLeavesTheWatchUnregistered(t *testing.T) {
	// Through the real path, not keyAuthWatchWanted(false): that only restated its argument.
	// What matters is that a discovery error becomes "not served" rather than "assume yes" -
	// registering a For() watch on a kind that does not exist makes the manager wait for a
	// cache that never syncs and then exit, crash-looping the pod and taking ModelRoute with
	// it on every cluster without Higress.
	cs := fake.NewSimpleClientset()
	cs.Fake.PrependReactor("get", "*", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("the API server is not answering")
	})
	served, err := kindServed(cs, "extensions.higress.io/v1alpha1", "WasmPlugin")
	if err == nil {
		t.Fatal("a discovery failure was reported as a successful answer")
	}
	if served {
		t.Fatal("a discovery failure came back as \"the kind is served\": the watch would be " +
			"registered on a cluster that may not have Higress at all")
	}
	if keyAuthWatchWanted(served) {
		t.Fatal("the gate wants the watch after a discovery failure")
	}
}

// The four consumer-side controllers all exist to write key-auth, so an install that does not
// manage it has nothing for them to do - and plenty for them to break, since ourGateway()
// claims any unlabelled key-auth in the gateway namespace. Decided at startup, because by the
// time a fleet exists they are already running.
func TestConsumerControllersWanted(t *testing.T) {
	standalone, err := controller.ParsePluginPolicy("all", "any")
	if err != nil {
		t.Fatal(err)
	}
	if !consumerControllersWanted(standalone) {
		t.Fatal("a standalone install must keep the consumer-side controllers")
	}
	shared, err := controller.ParsePluginPolicy("ai-backend-router,ai-stream-guard", "none")
	if err != nil {
		t.Fatal(err)
	}
	if consumerControllersWanted(shared) {
		t.Fatal("an install that does not manage key-auth must not run them")
	}
	// Named explicitly, which is the in-between case: the gateway is shared but its consumer
	// list is still ours.
	mixed, err := controller.ParsePluginPolicy("ai-backend-router,key-auth", "none")
	if err != nil {
		t.Fatal(err)
	}
	if !consumerControllersWanted(mixed) {
		t.Fatal("key-auth named in the set must keep them")
	}
}
