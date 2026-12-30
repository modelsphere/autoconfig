package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	routingv1 "autoconfig/api/v1alpha1"
)

// threeGateways: a fleet and a full set of plugins in gw-a, gw-b and gw-c. A write to a plugin
// for which broken["<namespace>/<name>"] is set fails.
func threeGateways(t *testing.T, f *routingv1.ModelFleet) (*ModelFleetReconciler, client.Client, map[string]bool) {
	t.Helper()
	f.Spec.Gateway.UpstreamAuthSecretRef = "openresty-keys:gateway" // so that ai-proxy gets a rule
	objs := []client.Object{f, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: f.Namespace, Name: "openresty-keys"},
		Data:       map[string][]byte{"gateway": []byte("sk-upstream")}}}
	for _, ns := range []string{"gw-a", "gw-b", "gw-c"} {
		objs = append(objs, wasmPluginIn(ns, "ai-backend-router"), wasmPluginIn(ns, "ai-proxy"),
			keyAuthPluginIn(ns, map[string]string{"ops": "sk-ops"}))
	}
	r, c := newFleetReconciler(t, readyRoutes(objs...)...)
	broken := map[string]bool{}
	fail := func(o client.Object) error {
		if broken[o.GetNamespace()+"/"+o.GetName()] {
			return errors.New("admission webhook refused it")
		}
		return nil
	}
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if err := fail(o); err != nil {
				return err
			}
			return cl.Update(ctx, o, opts...)
		},
		Patch: func(ctx context.Context, cl client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
			if err := fail(o); err != nil {
				return err
			}
			return cl.Patch(ctx, o, p, opts...)
		},
	})
	return r, c, broken
}

func fleetIn(ns string) *routingv1.ModelFleet {
	f := fleetFixture()
	f.Spec.Gateway.Namespace = ns
	return f
}

func moveTo(t *testing.T, c client.Client, ns string) {
	t.Helper()
	f := getFleet(t, c)
	f.Spec.Gateway.Namespace = ns
	update(t, c, f)
}

func wantRecorded(t *testing.T, c client.Client, want ...string) {
	t.Helper()
	got := slices.Sorted(slices.Values(getFleet(t, c).Status.AppliedGatewayNamespaces))
	if !slices.Equal(got, want) {
		t.Errorf("appliedGatewayNamespaces = %v, want %v", got, want)
	}
}

func wantNothingIn(t *testing.T, c client.Client, namespaces ...string) {
	t.Helper()
	for _, ns := range namespaces {
		for _, p := range []string{"ai-backend-router", "ai-proxy", "key-auth"} {
			if n := len(getPluginIn(t, c, ns, p)); n != 0 {
				t.Errorf("%s/%s still has %d rule(s)", ns, p, n)
			}
		}
	}
}

// halfWayToB: synced in gw-a, then moved to gw-b where one plugin could not be written.
func halfWayToB(t *testing.T) (*ModelFleetReconciler, client.Client, map[string]bool) {
	t.Helper()
	r, c, broken := threeGateways(t, fleetIn("gw-a"))
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantRecorded(t, c, "gw-a")
	broken["gw-b/key-auth"] = true
	moveTo(t, c, "gw-b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "PluginError", "key-auth")
	if len(getPluginIn(t, c, "gw-b", "ai-proxy")) == 0 {
		t.Fatal("precondition: the upstream key was not written to gw-b")
	}
	// Still served by the rules in gw-a, key-auth's above all.
	if len(getPluginIn(t, c, "gw-a", "key-auth")) == 0 {
		t.Error("the live route has no key-auth rule in either namespace")
	}
	wantRecorded(t, c, "gw-a", "gw-b")
	return r, c, broken
}

func TestSecondMoveCleansTheHalfWrittenNamespace(t *testing.T) {
	r, c, broken := halfWayToB(t)
	delete(broken, "gw-b/key-auth")
	moveTo(t, c, "gw-c")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantNothingIn(t, c, "gw-a", "gw-b")
	wantRecorded(t, c, "gw-c")
}

func TestDisableAfterSecondMoveCleansTheHalfWrittenNamespace(t *testing.T) {
	r, c, broken := halfWayToB(t)
	delete(broken, "gw-b/key-auth")
	f := disableAll(getFleet(t, c))
	f.Spec.Gateway.Namespace = "gw-c"
	update(t, c, f)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "AllMembersDisabled", "")
	wantNothingIn(t, c, "gw-a", "gw-b", "gw-c")
	wantRecorded(t, c)
}

func TestDeletionAfterSecondMoveCleansTheHalfWrittenNamespace(t *testing.T) {
	r, c, broken := halfWayToB(t)
	delete(broken, "gw-b/key-auth")
	moveTo(t, c, "gw-c")
	if err := c.Delete(context.Background(), getFleet(t, c)); err != nil {
		t.Fatal(err)
	}
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	wantNothingIn(t, c, "gw-a", "gw-b", "gw-c")
}

// A namespace that did not come clean stays on record, through further moves, until it does.
func TestFailedWithdrawalKeepsTheNamespaceOnRecord(t *testing.T) {
	r, c, broken := threeGateways(t, fleetIn("gw-a"))
	reconcileFleet(t, r)
	broken["gw-a/ai-backend-router"] = true
	for _, ns := range []string{"gw-b", "gw-c"} {
		moveTo(t, c, ns)
		reconcileFleet(t, r)
		wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", "gw-a")
		wantRecorded(t, c, "gw-a", ns)
	}
	delete(broken, "gw-a/ai-backend-router")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantNothingIn(t, c, "gw-a", "gw-b")
	wantRecorded(t, c, "gw-c")
}

// A fleet last synced by a version without the list.
func TestUpgradeSeedsTheNamespaceRecord(t *testing.T) {
	r, c, _ := threeGateways(t, fleetIn("gw-a"))
	reconcileFleet(t, r)
	f := getFleet(t, c)
	f.Status.AppliedGatewayNamespaces = nil
	if err := c.Status().Update(context.Background(), f); err != nil {
		t.Fatal(err)
	}
	moveTo(t, c, "gw-b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantNothingIn(t, c, "gw-a")
	wantRecorded(t, c, "gw-b")
}

// The record is written before the rules: with no record, no rule.
func TestNothingIsWrittenWhenTheRecordCannotBe(t *testing.T) {
	r, c, _ := threeGateways(t, fleetIn("gw-a"))
	reconcileFleet(t, r)
	moveTo(t, c, "gw-b")
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch,
			...client.SubResourcePatchOption) error {
			return errors.New("etcd is read-only")
		},
	})
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "StatusError", "nothing was written")
	wantNothingIn(t, c, "gw-b")
	if len(getPluginIn(t, c, "gw-a", "ai-backend-router")) == 0 {
		t.Error("the live rules in gw-a are gone")
	}
}

// An older CRD drops the list: a fleet that stays put works as before, a move is refused.
func TestOldCRDRefusesOnlyTheMove(t *testing.T) {
	r, c, _ := threeGateways(t, fleetIn("gw-a"))
	drop := func(o client.Object) {
		if f, ok := o.(*routingv1.ModelFleet); ok {
			f.Status.AppliedGatewayNamespaces = nil
		}
	}
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch,
			opts ...client.SubResourcePatchOption) error {
			drop(o)
			return cl.SubResource(sub).Patch(ctx, o, p, opts...)
		},
	})
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	moveTo(t, c, "gw-b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "CRDOutdated", "apply --server-side")
	wantNothingIn(t, c, "gw-b")
	if len(getPluginIn(t, c, "gw-a", "ai-backend-router")) == 0 {
		t.Error("the live rules in gw-a are gone")
	}
}

// A round that keeps failing settles: a status write is an event that starts the next round.
func TestFailingMoveDoesNotRewriteTheRecord(t *testing.T) {
	r, c, _ := halfWayToB(t)
	reconcileFleet(t, r)
	before := getFleet(t, c).ResourceVersion
	reconcileFleet(t, r)
	if after := getFleet(t, c).ResourceVersion; after != before {
		t.Errorf("the fleet was written again (%s -> %s) by a round that changed nothing", before, after)
	}
}

// A namespace that cannot be cleaned up does not keep a new fleet offline.
func TestStuckOldNamespaceDoesNotBlockTheIngress(t *testing.T) {
	r, c, broken := threeGateways(t, fleetIn("gw-a"))
	broken["gw-a/key-auth"] = true
	reconcileFleet(t, r) // never synced
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "PluginError", "key-auth")
	broken["gw-a/ai-backend-router"] = true
	moveTo(t, c, "gw-b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", "gw-a")
	f := getFleet(t, c)
	var ing networkingv1.Ingress
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: f.Namespace, Name: ingressName(f)}, &ing); err != nil {
		t.Errorf("the fleet is not published: %v", err)
	}
	wantRecorded(t, c, "gw-a", "gw-b")
}

// A passthrough plugin dropped from the spec in the same edit as the move, which then takes more
// than one round: its rule in the old namespace is still found.
func TestExtraPluginRemovedDuringAMoveIsWithdrawnFromTheOldNamespace(t *testing.T) {
	f := fleetIn("gw-a")
	f.Spec.Gateway.ExtraPlugins = map[string]apiextensionsv1.JSON{"my-plugin": {Raw: []byte(`{"a":1}`)}}
	r, c, broken := threeGateways(t, f)
	for _, ns := range []string{"gw-a", "gw-b"} {
		if err := c.Create(context.Background(), wasmPluginIn(ns, "my-plugin")); err != nil {
			t.Fatal(err)
		}
	}
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	broken["gw-b/key-auth"] = true
	f = getFleet(t, c)
	f.Spec.Gateway.Namespace, f.Spec.Gateway.ExtraPlugins = "gw-b", nil
	update(t, c, f)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	delete(broken, "gw-b/key-auth")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	if n := len(getPluginIn(t, c, "gw-a", "my-plugin")); n != 0 {
		t.Errorf("gw-a/my-plugin still has %d rule(s)", n)
	}
	if got := getFleet(t, c).Status.AppliedExtraPlugins; len(got) != 0 {
		t.Errorf("appliedExtraPlugins = %v after a completed move", got)
	}
}

// The same for a built-in plugin this install stops managing half way through a move.
func TestUnmanagedPluginIsWithdrawnFromTheOldNamespaceAfterAFailedMove(t *testing.T) {
	r, c, broken := halfWayToB(t)
	r.Plugins, _ = ParsePluginPolicy("ai-backend-router,key-auth", "any")
	f := getFleet(t, c)
	f.Spec.Gateway.UpstreamAuthSecretRef = ""
	update(t, c, f)
	reconcileFleet(t, r)
	reconcileFleet(t, r)
	delete(broken, "gw-b/key-auth")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantNothingIn(t, c, "gw-a")
	if n := len(getPluginIn(t, c, "gw-b", "ai-proxy")); n != 0 {
		t.Errorf("gw-b/ai-proxy still has %d rule(s)", n)
	}
}

// The Ingress stays live through a move, so the old gateway keeps its key-auth rule for as long
// as it has any other: ai-proxy's would lend the upstream key to anybody.
func TestOldNamespaceKeepsKeyAuthUntilTheRestIsOut(t *testing.T) {
	r, c, broken := threeGateways(t, fleetIn("gw-a"))
	reconcileFleet(t, r)
	broken["gw-a/ai-proxy"] = true
	moveTo(t, c, "gw-b")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionFalse, "WithdrawError", "ai-proxy in gw-a")
	if len(getPluginIn(t, c, "gw-a", "ai-proxy")) == 0 || len(getPluginIn(t, c, "gw-a", "key-auth")) == 0 {
		t.Error("gw-a has an ai-proxy rule and no key-auth rule")
	}
	delete(broken, "gw-a/ai-proxy")
	reconcileFleet(t, r)
	wantCond(t, c, condGatewaySynced, metav1.ConditionTrue, "Synced", "")
	wantNothingIn(t, c, "gw-a")
}
