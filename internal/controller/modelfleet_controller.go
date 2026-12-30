// ModelFleet reconciler: watch ModelFleet → resolve each member's ModelRoute → render the
// Higress objects that make the members one model behind one address → write status back.
//
// Why here and not in the gateway's own control plane: Higress decides which config sources it
// reads inside pkg/ingress/kube, with no registration point for another translator, so teaching
// it this CR means carrying a patch through every upstream bump. Half of this reconcile is not
// the gateway's business anyway — resolving ModelRoutes, summing capacity, renormalising
// weights, writing status.
package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	routingv1 "autoconfig/api/v1alpha1"
	"autoconfig/internal/sink"
)

const (
	fleetFinalizer = "routing.modelsphere.dev/fleet-cleanup"
	// fleetResyncEvery: fallback resync. The gateway's own config push is seconds-scale, and
	// a member's readiness changes without this CR changing, so we re-render periodically
	// rather than only on events.
	fleetResyncEvery  = 30 * time.Second
	condGatewaySynced = "GatewaySynced"
	condPolicyApplied = "PolicyApplied"
	condReady         = "Ready"
	// condStreamGuard: is the repetition guard running on this route? A condition of its own
	// rather than a sentence inside GatewaySynced's message, because an alert rule can match
	// a condition and cannot match prose - and "this route has no guard" is exactly the state
	// that is otherwise indistinguishable, from outside, from a guarded one.
	condStreamGuard = "StreamGuardActive"

	defaultGatewayNamespace = "higress-system"
	defaultUpstreamService  = "openresty"
	defaultUpstreamPort     = 8080
	// defaultUpstreamSecret: where the openresty API key already lives on these clusters, as
	// a Secret mounted into the openresty pods. Defaulting to it keeps the credential out of
	// every ModelFleet: the gateway needs the same key as every other caller of openresty, so
	// naming it per fleet was asking each fleet to repeat one cluster-wide fact.
	defaultUpstreamSecret = "openresty-api-keys:keys"
	// upstreamAuthNone: the explicit opt-out, for an openresty with auth turned off.
	upstreamAuthNone = "none"

	// modelHeader: model-router copies body.model into this header before routing, because
	// Envoy cannot match on a body field. Every per-model Ingress matches on it.
	modelHeader = "x-higress-llm-model"

	// The built-in plugins, named rather than spelled out at every call site: an install can
	// now manage a subset of them, so the names are compared as well as rendered.
	pluginBackendRouter = "ai-backend-router"
	pluginKeyAuth       = "key-auth"
	pluginAIProxy       = "ai-proxy"
	pluginAIStatistics  = "ai-statistics"
	pluginStreamGuard   = "ai-stream-guard"
)

// wasmPluginGVK: Higress's WasmPlugin. Handled unstructured on purpose — pulling in the
// Higress API module for one CRD would tie this controller's build to the gateway's release
// cadence, and the only part of the object we touch is a list of match rules.
var wasmPluginGVK = schema.GroupVersionKind{
	Group: "extensions.higress.io", Version: "v1alpha1", Kind: "WasmPlugin",
}

// fleetPlugin is one of the gateway plugins whose match rules this controller owns per route.
type fleetPlugin struct {
	// name of the WasmPlugin object in the gateway namespace.
	name string
	// tolerateMissing: may this plugin be absent even though we had a rule to write?
	//
	// Normally no: a fleet that asked for an allow-list and got no key-auth is an
	// unauthenticated route, and that is worse as a silent skip than as a failed sync.
	// Having nothing to write is always tolerated - that is just a plugin this cluster does
	// not use. The exceptions are per-plugin and depend on what the fleet actually asked
	// for, so this is a decision rather than a constant.
	tolerateMissing func(*fleetRender) bool
	// yields: on an external route whose owner already has a rule in this plugin, leave theirs
	// and carry on. For the plugins the route works without; the others refuse the route.
	yields bool
	// overridable: may a fleet replace this plugin's config wholesale through
	// gateway.extraPlugins?
	//
	// Stated per plugin rather than derived from one of the other fields. It used to be
	// "tolerateMissing == nil", which silently made ai-proxy overridable the moment that got
	// a tolerance - and ai-proxy carries the upstream credential, so the CR could then supply
	// it verbatim while the Secret-derived one was never programmed, with a healthy sync.
	// There is no CEL rule to fall back on (see the field's doc), so this is the only guard.
	overridable bool
	// copyDefaultConfig: write this plugin's own spec.defaultConfig as the rule's config.
	//
	// Needed because of a layer above the plugin: with defaultConfigDisable true, the Higress
	// controller does not send defaultConfig to the gateway at all - only `_rules_` - so a
	// rule that counted on the plugin merging it over the global config gets an EMPTY global
	// and fails to parse. Measured on the test cluster, after this controller had already
	// shipped empty rules on the strength of reading the plugin's own parseRuleConfig, which
	// is correct about the plugin and silent about what reaches it.
	//
	// So the thresholds still live in one place - the chart's defaultConfig - and this copies
	// them per route rather than restating them.
	copyDefaultConfig bool
	// unusable: may this plugin's own global config make our rule unwritable? Returns a
	// reason, or "" when the rule is safe to write.
	//
	// It covers the gap tolerateMissing does not: the plugin object EXISTS but its
	// defaultConfig cannot support the rule we were about to add. Writing it anyway is worse
	// than not writing it - a plugin that fails to load stalls the config push for EVERY
	// plugin on that gateway, so one fleet's rule takes down key-auth, the backend router and
	// everything else on it.
	unusable func(obj *unstructured.Unstructured) string
	// config renders this plugin's per-route config; returning nil means "no rule for this
	// fleet", which removes any rule we previously wrote.
	config func(*fleetRender) (any, error)
	// bound: this entry is the rule for the fleet's BOUND route (reached through a
	// per-consumer binding) rather than its direct one. Only key-auth has such an entry: its
	// allow list differs per route, every other plugin's rule covers both routes.
	bound bool
	// directOnly: this entry's rule covers the direct route alone, because the bound route
	// has an entry of its own (key-auth).
	directOnly bool
}

// ModelFleetReconciler reconciles ModelFleet.
type ModelFleetReconciler struct {
	client.Client
	// APIReader reads straight from the API server, bypassing the manager's cache. Secrets go
	// through it: a cached Get on a Secret starts an informer over EVERY Secret in the
	// cluster, which is a memory footprint and a blast radius out of all proportion to
	// needing one key. Nil falls back to the cached client, which keeps the tests simple.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	// ConsumersServed: the APIConsumer CRD is installed, so per-consumer bindings
	// (APIConsumer.spec.models) apply and are watched. False means authConsumers alone, as
	// before bindings existed - and, importantly, no APIConsumer informer: a watch on a kind
	// that is not served blocks the cache sync and crash-loops the whole manager.
	ConsumersServed bool
	// Plugins: which gateway plugins this install owns, and what a fleet may pass through.
	// The zero value is a standalone install, which is what every existing deployment is.
	Plugins PluginPolicy
}

// reader returns the uncached reader when one is wired up.
func (r *ModelFleetReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=modelfleets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=modelfleets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=routing.modelsphere.dev,resources=modelfleets/finalizers,verbs=update
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=extensions.higress.io,resources=wasmplugins,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get

// fleetRender is everything the renderers need, resolved once per reconcile.
type fleetRender struct {
	fleet      *routingv1.ModelFleet
	modelName  string
	ingressRef string // "ns/name", how a WasmPlugin match rule names our Ingress
	// boundIngressRef: the fleet's bound route ("ns/name"), reached only through a
	// per-consumer binding. Always set, so a rule for it can be withdrawn even when the
	// fleet no longer has the route.
	boundIngressRef string
	// hasBound: the fleet publishes a bound route. False for a public fleet: bindings to it
	// are refused, because a public route carries no authenticated caller to bind on. Also
	// false on a gateway-owned route: the bound route is an Ingress of ours, and there is
	// none.
	hasBound bool
	// external: the route belongs to the gateway (spec.gateway.externalRoute). No Ingress is
	// created, deleted or named after this fleet; ingressRef is the route it was given.
	external bool
	// directAllow / boundAllow: key-auth's allow lists for the two routes, after bindings.
	directAllow []string
	boundAllow  []string
	// boundConsumers: every consumer with a binding in effect to this fleet, for status.
	boundConsumers []string
	members        []sink.FleetMemberView
	effective      map[string]int32
	upstreamKey    string
	// upstreamKeyDefaulted: the credential came from the default Secret, not from a named one.
	upstreamKeyDefaulted bool
	// defaultMember: the member the plugin falls back to, with the default expanded.
	defaultMember string
	// skippedPlugins: rules this round did not write because the plugin's own global config
	// could not support them. Surfaced on the fleet, because the alternative to writing them
	// was silence about a protection that is not running.
	skippedPlugins []string
	// ownersRule: the plugins left to a rule the external route's owner has there.
	ownersRule map[string]bool
	// gatewayNS: which gateway namespace to write to. Empty means the one the spec names;
	// it is set explicitly only when withdrawing rules from a namespace the spec no longer
	// points at.
	gatewayNS string
	// uncovered: members a traffic policy exists but does not mention, and which are
	// therefore out of rotation.
	uncovered []string
	// appliedExtras: the extraPlugins keys written this round, for status.
	appliedExtras []string
	// droppedBuiltins: the no longer managed plugins whose rule this round took off the fleet's
	// own route. From then on a rule there is somebody else's.
	droppedBuiltins []string
	// guardActive / guardReason / guardMsg: did the repetition guard end up running on this
	// route, and if not, why. Carried out of applyPluginRules so the condition can say it in
	// a form an alert rule matches - the absent case especially, which used to be the one
	// outcome nothing recorded at all.
	guardActive bool
	guardReason string
	guardMsg    string
	// orphans: trafficPolicy entries naming members that no longer exist. Reported, never
	// rejected: refusing the policy would deadlock console's member delete against
	// decision-gen's stale policy, with neither side able to write first.
	orphans []string
}

func (r *ModelFleetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Read live, not from the cache: status.appliedExternalRoutes is the only record of which
	// rules on somebody else's route are ours. Acting on a copy from before the last write to
	// it would forget one - on the deletion path, for good.
	var fleet routingv1.ModelFleet
	if err := r.reader().Get(ctx, req.NamespacedName, &fleet); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	recorded, err := r.ensureBuiltinRecord(ctx, &fleet)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !recorded && len(r.Plugins.builtins()) < len(fleetPlugins()) {
		log.Error(nil, "the ModelFleet CRD in this cluster is older than this controller: rules in "+
			"plugins it no longer manages cannot be told from the gateway owner's, and are left")
		if fleet.DeletionTimestamp.IsZero() && !allMembersDisabled(&fleet) {
			r.setFleetStatus(ctx, req.NamespacedName, nil, condGatewaySynced, metav1.ConditionFalse,
				"CRDOutdated", "this install sets --managed-plugins, which needs the ModelFleet CRD "+
					"of this version, and helm upgrade does not update CRDs: apply it with kubectl "+
					"apply --server-side (nothing was written; a live route keeps its last configuration)")
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
	}

	if !fleet.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&fleet, fleetFinalizer) {
			// Teardown is the mirror of creation: the route goes first, the rules after.
			//
			// Leaving the Ingress to be garbage-collected means it outlives this cleanup -
			// GC only runs once the finalizer is gone - so withdrawing key-auth's rule while
			// it is still live leaves the route reachable with no authentication, and the
			// gateway chart's globalAuth is false, which means a route with no rule is open.
			// Cleanup also collects errors and carries on, so one failed withdrawal would
			// leave that state in place through every retry rather than for an instant.
			// Deleting the Ingress ourselves and waiting for it to be gone closes the window.
			gone, err := r.deleteIngress(ctx, &fleet)
			if err != nil {
				// External routes have nothing to do with that Ingress.
				err = errors.Join(err, r.releaseExternalRoutes(ctx, &fleet, nil))
				r.setFleetStatus(ctx, req.NamespacedName, nil, condGatewaySynced, metav1.ConditionFalse,
					"WithdrawError", err.Error())
				return ctrl.Result{}, err
			}
			if !gone {
				return r.waitForOwnIngress(ctx, req.NamespacedName, &fleet, nil), nil
			}
			// The plugin rules live in another namespace, in objects we do not own, so they
			// have to be withdrawn by hand before we let the object go.
			if err := r.cleanupPluginRules(ctx, &fleet); err != nil {
				r.setFleetStatus(ctx, req.NamespacedName, nil, condGatewaySynced, metav1.ConditionFalse,
					"WithdrawError", err.Error())
				return ctrl.Result{}, err
			}
			if err := r.patchFinalizer(ctx, &fleet, false); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}
	if !controllerutil.ContainsFinalizer(&fleet, fleetFinalizer) {
		if err := r.patchFinalizer(ctx, &fleet, true); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	// A route whose owner has named another fleet is let go of before anything else: that fleet
	// waits for it, and two fleets trading routes would otherwise wait for each other forever.
	//
	// Failing to is reported, not returned on: it must not freeze the route the fleet is on now,
	// least of all the kill switch below. The release at the end of the round tries again.
	released := r.releaseHandedOver(ctx, &fleet)

	// Before the spec is judged: taking a model offline has to work on a fleet whose spec this
	// install refuses, or whose Secret has gone.
	if allMembersDisabled(&fleet) {
		rend, resolveErr := r.resolve(ctx, &fleet)
		if resolveErr != nil {
			rend = offlineRender(&fleet)
		}
		// Route first, rules after - the teardown order, for the same reason: a live Ingress
		// whose key-auth rule has already gone is an open route.
		gone, err := r.deleteIngress(ctx, &fleet)
		if err != nil {
			err = errors.Join(err, r.releaseExternalRoutes(ctx, &fleet, nil))
			r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
				"WithdrawError", fmt.Sprintf("every member is disabled, but this fleet's route "+
					"could not be taken down: %v", err))
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
		if !gone {
			return r.waitForOwnIngress(ctx, req.NamespacedName, &fleet, rend), nil
		}
		if err := r.cleanupPluginRules(ctx, &fleet); err != nil {
			r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
				"WithdrawError", err.Error())
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
		// Synced is True: the gateway matches what the object asks for. Ready is False, and
		// says why - the model is intentionally offline, not broken.
		msg := "every member is disabled: this model's route is withdrawn, so the gateway " +
			"answers 404 for it rather than serving from a drained member"
		if rend.external {
			msg = "every member is disabled: this fleet's rules are off the external route, but " +
				"the route itself is still live and is not this controller's to take down - its " +
				"owner has to, to stop requests reaching its backend"
		}
		if resolveErr != nil {
			msg += "; before a member can be enabled again: " + resolveErr.Error()
		}
		rend.appliedExtras = nil // withdrawn just now
		rend.noteGuard(false, "AllMembersDisabled", "this fleet has no rules on the gateway "+
			"while every member is disabled, the repetition guard's included")
		r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionTrue,
			"AllMembersDisabled", msg)
		return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
	}

	rend, err := r.resolve(ctx, &fleet)
	if err != nil {
		// Nothing has been written at this point, which for a fleet that is already live
		// means its route keeps serving on its last good configuration. Say so in the
		// message: "ResolveError" on its own reads as "the route is down", and an operator
		// who believes that will go looking in the wrong place.
		r.setFleetStatus(ctx, req.NamespacedName, nil, condGatewaySynced, metav1.ConditionFalse,
			"ResolveError", err.Error()+" (nothing was written; any rules already on the "+
				"gateway are unchanged and a live route keeps serving its last configuration)"+released)
		return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
	}

	// A fleet that is (now) public has no bound route. Take it down BEFORE the rules run:
	// applyPluginRules withdraws the bound route's key-auth rule for a public fleet, and a
	// live route without its key-auth rule is an open one - route first, rules after, as in
	// every teardown here.
	if !rend.hasBound && !rend.external {
		gone, err := r.deleteIngressNamed(ctx, &fleet, boundIngressName(&fleet))
		if err != nil {
			r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
				"IngressError", fmt.Sprintf("take down the bound route of a public fleet: %v", err))
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
		if !gone {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	}

	var attached *routingv1.AppliedExternalRoute
	if rend.external {
		if attached, err = r.attachExternalRoute(ctx, rend); err != nil {
			r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
				"ExternalRouteError", err.Error()+released)
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
	}

	// Plugin rules first, Ingress last. The Ingress is what makes the route reachable, so
	// everything that guards it has to be in place before it exists: writing the Ingress
	// first means that a failure half way through the plugins publishes a live route whose
	// key-auth rule was never written — unauthenticated, answering 200, with nothing but a
	// GatewaySynced=False on the CR to say so.
	//
	// A match rule naming an Ingress that does not exist yet is inert, so this order has no
	// window of its own.
	if err := r.applyPluginRules(ctx, rend); err != nil {
		r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse, "PluginError", err.Error()+released)
		return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
	}
	if err := r.applyIngress(ctx, rend); err != nil {
		r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse, "IngressError", err.Error()+released)
		return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
	}

	// Everything the fleet used to be served from, taken down only now that where it is served
	// from today is complete. The other order turns a move that cannot finish - a plugin
	// missing in the new gateway namespace, a refused extraPlugins entry - into an outage.
	if rend.external {
		// Our own Ingress before its rules, as in every teardown here: a live route whose
		// key-auth rule has gone is an open one.
		gone, err := r.deleteIngress(ctx, &fleet)
		if err == nil && !gone {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if err == nil {
			err = r.withdrawOwnRoute(ctx, &fleet)
		}
		if err != nil {
			err = errors.Join(err, r.releaseExternalRoutes(ctx, &fleet, attached))
			r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
				"WithdrawError", fmt.Sprintf("serving from the external route, but the route this "+
					"fleet published before could not be taken down: %v", err))
			return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
		}
		// Nothing is left on the old route, so only what the spec still names is claimed.
		rend.appliedExtras = slices.DeleteFunc(rend.appliedExtras, func(name string) bool {
			_, wanted := fleet.Spec.Gateway.ExtraPlugins[name]
			return !wanted
		})
	}
	if err := r.releaseExternalRoutes(ctx, &fleet, attached); err != nil {
		r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionFalse,
			"WithdrawError", err.Error())
		return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
	}

	log.V(1).Info("fleet synced", "model", rend.modelName, "members", len(rend.members))
	// Synced, but say what was left out. A rule this round refused to write - because the
	// plugin's own config could not support it - means a protection is not running on this
	// route, and the one thing worse than that is nobody knowing.
	syncMsg := "gateway objects written"
	if len(rend.skippedPlugins) > 0 {
		syncMsg += "; not written: " + strings.Join(rend.skippedPlugins, "; ")
	}
	r.setFleetStatus(ctx, req.NamespacedName, rend, condGatewaySynced, metav1.ConditionTrue, "Synced", syncMsg)
	return ctrl.Result{RequeueAfter: fleetResyncEvery}, nil
}

// waitForOwnIngress: this fleet's own Ingress is still terminating, so the rules guarding it
// stay. The ones on external routes have nothing to do with it and go now.
func (r *ModelFleetReconciler) waitForOwnIngress(ctx context.Context, nn types.NamespacedName,
	fleet *routingv1.ModelFleet, rend *fleetRender) ctrl.Result {
	msg := "waiting for this fleet's own Ingress to finish terminating before its plugin rules are withdrawn"
	if err := r.releaseExternalRoutes(ctx, fleet, nil); err != nil {
		msg += "; " + err.Error()
	}
	r.setFleetStatus(ctx, nn, rend, condGatewaySynced, metav1.ConditionFalse, "Withdrawing", msg)
	return ctrl.Result{RequeueAfter: time.Second}
}

// patchFinalizer adds or removes our finalizer with a merge patch touching nothing else.
//
// A typed Update would send the whole object as this binary's Go types understand it, which
// DROPS any spec field those types do not know - precisely the mechanism that had a build
// from before gateway.extraPlugins existed stripping that field out of every fleet it wrote
// back. Today the controller only ever writes the finalizer, so the exposure is one pass per
// object; but during a rollout, an old replica adding the finalizer to a newly created fleet
// would silently erase the fields the new CRD just accepted. A patch cannot do that.
func (r *ModelFleetReconciler) patchFinalizer(ctx context.Context, fleet *routingv1.ModelFleet, add bool) error {
	before := fleet.DeepCopy()
	if add {
		if !controllerutil.AddFinalizer(fleet, fleetFinalizer) {
			return nil
		}
	} else if !controllerutil.RemoveFinalizer(fleet, fleetFinalizer) {
		return nil
	}
	return r.Patch(ctx, fleet, client.MergeFrom(before))
}

// withdrawFromOldGatewayNamespace takes this fleet's rules back out of the gateway namespace
// it used to write to. Without it, changing spec.gateway.namespace leaves a full set of rules
// in the old namespace bound to this fleet's Ingress reference, which nothing will ever
// remove: the reconciler only ever sees the namespace that is there now, and the finalizer
// cleans up the current one.
func (r *ModelFleetReconciler) withdrawFromOldGatewayNamespace(ctx context.Context, rend *fleetRender) error {
	old := rend.fleet.Status.AppliedGatewayNamespace
	if old == "" || old == gatewayNamespace(rend.fleet) {
		return nil
	}
	stale := &fleetRender{fleet: rend.fleet, ingressRef: rend.ingressRef,
		boundIngressRef: rend.boundIngressRef, gatewayNS: old}
	var errs []string
	for _, p := range r.pluginsOnOwnRoute(rend.fleet) {
		if err := r.upsertMatchRule(ctx, stale, p, nil); err != nil && !isAbsent(err) {
			errs = append(errs, fmt.Sprintf("%s: %v", p.name, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("withdraw rules from the previous gateway namespace %q: %s",
			old, strings.Join(errs, "; "))
	}
	return nil
}

// isPublicRoute: ["*"] in authConsumers, the explicit opt-out from authentication.
//
// The gateway runs with global_auth=false, so a route with no key-auth match rule is open
// rather than denied - which is why an empty list is refused outright instead of quietly
// meaning this. The sentinel keeps the two apart: an open route is a sentence someone wrote.
func isPublicRoute(fleet *routingv1.ModelFleet) bool {
	c := fleet.Spec.Gateway.AuthConsumers
	return len(c) == 1 && c[0] == "*"
}

// routeMaxConcurrency: how many in-flight requests this member can take, read from its
// ModelRoute rather than restated on the fleet.
//
// "per-instance ceiling × discovered backends" is the ModelRoute controller's own rule for
// sizing CART's dynamic concurrency, so using it here means the fleet's capacity and the
// route's cannot disagree. It also tracks scaling by itself: a member that doubles its
// replicas doubles its capacity with nobody editing a field.
//
// 0 when the route declares no ceiling, which is how openresty treats it too (the route's
// default_max applies) - reported as 0 rather than guessed.
// routeMaxConcurrency is how many concurrent requests this route can actually serve: the
// SMALLER of the two ceilings on the path, because either one on its own overstates it.
//
// The backends alone ignore that openresty admits requests to the CART peer, which has a
// limit of its own: 4 x 25 behind a CART that accepts 48 serves 48. The CART peer alone is
// the opposite error: a CART that accepts 200 in front of 4 x 25 does not serve 200, it
// queues the surplus internally. min() is the binding constraint in both directions.
//
// A tier's effective cap comes from peerMaxConcurrency, the same function the ModelRoute
// controller writes into the peers table, rather than from restating its rules here. This
// used to restate them and drifted within a day: `backend-svc` gained a derived cap
// (PR #10) that this function knew nothing about. One route, one answer.
//
// backend-svc is deliberately left out of the min. It is the lowest-priority fallback over
// the SAME backends, so it adds no capacity, and its cap gates only the fallback path - a
// route is not smaller because its fallback is.
//
// 0 means "unknown" and keeps this route out of the fleet's total rather than contributing a
// guess: no ceiling is declared, or there are no ready backends to multiply, or there are
// several backend ceilings, which is several answers and not one.
func routeMaxConcurrency(mr *routingv1.ModelRoute) int32 {
	backends := mr.Status.Backends
	perInstance, backendGroups := 0, 0
	for _, p := range mr.Spec.Nginx.Peers {
		if p.Use == "backend" && p.MaxConcurrency > 0 {
			backendGroups++
			perInstance = p.MaxConcurrency
		}
	}
	backendTotal := 0
	if perInstance > 0 && backendGroups == 1 && backends > 0 {
		backendTotal = perInstance * backends
	}
	cart := 0
	for _, p := range mr.Spec.Nginx.Peers {
		if p.Use != "cart" {
			continue
		}
		if c := peerMaxConcurrency(p, perInstance, backends); c > 0 {
			cart = c
		}
	}
	switch {
	case cart > 0 && backendTotal > 0:
		return int32(min(cart, backendTotal))
	case cart > 0:
		// No usable backend figure, but the CART ceiling is still a real limit, and saying
		// it beats saying nothing.
		return int32(cart)
	default:
		return int32(backendTotal)
	}
}

// checkModelNameIsUnique refuses a model name another fleet on the same gateway already
// serves. Two fleets with the same effective modelName publish two Ingresses carrying the
// same exact-match header, and which one a request lands on is then not defined - the two
// also write decision tables for the same key into the same plugin, each overwriting the
// other's intent on every resync. The API server cannot see this (it is a property of a set
// of objects), so it is checked here.
//
// The older fleet wins, so a mistake in a new one cannot take a route that already serves
// traffic off the air. Ties, which can only happen within one clock tick, go by name.
func (r *ModelFleetReconciler) checkModelNameIsUnique(ctx context.Context, fleet *routingv1.ModelFleet, modelName string) error {
	var list routingv1.ModelFleetList
	if err := r.List(ctx, &list); err != nil {
		return fmt.Errorf("check modelName uniqueness: %w", err)
	}
	gwNS := gatewayNamespace(fleet)
	for i := range list.Items {
		other := &list.Items[i]
		// Identity by name, not by UID: a UID is empty on an object that has not been through
		// the API server, and "self" would then match every fleet in the list.
		if (other.Namespace == fleet.Namespace && other.Name == fleet.Name) ||
			!other.DeletionTimestamp.IsZero() {
			continue
		}
		name := other.Spec.ModelName
		if name == "" {
			name = other.Name
		}
		if name != modelName || gatewayNamespace(other) != gwNS {
			continue
		}
		if fleet.Spec.Gateway.ExternalRoute != "" && other.Spec.Gateway.ExternalRoute != "" {
			// Neither publishes a route, so nothing matches on the name twice: the gateway's
			// owner decides which requests reach which of their two routes.
			continue
		}
		if olderThan(other, fleet) {
			return fmt.Errorf("modelName %q is already served on gateway %q by ModelFleet %s/%s, "+
				"which was created first; two fleets with one model name publish two Ingresses "+
				"matching the same header and the route becomes undefined",
				modelName, gwNS, other.Namespace, other.Name)
		}
	}
	return nil
}

// olderThan: a is the incumbent. Equal timestamps are only possible inside one clock tick, so
// the name breaks the tie - what matters is that both fleets reach the SAME answer, or they
// would each stand down for the other and neither would publish.
func olderThan(a, b *routingv1.ModelFleet) bool {
	at, bt := a.CreationTimestamp.Time, b.CreationTimestamp.Time
	if at.Equal(bt) {
		return a.Namespace+"/"+a.Name < b.Namespace+"/"+b.Name
	}
	return at.Before(bt)
}

// resolve joins the CR's intent with the live state of each member's ModelRoute.
func (r *ModelFleetReconciler) resolve(ctx context.Context, fleet *routingv1.ModelFleet) (*fleetRender, error) {
	rend := &fleetRender{
		fleet:           fleet,
		modelName:       fleet.Spec.ModelName,
		ingressRef:      fleet.Namespace + "/" + ingressName(fleet),
		boundIngressRef: fleet.Namespace + "/" + boundIngressName(fleet),
		hasBound:        !isPublicRoute(fleet),
		// Until a round changes it: a round that fails early must not forget what is live.
		appliedExtras: fleet.Status.AppliedExtraPlugins,
	}
	externalRef, err := externalRouteRef(fleet)
	if err != nil {
		return nil, err
	}
	if externalRef != "" {
		// The bound route is an Ingress this controller creates, and on a gateway-owned route
		// it creates none. A binding has nowhere to land, so there is no bound rule to write
		// and no bound allow-list to resolve.
		rend.external, rend.ingressRef, rend.boundIngressRef, rend.hasBound = true, externalRef, "", false
	}
	if err := r.checkExternalRouteSpec(fleet, rend.external); err != nil {
		return nil, err
	}
	if rend.modelName == "" {
		rend.modelName = fleet.Name
	}
	// Omitted defaultMember means the first member. The plugin requires `default` to name one
	// of the backends and rejects the entire decision table otherwise, so there is always one
	// - but a single-hardware fleet should not have to say which.
	rend.defaultMember = fleet.Spec.DefaultMember
	if rend.defaultMember == "" {
		for _, m := range fleet.Spec.Members {
			if !m.Disabled {
				rend.defaultMember = m.Name
				break
			}
		}
		if rend.defaultMember == "" && len(fleet.Spec.Members) > 0 {
			rend.defaultMember = fleet.Spec.Members[0].Name
		}
	}
	if err := r.checkModelNameIsUnique(ctx, fleet, rend.modelName); err != nil {
		return nil, err
	}
	// Who may call which route, after APIConsumer.spec.models: a consumer with bindings is
	// on the direct route only if it bound this fleet's own name, and on the bound route if
	// it bound the fleet under any other name.
	var plan sink.BindingPlan
	if r.ConsumersServed {
		var err error
		if plan, err = bindingPlan(ctx, r.Client, gatewayNamespace(fleet), r.Plugins); err != nil {
			return nil, err
		}
	}
	rend.directAllow = plan.DirectAllow(fleetRef(fleet), fleet.Spec.Gateway.AuthConsumers)
	rend.boundAllow = append([]string{}, plan.Bound[fleetRef(fleet)]...)
	rend.boundConsumers = plan.BoundTo(fleetRef(fleet))

	policy := map[string]routingv1.PolicyMember{}
	if p := fleet.Spec.TrafficPolicy; p != nil {
		for _, pm := range p.Members {
			policy[pm.Name] = pm
		}
	}
	// No policy yet: every member shares tier 0 evenly. A fleet is a set of services someone
	// put behind one name because they all serve that model, so the honest reading of "no
	// decision has been made" is "use them all", not "use one and leave the rest idle until
	// decision-gen says otherwise" - the latter means a console that adds hardware sees
	// nothing happen. The split is over READY members (EffectiveWeights drops the rest), so a
	// member that is not up yet does not hold back a share.
	//
	// A policy that exists is obeyed exactly as written, including the members it leaves out:
	// once something has decided a split, omission is part of that decision. An explicit
	// all-zero policy therefore still means "everything to the default member", which is the
	// one way to drain a fleet without deleting it.
	undecided := len(policy) == 0
	declared := map[string]bool{}

	// The ConfigMap the first member writes into: every other member has to match it.
	var servedBy, servedByMember string
	for _, m := range fleet.Spec.Members {
		declared[m.Name] = true
		view := sink.FleetMemberView{Name: m.Name, Disabled: m.Disabled}
		if pm, ok := policy[m.Name]; ok {
			view.Tier, view.Weight = pm.Tier, pm.Weight
		} else if undecided {
			// Equal relative weights; EffectiveWeights renormalises the tier to exactly
			// 10000, so three members come out 3334/3333/3333 rather than drifting.
			view.Weight = 1
		}
		var mr routingv1.ModelRoute
		ns, name := splitRef(m.Backend.ModelRouteRef, fleet.Namespace)
		if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &mr); err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("member %s: get ModelRoute %s/%s: %w", m.Name, ns, name, err)
			}
			// Left not-ready with no path: the member simply does not enter the table.
			rend.members = append(rend.members, view)
			continue
		}
		route := mr.Spec.Nginx.Route
		if route == "" {
			route = mr.Name
		}
		// The member's path is only reachable through the openresty this fleet's Ingress
		// points at, which is the one in the fleet's namespace. A ModelRoute writes its route
		// config into whatever ConfigMap it names, and that is routinely in ANOTHER namespace
		// - on these clusters half a dozen namespaces' routes all land in
		// llm-route/openresty-conf - so a cross-namespace member is perfectly normal. What is
		// not normal is a member whose route is served by a DIFFERENT openresty: its path
		// would 404 on a route the fleet reports as healthy.
		//
		// This check replaces an earlier one that simply refused a cross-namespace
		// modelRouteRef, on the assumption that an openresty serves only its own namespace.
		// It does not, and that check both forbade a legitimate setup and missed the case
		// that actually breaks: a same-namespace ModelRoute writing to another openresty.
		// Compare the whole reference, not just its namespace: two openresty releases in one
		// namespace give openresty-conf and rel-b-openresty-conf, and a namespace match alone
		// would wave that through. What is checked is that every member writes into the SAME
		// ConfigMap, in the fleet's namespace.
		//
		// The residual assumption, stated rather than papered over: one openresty per
		// namespace. A fleet whose members all agree on a ConfigMap that is NOT the one the
		// Ingress's openresty reads is still accepted. Closing that needs the Service's
		// Deployment and the volume it mounts - another lookup, more RBAC, and a naming
		// convention to lean on - so it is deliberately out of scope here.
		confNS, confName := splitRef(mr.Spec.Nginx.OutputConfigMap, mr.Namespace)
		conf := confNS + "/" + confName
		// Only when this controller points the Ingress at an openresty. On a gateway-owned
		// route the backend is the route owner's choice and may be an openresty anywhere, so
		// the fleet's own namespace says nothing about where the paths are served. The
		// invariant that all members share ONE outputConfigMap still holds below: whatever
		// openresty serves this route has to be the one every member writes into.
		if confNS != fleet.Namespace && !rend.external {
			return nil, fmt.Errorf("member %q: ModelRoute %s/%s writes its route into %q, but "+
				"this fleet's Ingress sends traffic to the openresty in namespace %q - the "+
				"member's path would not be served there, and the route would 404 while the "+
				"fleet reports it healthy", m.Name, ns, name, conf, fleet.Namespace)
		}
		if servedBy == "" {
			servedBy, servedByMember = conf, m.Name
		} else if conf != servedBy {
			return nil, fmt.Errorf("member %q writes its route into %q but member %q writes "+
				"into %q: the members of one fleet have to be served by one openresty, since "+
				"the Ingress can only send traffic to one of them - whichever members the "+
				"Ingress does not reach would 404 while the fleet reports them healthy",
				m.Name, conf, servedByMember, servedBy)
		}
		view.Path = "/" + route
		// Readiness is taken from the ModelRoute's own status rather than rediscovered here:
		// that controller already watches the EndpointSlices, and a second discovery pass
		// would give two answers to one question whenever the two disagree.
		view.Ready = mr.Status.Ready && mr.Status.Backends > 0
		view.ReadyReplicas = int32(mr.Status.Backends)
		view.MaxConcurrency = routeMaxConcurrency(&mr)
		rend.members = append(rend.members, view)
	}

	if p := fleet.Spec.TrafficPolicy; p != nil {
		for _, pm := range p.Members {
			if !declared[pm.Name] {
				rend.orphans = append(rend.orphans, pm.Name)
			}
		}
		sort.Strings(rend.orphans)
		// ...and the other direction: a member the policy does NOT mention is out of
		// rotation, because a policy that exists is authoritative. That is the right rule -
		// otherwise whoever writes the policy cannot take a member out - but it is a sharp
		// edge for a writer that only lists the members it has measurements for: a fleet of
		// three, with data for two, silently drops the third. Reported rather than changed,
		// so it is visible in the object instead of only in the gateway's counters.
		if !undecided {
			for _, m := range fleet.Spec.Members {
				if _, ok := policy[m.Name]; !ok {
					rend.uncovered = append(rend.uncovered, m.Name)
				}
			}
			sort.Strings(rend.uncovered)
		}
	}
	// Status reports the share actually in force, which differs from the table's weights
	// when everything falls through to the default member (see sink.TrafficShares).
	rend.effective = sink.TrafficShares(rend.members, rend.defaultMember)

	switch ref := fleet.Spec.Gateway.UpstreamAuthSecretRef; {
	case !r.Plugins.ManagesPlugin(pluginAIProxy):
		// Nothing renders a credential on this install, so reading one would only be a way to
		// fail: the default Secret is openresty's own key file, and a cluster whose gateway
		// is somebody else's has no reason to have it.
	case ref == upstreamAuthNone:
		// openresty is not asking for a key on this cluster.
	default:
		ref := fleet.Spec.Gateway.UpstreamAuthSecretRef
		defaulted := ref == ""
		rend.upstreamKeyDefaulted = defaulted
		if defaulted {
			ref = defaultUpstreamSecret
		}
		key, err := r.readSecretKey(ctx, ref, fleet.Namespace)
		if err != nil {
			if defaulted {
				// Do not fall through to "no credential": openresty would answer 401 on the
				// first real request, long after this reconcile looked fine.
				return nil, fmt.Errorf("%w (default upstream credential; set "+
					"gateway.upstreamAuthSecretRef to another Secret, or to %q if this "+
					"openresty needs no key)", err, upstreamAuthNone)
			}
			return nil, err
		}
		if defaulted {
			// That Secret is openresty's own key file, and its format is
			// "key[:owner][,key[:owner]...]" - not a bare token. Sending the file's contents
			// as the bearer token means sending "sk-...:admin", which openresty rejects with
			// 401 on every request while this reconcile reports a healthy sync. Measured on a
			// test cluster: the gateway presented exactly the bytes in openresty's own key
			// file and openresty refused them.
			//
			// Only for the defaulted ref. An explicitly named Secret was made for this
			// purpose and holds the token verbatim, and guessing at the format of a
			// credential someone handed us is worse than using it as given.
			if key, err = firstOpenrestyAPIKey(key); err != nil {
				return nil, fmt.Errorf("%s: %w", ref, err)
			}
		}
		rend.upstreamKey = key
	}
	// key-auth's allow-list, and the cross-check that every name in it exists, are only ours
	// to make when this install writes that plugin. Where it does not, the platform gateway
	// authenticates callers and this controller has no view of its consumers at all - a check
	// against a list it cannot read would fail every fleet.
	if r.Plugins.ManagesPlugin(pluginKeyAuth) {
		if err := r.checkAuth(ctx, fleet, rend); err != nil {
			return nil, err
		}
	}
	return rend, nil
}

// firstOpenrestyAPIKey takes the first key out of openresty's api-keys file, whose format is
// "key[:owner][,key[:owner]...]" - the same parse openresty itself does, so a file it accepts
// is a file this understands. Any listed key is accepted upstream (that is what makes
// rotation possible), so the first one is as good as any.
func firstOpenrestyAPIKey(spec string) (string, error) {
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if i := strings.Index(item, ":"); i >= 0 {
			item = strings.TrimSpace(item[:i]) // "key:owner" - the owner is a label, not part of the key
		}
		if item != "" {
			return item, nil
		}
	}
	return "", fmt.Errorf("no api key in the openresty key file (expected \"key[:owner][,...]\")")
}

// checkAuth validates this fleet's auth settings against the gateway's own key-auth config,
// because the plugin itself will not: an allow-list naming a consumer that does not exist is
// accepted by the API server and by the plugin, and simply denies everyone with 403 while the
// CR reports a healthy sync. The gateway chart used to catch this at render time; now that the
// allow-list is written here, the check belongs here too.
func (r *ModelFleetReconciler) checkAuth(ctx context.Context, fleet *routingv1.ModelFleet, rend *fleetRender) error {
	// A public route names no consumers to check, and a fleet with no upstream credential has
	// nothing that could collide with one.
	if isPublicRoute(fleet) && rend.upstreamKey == "" {
		return nil
	}
	gwNS := gatewayNamespace(fleet)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(wasmPluginGVK)
	if err := r.Get(ctx, types.NamespacedName{Namespace: gwNS, Name: "key-auth"}, obj); err != nil {
		if isAbsent(err) && isPublicRoute(fleet) {
			return nil // nothing to check; the missing plugin is handled where rules are written
		}
		// Name the namespace: gateway.namespace defaults to higress-system and must match the
		// namespace the gateway chart installs into, and a bare NotFound makes that look like
		// a broken plugin rather than a namespace that does not line up.
		return fmt.Errorf("key-auth in namespace %q (spec.gateway.namespace): %w", gwNS, err)
	}
	consumers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "defaultConfig", "consumers")
	known := map[string]bool{}
	creds := map[string]string{}
	for _, c := range consumers {
		m, ok := c.(map[string]any)
		if !ok {
			continue
		}
		name, _, _ := unstructured.NestedString(m, "name")
		known[name] = true
		cs, _, _ := unstructured.NestedStringSlice(m, "credentials")
		for _, cred := range cs {
			creds[strings.TrimPrefix(cred, "Bearer ")] = name
		}
	}
	var unknown []string
	for _, want := range fleet.Spec.Gateway.AuthConsumers {
		if want == "*" {
			continue // the sentinel is not a consumer name
		}
		if !known[want] {
			unknown = append(unknown, want)
		}
	}
	if len(unknown) > 0 {
		return fmt.Errorf("gateway.authConsumers name consumers that key-auth in %q does not define: %s "+
			"(the route would be published and then deny every caller with 403)",
			gwNS, strings.Join(unknown, ", "))
	}
	// The upstream credential is what the gateway presents to openresty. If it is also a
	// consumer's credential at the gateway, then anyone who learns it can call the gateway as
	// that consumer — one leak, two doors.
	if rend.upstreamKey != "" {
		if who, ok := creds[rend.upstreamKey]; ok {
			return fmt.Errorf("gateway.upstreamAuthSecretRef holds the same credential as key-auth consumer %q; "+
				"the upstream key must not double as a caller credential", who)
		}
	}
	return nil
}

// applyIngress writes the per-model Ingress: match the header model-router filled in, send
// everything to openresty, and deliberately set no rewrite-path — the path is the router
// plugin's to choose per member, and an Ingress-level rewrite would pin every member to one.
func (r *ModelFleetReconciler) applyIngress(ctx context.Context, rend *fleetRender) error {
	if rend.external {
		return nil // the gateway owns the route; we only attach rules to it
	}
	if err := r.writeIngress(ctx, rend, ingressName(rend.fleet), modelHeader, rend.modelName, "direct"); err != nil {
		return err
	}
	if !rend.hasBound {
		return nil
	}
	// The bound route: what model-binding sends a bound consumer to. Same backend, same
	// rules; it matches the fleet header model-binding sets, never a client's model name.
	// Written after the direct one and after every rule (applyPluginRules runs first), for
	// the same reason as the direct route: what guards it exists before it does.
	return r.writeIngress(ctx, rend, boundIngressName(rend.fleet), fleetHeader, fleetRef(rend.fleet), "bound")
}

// writeIngress writes one of the fleet's Ingresses: match header == value, everything to
// openresty.
func (r *ModelFleetReconciler) writeIngress(ctx context.Context, rend *fleetRender, name, header, value, route string) error {
	fleet := rend.fleet
	svcName, svcPort, err := upstreamService(fleet)
	if err != nil {
		return err
	}
	pathType := networkingv1.PathTypePrefix

	ing := &networkingv1.Ingress{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: fleet.Namespace,
	}}
	// CreateOrUpdate rather than Server-Side Apply: it writes only when the object actually
	// changed, which matters because every write here is a config push to the gateway. The
	// object is ours alone (named after the fleet, owned by it), so there is no second writer
	// whose fields an apply would have to protect.
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, ing, func() error {
		if ing.Annotations == nil {
			ing.Annotations = map[string]string{}
		}
		ing.Annotations["higress.io/exact-match-header-"+header] = value
		// Long-lived streaming responses: the defaults cut a generation short.
		ing.Annotations["higress.io/proxy-read-timeout"] = "3600"
		ing.Annotations["higress.io/proxy-send-timeout"] = "3600"
		// No silent failover between members: a retry chosen by the proxy would bypass the
		// tier logic the router plugin exists to apply.
		ing.Annotations["higress.io/proxy-next-upstream"] = "off"
		// Deliberately NOT set: higress.io/rewrite-path. The per-member path is the router
		// plugin's to choose; an Ingress-level rewrite would pin every member to one path.

		if ing.Labels == nil {
			ing.Labels = map[string]string{}
		}
		ing.Labels["app.kubernetes.io/managed-by"] = "autoconfig"
		ing.Labels["routing.modelsphere.dev/fleet"] = fleet.Name
		ing.Labels["routing.modelsphere.dev/route"] = route

		ing.Spec.IngressClassName = strPtr(gatewayClass(fleet))
		ing.Spec.Rules = []networkingv1.IngressRule{{
			IngressRuleValue: networkingv1.IngressRuleValue{HTTP: &networkingv1.HTTPIngressRuleValue{
				Paths: []networkingv1.HTTPIngressPath{{
					Path:     "/",
					PathType: &pathType,
					Backend: networkingv1.IngressBackend{Service: &networkingv1.IngressServiceBackend{
						Name: svcName,
						Port: networkingv1.ServiceBackendPort{Number: svcPort},
					}},
				}},
			}},
		}}
		// Owner reference, so deleting the fleet takes the Ingress with it; the plugin match
		// rules are in another namespace and need the finalizer instead.
		return controllerutil.SetControllerReference(fleet, ing, r.Scheme)
	})
	return err
}

// fleetPlugins is the set of gateway plugins that need a rule per fleet route. Each entry is
// one object we edit; leaving one out does not fail loudly, it fails as 401s or as a model
// with no metrics, which is why the table lists what each one is for.
func fleetPlugins() []fleetPlugin {
	return []fleetPlugin{{
		// Without a rule here there is no backend table at all, so nothing can be split.
		name: "ai-backend-router",
		config: func(f *fleetRender) (any, error) {
			rev := int64(0)
			if p := f.fleet.Spec.TrafficPolicy; p != nil {
				rev = p.Revision
			}
			return sink.RenderDecisionTable(f.modelName, f.defaultMember, f.members, rev)
		},
	}, {
		// Without a rule here the route is not in any consumer's allow-list: 403. Missing
		// plugin + a requested allow-list = an unauthenticated route, so that fails the sync.
		name: "key-auth",
		// A fleet that asked to be public has no rule here, so the plugin's absence is not a
		// problem. Every other fleet has one - including a fleet with an empty allow-list,
		// which is how "nobody" is said - so a missing plugin then fails the sync.
		tolerateMissing: func(f *fleetRender) bool { return isPublicRoute(f.fleet) },
		directOnly:      true,
		config: func(f *fleetRender) (any, error) {
			if isPublicRoute(f.fleet) {
				// No rule at all. With global_auth=false that is what "open" looks like on
				// this gateway, and it is what ["*"] asks for.
				return nil, nil
			}
			// authConsumers, minus consumers whose APIConsumer has bindings (unless they
			// bound this fleet's own name), see bindingPlan.
			return sink.RenderKeyAuth(f.directAllow), nil
		},
	}, {
		// The bound route's allow list: the consumers bound to this fleet under another
		// name. With the gateway's header strip in place only model-binding can send a
		// request here; this rule is the second gate if that strip is ever missing, so it is
		// written even when nobody is bound (allow: [], nobody).
		name:  "key-auth",
		bound: true,
		config: func(f *fleetRender) (any, error) {
			if !f.hasBound {
				return nil, nil // public fleet: no bound route, and a rule left over is withdrawn
			}
			return sink.RenderKeyAuth(f.boundAllow), nil
		},
	}, {
		// Without a rule here the gateway presents no credential to openresty: 401.
		// Tolerated only when the credential was DEFAULTED rather than asked for: a cluster
		// that never deployed ai-proxy and never named a Secret is one where openresty takes
		// no key, and defaulting must not turn that into a fleet that refuses to publish.
		// An explicit upstreamAuthSecretRef is an instruction, and is enforced.
		name:            "ai-proxy",
		tolerateMissing: func(f *fleetRender) bool { return f.upstreamKeyDefaulted },
		config: func(f *fleetRender) (any, error) {
			if f.upstreamKey == "" {
				return nil, nil
			}
			return sink.RenderAIProxy(f.upstreamKey, f.modelName)
		},
	}, {
		// Without a rule here the model simply has no token accounting: its absence costs
		// metrics and nothing else, so it is always tolerated.
		name:            "ai-statistics",
		yields:          true,
		tolerateMissing: func(*fleetRender) bool { return true },
		// Nothing here depends on state the fleet's author cannot see, so a fleet that wants
		// different accounting attributes may simply say so.
		overridable: true,
		config:      func(f *fleetRender) (any, error) { return sink.RenderAIStatistics(), nil },
	}, {
		// The repetition guard. Default ON: a rule is written for every fleet that has not
		// said otherwise, which is why this is a plugin of its own rather than something each
		// fleet passes through extraPlugins - a protection somebody has to remember to switch
		// on is missing from the next fleet built by copying an older one.
		name:   "ai-stream-guard",
		yields: true,
		// Its absence costs the guard and nothing else: no 401, no route down, no missing
		// metrics. A cluster whose gateway chart predates this plugin must not stop
		// publishing fleets over it.
		tolerateMissing: func(*fleetRender) bool { return true },
		// The middle case, which is the dangerous one and which tolerateMissing does not
		// cover: the object exists and its defaultConfig has no `detectors`. Our rule is
		// empty by design and inherits that config, and the plugin refuses a config with no
		// detectors - so the rule would be written, the plugin would fail to load, and the
		// config push for EVERY plugin on that gateway would stall. Upgrading this
		// controller without the matching gateway chart would take the whole gateway's
		// config plane down, for every fleet route.
		//
		// So the rule is not written, the fleet publishes without the guard, and the reason
		// is on the fleet rather than in a gateway that has stopped accepting config.
		unusable: func(obj *unstructured.Unstructured) string {
			dets, found, err := unstructured.NestedSlice(obj.Object, "spec", "defaultConfig", "detectors")
			if err != nil || !found || len(dets) == 0 {
				return "its defaultConfig has no `detectors`, and this controller writes an " +
					"empty rule that inherits it - the plugin refuses a config with none, and " +
					"a plugin that fails to load stalls the config push for every plugin on " +
					"this gateway. Configure detectors in the gateway chart to enable the guard"
			}
			return ""
		},
		// Overridable, so a fleet that wants different thresholds can say so through
		// extraPlugins - the same escape hatch ai-statistics has.
		overridable: true,
		// The rule carries a copy of the chart's defaultConfig: an empty rule would reach
		// the gateway with no global config to inherit (see copyDefaultConfig) and the
		// plugin would refuse it.
		copyDefaultConfig: true,
		config: func(f *fleetRender) (any, error) {
			if g := f.fleet.Spec.Gateway.StreamGuard; g != nil && g.Disabled {
				return nil, nil // no rule: the guard does not run on this route
			}
			// A marker: the actual config is the plugin's own defaultConfig, substituted
			// where the object is read (copyDefaultConfig). Returning non-nil here is what
			// says "this route wants the guard".
			return sink.RenderStreamGuard(), nil
		},
	}}
}

// renderedPlugins: the plugins this controller renders itself. The passthrough path must
// never write to one of these, and this check is the ONLY thing stopping it: a CEL rule on
// gateway.extraPlugins cannot exist, because the API server leaves a map whose values carry
// x-kubernetes-preserve-unknown-fields out of the CEL type system and would reject the whole
// CRD. Verbatim passthrough and API-server-side validation of the keys cannot both be had.
func (r *ModelFleetReconciler) renderedPlugins() map[string]bool {
	out := map[string]bool{}
	for _, p := range fleetPlugins() {
		// Computed from the FULL table, never from the managed subset: a plugin this install
		// stopped managing belongs to whoever does own the gateway, and letting it fall
		// through to the passthrough path would hand it back to the fleet author.
		//
		// `overridable` only counts inside the managed set, for the same reason. It means "a
		// fleet may want different thresholds than our default", which is a sentence about
		// OUR default - and where we write no default, the plugin is the platform's. The one
		// that matters today is ai-statistics: on a shared gateway that rule is the
		// platform's metering for this route.
		if !p.overridable || !r.Plugins.ManagesPlugin(p.name) {
			out[p.name] = true
		}
	}
	return out
}

func (r *ModelFleetReconciler) applyPluginRules(ctx context.Context, rend *fleetRender) error {
	var errs []string
	// Rules deliberately not written because the plugin's own config could not support them.
	// Reported, not fatal - see the handling in the loop below.
	var skipped []string
	if !rend.external { // an external route's old locations are released from status instead
		if err := r.withdrawFromOldGatewayNamespace(ctx, rend); err != nil {
			// Not fatal: the new namespace still gets its rules, and the stale ones are retried
			// every resync. Reported, because a rule nobody can see is the thing to avoid.
			errs = append(errs, err.Error())
		}
	}
	if !rend.external {
		if err := r.withdrawUnmanaged(ctx, rend); err != nil {
			errs = append(errs, err.Error())
		}
	}
	extra := rend.fleet.Spec.Gateway.ExtraPlugins
	rendered := r.renderedPlugins()
	if !r.Plugins.ManagesPlugin(pluginStreamGuard) {
		rend.noteGuard(false, "NotManagedHere", "this install does not manage "+pluginStreamGuard+
			", so whether a repetition guard runs on this route is the gateway owner's to say")
	} else if _, overridden := extra[pluginStreamGuard]; overridden {
		// Until the write below succeeds.
		rend.noteGuard(false, "OverrideNotWritten", "this fleet passes its own guard config in "+
			"gateway.extraPlugins and it could not be written; see GatewaySynced")
	}
	for _, p := range r.Plugins.builtins() {
		// An OVERRIDABLE plugin that the fleet passes through is the fleet's, not ours.
		// Rendering it here too would write the object twice per reconcile - our default,
		// then theirs - which is two config pushes to the gateway every resync plus a
		// window where our default is live instead of what they asked for.
		//
		// Only overridable ones: the three we compute must still be written even when a
		// stale CRD let them into extraPlugins, or passing one through would stop the real
		// table, allow-list or credential from being programmed at all.
		if _, overridden := extra[p.name]; overridden && !rendered[p.name] {
			continue
		}
		if rend.ownersRule[p.name] {
			msg := p.name + ": the route's owner has a rule of their own on it, which is left in place"
			skipped = append(skipped, msg)
			if p.name == pluginStreamGuard {
				rend.noteGuard(false, "OwnersRule", msg+"; whether it guards this route is up to them")
			}
			continue
		}
		cfg, err := p.config(rend)
		if p.name == pluginStreamGuard && err == nil && cfg == nil {
			rend.noteGuard(false, "DisabledBySpec", "gateway.streamGuard.disabled is set: no "+
				"repetition guard runs on this route")
		}
		if err != nil {
			// A render error must not be written: the plugin validates its config at the
			// gateway, not at the API server, and one plugin that fails to load stalls the
			// config push for every plugin on that gateway.
			errs = append(errs, fmt.Sprintf("%s: render: %v", p.name, err))
			continue
		}
		var raw map[string]any
		if cfg != nil {
			if raw, err = sink.ToMap(cfg); err != nil {
				errs = append(errs, fmt.Sprintf("%s: encode: %v", p.name, err))
				continue
			}
		}
		if raw == nil && rend.external && !holdsRule(rend, p.name) {
			continue // nothing of ours to withdraw, and a rule that is there is the owner's
		}
		if err := r.upsertMatchRule(ctx, rend, p, raw); err != nil {
			if isAbsent(err) && (raw == nil ||
				(p.tolerateMissing != nil && p.tolerateMissing(rend))) {
				if p.name == pluginStreamGuard && raw != nil {
					// Tolerated, and until now silent: a gateway whose chart predates the
					// plugin publishes fleets with no guard and nothing saying so, which from
					// outside is indistinguishable from a guarded one.
					rend.noteGuard(false, "PluginAbsent", "the "+pluginStreamGuard+" WasmPlugin "+
						"is not installed on this gateway, so no repetition guard runs on this "+
						"route; install it with the gateway chart to enable the guard")
				}
				continue
			}
			// A rule the plugin's own config cannot support was deliberately not written.
			// It is reported on the fleet - loudly enough to act on - but it does not fail
			// the sync, for the same reason tolerateMissing exists: the alternative is a
			// gateway that has stopped accepting config for every route on it.
			var unusable *pluginUnusableError
			if errors.As(err, &unusable) {
				skipped = append(skipped, unusable.Error())
				if p.name == pluginStreamGuard {
					rend.noteGuard(false, "NoDetectors", unusable.Error())
				}
				continue
			}
			errs = append(errs, fmt.Sprintf("%s: %v", p.name, err))
			if p.name == pluginStreamGuard {
				rend.noteGuard(false, "WriteFailed", err.Error())
			}
			continue
		}
		if p.name == pluginStreamGuard && raw != nil {
			rend.noteGuard(true, "Active", "the repetition guard's rule is on this route, "+
				"carrying the gateway chart's detectors")
		}
	}
	// Passthrough plugins: whatever the fleet declared, written verbatim. Sorted so the work
	// is deterministic and an unchanged spec produces no writes.
	names := make([]string, 0, len(extra))
	for name := range extra {
		names = append(names, name)
	}
	builtin := map[string]bool{}
	for _, p := range fleetPlugins() {
		builtin[p.name] = true
	}
	sort.Strings(names)
	written := make([]string, 0, len(names))
	for _, name := range names {
		if rendered[name] {
			errs = append(errs, fmt.Sprintf("%s: rendered by this controller, cannot be passed through", name))
			continue
		}
		// What this install lets a fleet reach. On a gateway this controller owns the answer
		// is "anything we do not render ourselves", which is the point of the field. Where the
		// gateway is somebody else's, the names within reach include their model-router,
		// model-binding and whatever auth or rate limiting they run - so the allowance is the
		// install's to state, and a fleet naming a plugin outside it is refused with the
		// allowance quoted rather than having its entry silently dropped.
		//
		// A built-in that got past the check above is one of ours that a fleet may override,
		// which is not what the allowance is about.
		if !builtin[name] && !r.Plugins.allowsExtra(name) {
			errs = append(errs, fmt.Sprintf("%s: this install does not allow it in "+
				"gateway.extraPlugins (allowed: %s); the gateway's other plugins belong to "+
				"whoever installed it", name, r.Plugins.extraAllowance()))
			continue
		}
		raw, err := passthroughConfig(rend.fleet, name)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		// Not optional: the fleet asked for this config, so a plugin that is not there means
		// the route goes live without something it was told to have.
		if err := r.upsertMatchRule(ctx, rend, fleetPlugin{name: name}, raw); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		written = append(written, name)
		if name == pluginStreamGuard {
			rend.noteGuard(true, "ActiveFromExtraPlugins", "the guard's rule on this route is the "+
				"one this fleet passed through in gateway.extraPlugins")
		}
	}
	// status.appliedExtraPlugins is what the NEXT round withdraws from, so it has to be the
	// set of rules we believe are on the gateway right now - not the set we wrote this round.
	// Those differ whenever a write fails: this status is written on the failure paths too,
	// so recording only this round's successes would forget a rule that is still live, and a
	// later key removal would then never take it off the route.
	//
	// Start from what was believed live, add what was written, and remove only what was
	// actually withdrawn below. A key we refused or failed to write is simply left as it was.
	believed := map[string]bool{}
	for _, n := range rend.fleet.Status.AppliedExtraPlugins {
		believed[n] = true
	}
	for _, n := range written {
		believed[n] = true
	}

	// Keys that were in the spec last time and are not now: we wrote those rules, so we take
	// them back. Nothing else will - the reconciler only ever sees the current spec, so a
	// removed rate-limit entry would keep being enforced on a live route with nothing in the
	// CR to say so.
	// Keyed on what the spec asks for, not on what was written: a key whose write failed this
	// round is still wanted, and withdrawing it over a transient error would take a live rule
	// off the route on the way to retrying it.
	desired := map[string]bool{}
	for _, n := range names {
		desired[n] = true
	}
	for _, old := range rend.fleet.Status.AppliedExtraPlugins {
		if desired[old] {
			continue // still asked for; written above, or left as it was if that failed
		}
		// Never withdraw a plugin this controller writes itself. An overridable one
		// (ai-statistics) that the fleet stops overriding has just been written again by the
		// loop above, with our default - withdrawing it here would take it off the route
		// moments after programming it, so the route would lose token accounting until some
		// later reconcile happened to put it back. The rule stays, but it is the built-in
		// renderer's again, so stop claiming it as a passthrough.
		if rendered[old] || builtin[old] {
			delete(believed, old)
			continue
		}
		if rend.external && !holdsRule(rend, old) {
			// Written on the route this fleet publishes itself, before it moved. Still claimed
			// until that route's rules are gone, or a round that fails here would forget it.
			continue
		}
		if err := r.upsertMatchRule(ctx, rend, fleetPlugin{name: old}, nil); err != nil && !isAbsent(err) {
			// Still live: keep claiming it, or the next round would not try again.
			errs = append(errs, fmt.Sprintf("%s: withdraw: %v", old, err))
			continue
		}
		delete(believed, old)
	}
	rend.appliedExtras = make([]string, 0, len(believed))
	for n := range believed {
		rend.appliedExtras = append(rend.appliedExtras, n)
	}
	sort.Strings(rend.appliedExtras) // listType=set on the status field, and a stable order means no needless writes

	rend.skippedPlugins = skipped
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// upsertMatchRule replaces this fleet's rule inside one WasmPlugin, leaving every other rule
// untouched. cfg == nil withdraws our rule.
//
// Read-modify-write rather than Server-Side Apply, because `matchRules` is a plain array in the
// WasmPlugin CRD with no listType marker, which makes it atomic under SSA: an apply would
// replace the whole list and drop every rule written by the gateway chart. Our rule is
// identified by the Ingress it binds to, so re-running is idempotent and two fleets never
// collide.
// isAbsent: the object is not there to write to, either because it does not exist or because
// its KIND does not - a cluster with no Higress has no extensions.higress.io CRD at all, and
// then the Get fails with *meta.NoKindMatchError, which apierrors.IsNotFound does not
// recognise. Without this, a fleet created before the gateway is installed fails its sync
// forever on a plugin whose absence is explicitly tolerated.
func isAbsent(err error) bool {
	return apierrors.IsNotFound(err) || meta.IsNoMatchError(err)
}

func (r *ModelFleetReconciler) upsertMatchRule(ctx context.Context, rend *fleetRender, p fleetPlugin, cfg map[string]any) error {
	ns := rend.gatewayNS
	if ns == "" {
		ns = gatewayNamespace(rend.fleet)
	}
	// Outside the closure: cfg is mutated inside it (an unusable config becomes a
	// withdrawal), so on a conflict retry the second attempt would re-enter with cfg already
	// nil, never consult p.unusable again, and return nil - the rule withdrawn and the fleet
	// reporting a clean "gateway objects written", which is the silence this reason exists to
	// break.
	unusableWhy := ""
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(wasmPluginGVK)
		// Live, not cached: a withdrawal that reads a copy from before our own last write
		// finds nothing to take out, and the record of that rule is then dropped for good.
		if err := r.reader().Get(ctx, types.NamespacedName{Namespace: ns, Name: p.name}, obj); err != nil {
			return err
		}
		// Would our rule be unwritable given this plugin's own global config? Asked after the
		// Get, because the answer is on the object. A rule that cannot load is worse than no
		// rule: it stalls the config push for every plugin on this gateway.
		// An unusable plugin config does not just stop us writing - it WITHDRAWS the rule we
		// wrote before. Skipping the write alone left the previous rule in place: the chart
		// had no detectors any more, the fleet reported "not written", and the gateway went
		// on cutting streams at a threshold that existed nowhere but in that stale rule.
		// Caught by the cluster probe, which is also where the asymmetry is obvious - the
		// condition says one thing and the gateway does another.
		if cfg != nil && p.unusable != nil {
			if unusableWhy = p.unusable(obj); unusableWhy != "" {
				cfg = nil // fall through to the withdrawal path below
			}
		}
		// Substitute the plugin's own defaultConfig for the marker config. The gateway never
		// receives defaultConfig while defaultConfigDisable is true, so the rule has to carry
		// it; the thresholds still exist in exactly one place, the chart.
		if cfg != nil && p.copyDefaultConfig {
			def, found, err := unstructured.NestedMap(obj.Object, "spec", "defaultConfig")
			if err != nil {
				return fmt.Errorf("read %s defaultConfig: %w", p.name, err)
			}
			if !found || len(def) == 0 {
				// Withdraw, like the p.unusable path above, rather than returning here: a
				// bare return leaves the rule already on the gateway in place while the
				// fleet reports "not written" - the same asymmetry that path was changed to
				// avoid. Unreachable for ai-stream-guard today, because its unusable hook
				// rejects a missing defaultConfig first, but a trap for the next plugin
				// given copyDefaultConfig without one.
				unusableWhy = "its defaultConfig is empty, and this controller copies it " +
					"into the rule because the gateway never receives defaultConfig while " +
					"defaultConfigDisable is true"
				cfg = nil
			} else {
				cfg = def
			}
		}
		if rend.external && !holdsRule(rend, p.name) {
			// Not recorded as ours, so a rule that is there is the owner's.
			if cfg == nil {
				return unusableErr(p.name, unusableWhy)
			}
			return fmt.Errorf("the plugin only just became usable on this gateway; its rule is " +
				"written next round, once it is recorded in status")
		}
		rules, _, err := unstructured.NestedSlice(obj.Object, "spec", "matchRules")
		if err != nil {
			return fmt.Errorf("read matchRules: %w", err)
		}
		identity, ingresses := ruleTarget(rend, p)
		if rend.external {
			// This fleet writes one. A second was added by the route's owner since, and nothing
			// in a rule says which is which, so neither is touched.
			n := 0
			for _, item := range rules {
				if ruleBindsTo(item, identity) && !coversOthers(item, rend) {
					n++
				}
			}
			if n > 1 {
				return fmt.Errorf("the gateway has %d rules for %q and this fleet wrote one of them; "+
					"the route's owner has to remove the other", n, identity)
			}
		}
		var mine map[string]any
		if cfg != nil {
			mine = map[string]any{
				"ingress":       ingresses,
				"configDisable": false,
				"config":        cfg,
			}
		}
		// Our rule keeps the POSITION it already had, rather than being dropped and appended.
		// sameRules compares the list in order, so appending moves our rule to the end, which
		// every other fleet writing this same plugin then sees as a change and answers by
		// moving its own rule to the end - and so on, every resync, for as long as two fleets
		// share a gateway. Measured on a test cluster with two fleets: the two rules swapped
		// places roughly every 35s, and each swap is an ECDS push of this plugin to the whole
		// data plane. Position is not semantic here (rules bind to disjoint Ingresses), but it
		// has to be STABLE, and foreign rules must keep theirs too.
		kept := make([]any, 0, len(rules)+1)
		placed := false
		for _, item := range rules {
			if !ruleBindsTo(item, identity) {
				kept = append(kept, item)
				continue
			}
			if (rend.external || mine == nil) && coversOthers(item, rend) {
				// Written by the gateway's owner. Replacing or withdrawing it would take the
				// plugin off the other routes too.
				if mine != nil {
					return fmt.Errorf("the gateway already has a rule covering %q together with "+
						"other routes; its owner has to take this route out of it first", identity)
				}
				kept = append(kept, item)
				continue
			}
			if mine != nil && !placed {
				kept = append(kept, mine)
				placed = true
			}
			// Any further rule of ours is a duplicate and is dropped.
		}
		if mine != nil && !placed {
			kept = append(kept, mine)
		}
		if sameRules(rules, kept) {
			// Nothing changed: do not write. Every write here is a config push to the
			// gateway, and a controller that rewrites an identical object on each resync
			// turns a 30s resync into a 30s config churn across the data plane.
			return unusableErr(p.name, unusableWhy)
		}
		if err := unstructured.SetNestedSlice(obj.Object, kept, "spec", "matchRules"); err != nil {
			return err
		}
		if err := r.Update(ctx, obj); err != nil {
			return err
		}
		// Written (or withdrawn). If the withdrawal was because the plugin's own config
		// cannot support a rule, say so now - the rule is gone, which is what the message
		// claims, and the caller reports it on the fleet without failing the sync.
		return unusableErr(p.name, unusableWhy)
	})
}

// ruleTarget: which of our rules in a plugin an entry is (identity: the Ingress the rule is
// found by) and which Ingresses it covers. Every plugin's rule covers the fleet's direct
// route and, when it has one, its bound route - except key-auth, which has one rule per
// route because the two allow lists differ.
func ruleTarget(rend *fleetRender, p fleetPlugin) (string, []any) {
	switch {
	case p.bound:
		return rend.boundIngressRef, []any{rend.boundIngressRef}
	case p.directOnly || !rend.hasBound:
		return rend.ingressRef, []any{rend.ingressRef}
	default:
		return rend.ingressRef, []any{rend.ingressRef, rend.boundIngressRef}
	}
}

// unusableErr: nil unless there is a reason, so the write paths can return it unconditionally.
func unusableErr(plugin, why string) error {
	if why == "" {
		return nil
	}
	return &pluginUnusableError{plugin: plugin, why: why}
}

// deleteIngress removes this fleet's Ingress and reports whether it is actually gone, so the
// caller can wait instead of assuming. Returning "gone" from the Delete call alone would be a
// guess: the object can linger behind its own finalizers or a slow apiserver.
func (r *ModelFleetReconciler) deleteIngress(ctx context.Context, fleet *routingv1.ModelFleet) (bool, error) {
	// Both routes, by the names this controller gives them. A fleet on a gateway-owned route
	// normally has neither - two Gets that find nothing - but it DOES have them for one
	// reconcile after being moved onto that route, and leaving them behind would be a live
	// Ingress still carrying the table it was last written. The platform's own route is never
	// named here, so it is never at risk.
	//
	// What teardown cannot do on a gateway-owned route is stop traffic: all that is left is
	// withdrawing the rules. See the warning on spec.gateway.externalRoute.
	// The bound one first: it is the one only a binding reaches.
	// One that cannot be taken down does not keep the other one up.
	boundGone, boundErr := r.deleteIngressNamed(ctx, fleet, boundIngressName(fleet))
	directGone, directErr := r.deleteIngressNamed(ctx, fleet, ingressName(fleet))
	return boundGone && directGone, errors.Join(boundErr, directErr)
}

// deleteIngressNamed removes one Ingress and reports whether it is actually gone.
//
// Only one this controller made. An Ingress of that name that somebody else took over is an
// error rather than "gone": reporting it gone would go on to withdraw the key-auth rule that
// may be all that keeps it closed. With no rule of ours on it there is nothing to protect, and
// it is simply not this fleet's.
func (r *ModelFleetReconciler) deleteIngressNamed(ctx context.Context, fleet *routingv1.ModelFleet, name string) (bool, error) {
	nn := types.NamespacedName{Namespace: fleet.Namespace, Name: name}
	var ing networkingv1.Ingress
	// Live: a cache that has not seen last round's create yet would call it gone, and its key-auth
	// rule would be withdrawn from under it.
	if err := r.reader().Get(ctx, nn, &ing); err != nil {
		if isAbsent(err) {
			return true, nil
		}
		return false, err
	}
	if !madeByUs(&ing, fleet) {
		if guarded, err := r.hasRulesOn(ctx, fleet, nn.String()); err != nil || !guarded {
			return err == nil, err
		}
		return false, fmt.Errorf("Ingress %s has the name of this fleet's own route but was not "+
			"created by this controller, so neither it nor the plugin rules bound to it were "+
			"touched; rename or remove it", nn)
	}
	if ing.DeletionTimestamp.IsZero() {
		if err := r.Delete(ctx, &ing); err != nil && !isAbsent(err) {
			return false, err
		}
	}
	return false, nil // still there (or terminating): come back and check
}

// cleanupPluginRules withdraws every rule this fleet put into the gateway plugins: the ones on
// its own Ingresses, found by name, and the ones on routes the gateway owns, found in status.
func (r *ModelFleetReconciler) cleanupPluginRules(ctx context.Context, fleet *routingv1.ModelFleet) error {
	var errs []string
	if err := r.withdrawOwnRoute(ctx, fleet); err != nil {
		errs = append(errs, err.Error())
	}
	if err := r.releaseExternalRoutes(ctx, fleet, nil); err != nil {
		errs = append(errs, err.Error())
	}
	if len(errs) > 0 {
		return fmt.Errorf("cleanup plugin rules: %s", strings.Join(errs, "; "))
	}
	return nil
}

func ruleBindsTo(item any, ingressRef string) bool {
	m, ok := item.(map[string]any)
	if !ok {
		return false
	}
	list, _, _ := unstructured.NestedStringSlice(m, "ingress")
	for _, v := range list {
		if v == ingressRef {
			return true
		}
	}
	return false
}

// sameRules compares two rule lists. A nil list and an empty one are the same list: the
// WasmPlugin may have no matchRules field at all, and json.Marshal renders those as "null"
// and "[]", which would make an unchanged plugin look changed and earn a pointless config
// push to the gateway on every resync.
func sameRules(a, b []any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && string(ab) == string(bb)
}

// setFleetStatus writes the observed state. Status is a subresource, so this never touches the
// spec and cannot race the console's or decision-gen's writes.
func (r *ModelFleetReconciler) setFleetStatus(ctx context.Context, nn types.NamespacedName, rend *fleetRender,
	syncType string, syncStatus metav1.ConditionStatus, reason, msg string) {
	log := logf.FromContext(ctx)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var fleet routingv1.ModelFleet
		if err := r.reader().Get(ctx, nn, &fleet); err != nil {
			return err
		}
		st := &fleet.Status
		prev := st.DeepCopy()
		// What this round acted on, which is not what is there now if the spec was edited while
		// it ran: recording the newer one would claim a gateway namespace nothing was written to.
		gen, gwNS := fleet.Generation, gatewayNamespace(&fleet)
		if rend != nil {
			gen, gwNS = rend.fleet.Generation, gatewayNamespace(rend.fleet)
		}
		if syncStatus == metav1.ConditionTrue {
			// Only on success. observedGeneration == generation is THE convergence signal
			// console and decision-gen poll; advancing it on a failed reconcile tells them
			// the new split is live while nothing was written and the table is frozen.
			st.ObservedGeneration = gen
		}
		// In every round, before any condition is set: conditions without this record are how a
		// fleet from an older version is recognised.
		st.AppliedBuiltinPlugins = r.appliedBuiltins(st, rend, syncStatus == metav1.ConditionTrue)
		if rend != nil {
			st.ModelName = rend.modelName
			st.DefaultMember = rend.defaultMember
			if u := fleet.Spec.Gateway.ExternalURL; u != "" {
				st.Endpoint = strings.TrimSuffix(u, "/") + "/v1"
			} else {
				// Cleared or removed: blank it. status.endpoint is "the one address the
				// console shows", so leaving the old one there keeps a wrong address on
				// screen indefinitely.
				st.Endpoint = ""
			}
			st.Members = memberStatuses(&fleet, rend)
			st.MemberCount = int32(len(st.Members))
			st.AppliedExtraPlugins = rend.appliedExtras
			st.BoundConsumers = rend.boundConsumers
			if syncStatus == metav1.ConditionTrue {
				// Only on success: claiming a namespace whose rules were not written would
				// make the next round withdraw from the namespace it is trying to write to.
				st.AppliedGatewayNamespace = gwNS
				if rend.external {
					st.AppliedGatewayNamespace = "" // for its own route, and it has none any more
				}
			}
			st.TotalCapacity = totalCapacity(st.Members)

			policyOK, policyReason, policyMsg := metav1.ConditionTrue, "Applied", "traffic policy applied"
			if len(rend.uncovered) > 0 {
				// Not a failure: the policy is applied exactly as written. But a member with
				// no entry gets no traffic, and a writer that listed only what it measured
				// did not necessarily mean to retire the rest.
				policyOK, policyReason = metav1.ConditionFalse, "MembersNotInPolicy"
				policyMsg = "trafficPolicy does not mention these members, so they receive no " +
					"traffic: " + strings.Join(rend.uncovered, ", ")
			}
			if len(rend.orphans) > 0 {
				// Degraded, not failed: the rest of the policy is still applied.
				policyOK, policyReason = metav1.ConditionFalse, "OrphanMembers"
				policyMsg = "trafficPolicy references members that no longer exist, ignored: " +
					strings.Join(rend.orphans, ", ")
			}
			setCond(st, condPolicyApplied, policyOK, policyReason, policyMsg, gen)
			if gs, reason, msg, decided := streamGuardCondition(rend); decided {
				setCond(st, condStreamGuard, gs, reason, msg, gen)
			}
		}
		if _, _, _, decided := streamGuardCondition(rend); !decided &&
			meta.IsStatusConditionTrue(st.Conditions, condStreamGuard) && r.servedNowhere(ctx, &fleet) {
			// Decided by no render: whatever stopped this round, the rule is gone.
			setCond(st, condStreamGuard, metav1.ConditionFalse, "RouteNotHeld", "this fleet has no "+
				"rules on any route, the repetition guard's included; see GatewaySynced", gen)
		}
		setCond(st, syncType, syncStatus, reason, msg, gen)

		ready, readyReason, readyMsg := fleetReadiness(st, syncStatus)
		setCond(st, condReady, ready, readyReason, readyMsg, gen)

		// A settled fleet is not rewritten. The status write is an update event on the
		// fleet, which this controller watches with no predicate, so stamping lastSyncTime
		// unconditionally made every round enqueue the next one - measured on the test
		// cluster as a status write about every 10s against a 30s resync.
		if statusSettled(prev, st, fleetResyncEvery, prev.LastSyncTime) {
			return nil
		}
		now := metav1.Now()
		st.LastSyncTime = &now
		return r.Status().Update(ctx, &fleet)
	})
	if err != nil && !apierrors.IsNotFound(err) {
		log.Error(err, "update ModelFleet status")
	}
}

func memberStatuses(fleet *routingv1.ModelFleet, rend *fleetRender) []routingv1.MemberStatus {
	byName := map[string]sink.FleetMemberView{}
	for _, m := range rend.members {
		byName[m.Name] = m
	}
	out := make([]routingv1.MemberStatus, 0, len(fleet.Spec.Members))
	for _, spec := range fleet.Spec.Members {
		v := byName[spec.Name]
		phase := routingv1.MemberNotFound
		switch {
		case spec.Disabled:
			// Checked first: a disabled member that is also down is still, as far as anyone
			// reading this is concerned, a member someone took out.
			phase = routingv1.MemberDisabled
		case v.Ready:
			phase = routingv1.MemberReady
		case v.Path != "":
			// The ModelRoute exists; it just has nothing ready behind it.
			phase = routingv1.MemberDegraded
		}
		hw := spec.Hardware
		out = append(out, routingv1.MemberStatus{
			Name:            spec.Name,
			Phase:           phase,
			Hardware:        &hw,
			Path:            v.Path,
			ReadyReplicas:   v.ReadyReplicas,
			EffectiveWeight: rend.effective[spec.Name],
			Tier:            v.Tier,
			MaxConcurrency:  v.MaxConcurrency,
		})
	}
	return out
}

// totalCapacity sums only the members that are actually ready: capacity is what can serve a
// request right now, and counting a drained member would overstate the fleet exactly when
// someone is looking at it to decide whether to shift traffic.
func totalCapacity(members []routingv1.MemberStatus) *routingv1.TotalCapacity {
	var tc routingv1.TotalCapacity
	for _, m := range members {
		if m.Phase != routingv1.MemberReady {
			continue
		}
		// Each member's own figure, already derived from its ModelRoute. Summing the members'
		// status rather than the spec is what makes this the capacity that can actually serve:
		// it follows a member scaling, and it is 0 only when the route really declares no
		// ceiling - not because somebody left a field out of the CR.
		tc.MaxConcurrency += m.MaxConcurrency
		tc.ReadyReplicas += m.ReadyReplicas
	}
	return &tc
}

// fleetReadiness: the fleet serves if the gateway is programmed and at least one member can
// take a request. One ready member out of three is still a serving fleet, so Ready stays true
// and the per-member Degraded phases carry the detail.
func fleetReadiness(st *routingv1.ModelFleetStatus, syncStatus metav1.ConditionStatus) (metav1.ConditionStatus, string, string) {
	if syncStatus != metav1.ConditionTrue {
		return metav1.ConditionFalse, "GatewayNotSynced", "gateway objects not written"
	}
	ready, disabled := 0, 0
	for _, m := range st.Members {
		switch m.Phase {
		case routingv1.MemberReady:
			ready++
		case routingv1.MemberDisabled:
			disabled++
		}
	}
	// "Deliberately taken out" and "broken" need opposite reactions, and this is the
	// condition people alert on - reporting NoReadyMember for a fleet somebody drained on
	// purpose sends them hunting for a fault that is not there.
	if disabled > 0 && disabled == len(st.Members) {
		return metav1.ConditionFalse, "AllMembersDisabled",
			"every member is disabled; the route is withdrawn until one is re-enabled"
	}
	if ready == 0 {
		msg := "no member has a ready backend"
		if disabled > 0 {
			msg = fmt.Sprintf("no member has a ready backend (%d of %d are disabled)",
				disabled, len(st.Members))
		}
		return metav1.ConditionFalse, "NoReadyMember", msg
	}
	if ready < len(st.Members) {
		return metav1.ConditionTrue, "PartiallyReady",
			fmt.Sprintf("%d of %d members ready", ready, len(st.Members))
	}
	return metav1.ConditionTrue, "AllMembersReady", fmt.Sprintf("%d members ready", ready)
}

func setCond(st *routingv1.ModelFleetStatus, t string, s metav1.ConditionStatus, reason, msg string, gen int64) {
	for i := range st.Conditions {
		if st.Conditions[i].Type != t {
			continue
		}
		c := &st.Conditions[i]
		if c.Status != s {
			c.LastTransitionTime = metav1.Now()
		}
		c.Status, c.Reason, c.Message, c.ObservedGeneration = s, reason, msg, gen
		return
	}
	st.Conditions = append(st.Conditions, metav1.Condition{
		Type: t, Status: s, Reason: reason, Message: msg,
		ObservedGeneration: gen, LastTransitionTime: metav1.Now(),
	})
}

// readSecretKey resolves "[ns/]name:key", and the namespace may only ever be the fleet's own.
//
// Without that restriction this field is a confused deputy: the controller holds a
// cluster-wide `secrets: get`, so anyone who can write a ModelFleet - the console, or whoever
// it delegates to - could name kube-system/any-secret:any-key and read the value back out of
// the ai-proxy WasmPlugin, which carries it in plain text, or have it presented as a bearer
// token upstream. "Can write a ModelFleet in namespace X" must not become "can read every
// Secret in the cluster"; it now means at most "can read Secrets in namespace X", which is
// the same boundary everything else here respects. The defaulted ref carries no prefix and so
// resolves in the fleet's namespace, where that Secret already lives.
func (r *ModelFleetReconciler) readSecretKey(ctx context.Context, ref, defNS string) (string, error) {
	nameKey := ref
	ns := defNS
	if i := strings.Index(ref, "/"); i >= 0 {
		ns, nameKey = ref[:i], ref[i+1:]
		if ns != defNS {
			return "", fmt.Errorf("upstreamAuthSecretRef %q: may only name a Secret in this "+
				"fleet's own namespace (%q)", ref, defNS)
		}
	}
	i := strings.LastIndex(nameKey, ":")
	if i < 0 {
		return "", fmt.Errorf("upstreamAuthSecretRef %q: want [ns/]name:key", ref)
	}
	var sec corev1.Secret
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: ns, Name: nameKey[:i]}, &sec); err != nil {
		return "", fmt.Errorf("upstreamAuthSecretRef %q: %w", ref, err)
	}
	v, ok := sec.Data[nameKey[i+1:]]
	if !ok {
		return "", fmt.Errorf("upstreamAuthSecretRef %q: key %q not in secret", ref, nameKey[i+1:])
	}
	return strings.TrimSpace(string(v)), nil
}

func ingressName(f *routingv1.ModelFleet) string { return "llm-fleet-" + f.Name }

func gatewayClass(f *routingv1.ModelFleet) string {
	if f.Spec.Gateway.Class != "" {
		return f.Spec.Gateway.Class
	}
	return "higress"
}

func gatewayNamespace(f *routingv1.ModelFleet) string {
	if f.Spec.Gateway.Namespace != "" {
		return f.Spec.Gateway.Namespace
	}
	return defaultGatewayNamespace
}

// upstreamService parses gateway.service ("ns/name:port") into what an Ingress backend takes.
//
// Every malformed part is an error rather than a fallback. An Ingress pointing at the wrong
// port is published without complaint and then 502s on the first real request, which is a far
// worse way to learn about a typo than a failed sync: "openresty:8o80" used to be parsed by
// Sscanf as port 8, because %d stops at the first non-digit and still reports success.
func upstreamService(f *routingv1.ModelFleet) (string, int32, error) {
	s := strings.TrimSpace(f.Spec.Gateway.Service)
	if s == "" {
		return defaultUpstreamService, defaultUpstreamPort, nil
	}
	if i := strings.Index(s, "/"); i >= 0 {
		// An Ingress backend can only name a Service in the Ingress's own namespace, so a
		// prefix naming another one cannot be honoured. Accepting and ignoring it would send
		// this model's traffic to whatever happens to answer to that name next to the fleet.
		if ns := s[:i]; ns != f.Namespace {
			return "", 0, fmt.Errorf("gateway.service %q names namespace %q, but an Ingress can only "+
				"reach a Service in its own namespace (%q)", s, ns, f.Namespace)
		}
		s = s[i+1:]
	}
	port := int32(defaultUpstreamPort)
	if i := strings.LastIndex(s, ":"); i >= 0 {
		p, err := strconv.Atoi(s[i+1:])
		if err != nil || p <= 0 || p > 65535 {
			return "", 0, fmt.Errorf("gateway.service %q: %q is not a port", f.Spec.Gateway.Service, s[i+1:])
		}
		port = int32(p)
		s = s[:i]
	}
	if s == "" {
		s = defaultUpstreamService
	}
	return s, port, nil
}

func splitRef(ref, defNS string) (string, string) {
	if i := strings.Index(ref, "/"); i >= 0 {
		return ref[:i], ref[i+1:]
	}
	return defNS, ref
}

func strPtr(s string) *string { return &s }

// SetupWithManager wires the watches: the CR itself, plus the ModelRoutes its members point at
// — a member going unready is a change to this fleet's effective weights even though nothing
// in the ModelFleet changed.
func (r *ModelFleetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&routingv1.ModelFleet{}, builder.WithPredicates()).
		Watches(&routingv1.ModelRoute{}, handler.EnqueueRequestsFromMapFunc(r.fleetsForModelRoute)).
		Watches(&routingv1.ModelFleet{}, handler.Funcs{UpdateFunc: r.wakeSuccessors})
	if r.ConsumersServed {
		// A consumer's bindings decide who is on each fleet route's allow list.
		b = b.Watches(&routingv1.APIConsumer{}, handler.EnqueueRequestsFromMapFunc(r.fleetsForConsumer),
			builder.WithPredicates(consumerBindingChanged))
	}
	return b.Named("modelfleet").Complete(r)
}

// wakeSuccessors enqueues the fleets waiting for an external route another one has just let go
// of. The route is live and carries no table until its next fleet attaches.
func (r *ModelFleetReconciler) wakeSuccessors(ctx context.Context, e event.UpdateEvent,
	q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	before, ok1 := e.ObjectOld.(*routingv1.ModelFleet)
	after, ok2 := e.ObjectNew.(*routingv1.ModelFleet)
	if !ok1 || !ok2 {
		return
	}
	var fleets *routingv1.ModelFleetList
	for _, a := range before.Status.AppliedExternalRoutes {
		if findExternalRoute(after, a.GatewayNamespace, a.Route) != nil {
			continue
		}
		if fleets == nil {
			fleets = &routingv1.ModelFleetList{}
			if err := r.List(ctx, fleets); err != nil {
				return // they are resynced anyway
			}
		}
		for i := range fleets.Items {
			f := &fleets.Items[i]
			if ref, err := externalRouteRef(f); err == nil && ref == a.Route && gatewayNamespace(f) == a.GatewayNamespace {
				q.Add(reconcile.Request{NamespacedName: client.ObjectKeyFromObject(f)})
			}
		}
	}
}

func (r *ModelFleetReconciler) fleetsForModelRoute(ctx context.Context, obj client.Object) []reconcile.Request {
	var fleets routingv1.ModelFleetList
	if err := r.List(ctx, &fleets); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range fleets.Items {
		f := &fleets.Items[i]
		for _, m := range f.Spec.Members {
			ns, name := splitRef(m.Backend.ModelRouteRef, f.Namespace)
			if ns == obj.GetNamespace() && name == obj.GetName() {
				out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: f.Namespace, Name: f.Name,
				}})
				break
			}
		}
	}
	return out
}

// fleetsForConsumer: every fleet on the consumer's gateway (and on the one it was last
// programmed into, when it moved). Its bindings can change any of their allow lists - not
// only the fleets it names now, but the ones it named before the edit.
func (r *ModelFleetReconciler) fleetsForConsumer(ctx context.Context, obj client.Object) []reconcile.Request {
	c, ok := obj.(*routingv1.APIConsumer)
	if !ok {
		return nil
	}
	gws := map[string]bool{consumerGatewayNamespace(c): true}
	if old := c.Status.AppliedGatewayNamespace; old != "" {
		gws[old] = true
	}
	var fleets routingv1.ModelFleetList
	if err := r.List(ctx, &fleets); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range fleets.Items {
		f := &fleets.Items[i]
		if gws[gatewayNamespace(f)] {
			out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
				Namespace: f.Namespace, Name: f.Name,
			}})
		}
	}
	return out
}

// pluginUnusableError: our rule was not written because the plugin's own global config cannot
// support it. Its own type so the caller can tell it from a failure to write - this one is a
// deliberate skip, and a fleet that only hits this still publishes.
type pluginUnusableError struct {
	plugin string
	why    string
}

func (e *pluginUnusableError) Error() string {
	return fmt.Sprintf("%s: rule not written: %s", e.plugin, e.why)
}
