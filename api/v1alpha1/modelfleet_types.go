package v1alpha1

import (
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Hardware labels a member with the accelerator it runs on. It is descriptive only: nothing
// in the routing path reads it. The console shows it next to the member's pods, and the
// reconciler copies it into status so the console needs one read, not N.
type Hardware struct {
	// Vendor, e.g. nvidia / huawei.
	// +kubebuilder:validation:MinLength=1
	Vendor string `json:"vendor"`
	// Model, e.g. H100 / 910B4 / RTX6000D.
	// +kubebuilder:validation:MinLength=1
	Model string `json:"model"`
	// Replicas: how many engine instances this member is meant to have. Declarative intent
	// for display; the live count is status.members[].readyReplicas, discovered from the
	// referenced ModelRoute. They differ while a member is rolling or broken, and that
	// difference is exactly what the console needs to show.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Replicas int32 `json:"replicas,omitempty"`
}

// MemberBackend points at the service that already serves this member. It is a reference on
// purpose: the path prefix, the port and the concurrency ceiling all have an authoritative
// value in the ModelRoute already, and copying them here would make two sources of truth.
type MemberBackend struct {
	// ModelRouteRef: a ModelRoute in this fleet's own namespace, the one swiss created for
	// this hardware type. The gateway path prefix is derived from its spec.nginx.route
	// (falling back to its metadata.name, same rule the ModelRoute itself uses).
	//
	// "ns/name" to name one in another namespace, which is normal: a ModelRoute writes its
	// route config into whatever ConfigMap it names, and several namespaces' routes routinely
	// land in one openresty. What a member cannot do is be served by a DIFFERENT openresty
	// from the one this fleet's Ingress points at (the one in the fleet's namespace - an
	// Ingress backend cannot name a Service anywhere else): its path would not be there, and
	// the request would 404 on a route the fleet reports as healthy. That is what the
	// reconciler checks, by comparing the ModelRoute's nginx.outputConfigMap against this
	// fleet's namespace - the member's own namespace says nothing about it either way.
	// +kubebuilder:validation:MinLength=1
	ModelRouteRef string `json:"modelRouteRef"`
	// ServiceRef: "<namespace>/<serviceId>" of the service behind this member — the key of its
	// LLMSLORequirement and workload. Written by the console; read by decision-gen to resolve the
	// member without reading ModelRoutes. Both parts required. Only the serviceId may contain
	// dots: a namespace is a DNS-1123 label, a serviceId may be a dotted release name (glm.5-3).
	// +required
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	ServiceRef string `json:"serviceRef"`
}

// FleetMember is one hardware type's service inside the fleet. Written by the console.
type FleetMember struct {
	// Name identifies the member everywhere: it is the backend id in the router's decision
	// table and the label on the gateway's per-backend metrics, so it must stay stable —
	// renaming one is deleting it and adding another.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`
	// Hardware: which accelerator this member runs on (display only).
	Hardware Hardware `json:"hardware"`
	// Disabled takes this member out of rotation now, whatever the traffic policy says. It is
	// the manual kill switch: "ascend's TTFT just blew up, get it out" — and it has to
	// outlive decision-gen's next round, which is why it lives here, in the console's own
	// subtree, rather than as a zero weight in trafficPolicy (decision-gen would recompute
	// that from metrics within the minute and quietly put the member back).
	//
	// ⚠ Set it with your OWN Server-Side Apply field manager
	// (kubectl apply --server-side --field-manager=ops-<who>). Ownership in SSA is per field,
	// including inside a members[] entry, so a flag owned by someone else survives the
	// console re-applying the whole list, and the console setting it back to false is refused
	// with a conflict rather than silently winning. Set it under the console's own field
	// manager and the console's next routine apply clears it — measured both ways on a test
	// cluster (tools/modelfleet/ssa_killswitch_cpu16.sh in the vllm repo).
	//
	// A disabled member stays in status, with phase Disabled, so the console can tell "someone
	// took this out" from "this one is broken".
	// +optional
	Disabled bool `json:"disabled,omitempty"`
	// Backend: the ModelRoute that already serves this member.
	Backend MemberBackend `json:"backend"`
}

// StickinessKey says what identifies a session.
type StickinessKey struct {
	// Header carrying the session id, e.g. x-session-id.
	// +kubebuilder:validation:MinLength=1
	Header string `json:"header"`
}

// Stickiness pins one session to one member.
//
// NOT IMPLEMENTED at the gateway: ai-backend-router picks with WeightedRandom and has no hash
// picker, so setting this changes nothing today. It is refused at apply time rather than
// silently ignored (see the CEL rule on FleetSpec) — a knob that looks applied but is not is
// worse than one that is rejected. The field stays so the shape is settled for when the
// plugin grows a weighted-HRW picker.
type Stickiness struct {
	// Key: what identifies the session.
	Key StickinessKey `json:"key"`
}

// PolicyMember is the traffic share of one member. Written by decision-gen.
type PolicyMember struct {
	// Name of the member in spec.members. An entry naming a member that no longer exists is
	// ignored with a warning on the PolicyApplied condition, NOT rejected: rejecting it would
	// deadlock the console's delete against decision-gen's stale policy.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Tier: lower is preferred. Members in the same tier split traffic by weight; a higher
	// tier is only reached when every lower tier overflows (429/5xx). Tier and weight answer
	// different questions and cannot be collapsed into one number: weight is "how to split
	// among peers", tier is "where to go once the mains are full".
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=9
	Tier int32 `json:"tier,omitempty"`
	// Weight within the tier, relative. 0 takes the member out of rotation.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10000
	Weight int32 `json:"weight"`
}

// TrafficPolicy is decision-gen's half of the object: how traffic is meant to be split.
// Manual intervention ("drain ascend now") is a patch to this same field, not a side channel
// to the gateway.
type TrafficPolicy struct {
	// Revision: an audit tag, copied into the decision table's version string so a table read
	// off the gateway can be traced back to the decision that produced it.
	//
	// It is NOT the convergence signal — metadata.generation / status.observedGeneration are,
	// and those are maintained by the API server rather than by whoever writes here.
	// +optional
	// +kubebuilder:validation:Minimum=0
	Revision int64 `json:"revision,omitempty"`
	// Reason: why this split, in one line, for the audit trail and the console.
	// +optional
	// +kubebuilder:validation:MaxLength=256
	Reason string `json:"reason,omitempty"`
	// Stickiness: reserved, refused at apply time today (see the type's note).
	// +optional
	Stickiness *Stickiness `json:"stickiness,omitempty"`
	// Members: the per-member split.
	//
	// With NO trafficPolicy at all (or none of its members listed), every member shares tier 0
	// evenly: a fleet is a set of services someone put behind one name because they all serve
	// that model, so "nothing has decided a split yet" reads as "use them all". Leaving it on
	// the default member instead would mean adding hardware to a fleet does nothing visible
	// until decision-gen speaks, with the new member idle and reporting Ready.
	//
	// Once a policy IS written it is obeyed as written, including the members it leaves out:
	// omission is then part of the decision, and an entry at weight 0 takes that member out
	// of rotation. An all-zero policy therefore still sends everything to the default member,
	// which is how a fleet is drained without being deleted.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	Members []PolicyMember `json:"members,omitempty"`
}

// GatewaySpec selects the gateway that fronts this fleet.
type GatewaySpec struct {
	// Class: the only renderer today is higress. The split itself is done by the
	// ai-backend-router plugin, so there is no "mechanism" knob here.
	// +optional
	// +kubebuilder:validation:Enum=higress
	// +kubebuilder:default=higress
	Class string `json:"class,omitempty"`
	// Namespace holding the gateway's WasmPlugin objects. Defaults to higress-system, and
	// must be the namespace the gateway chart installs into (its `namespaces.higress`). The
	// two are configured separately, so a mismatch shows up as the plugins being "missing"
	// rather than as anything pointing at the namespace — the controller names this namespace
	// in that error for exactly that reason.
	// +optional
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace,omitempty"`
	// ExternalRoute: the gateway-owned route this fleet attaches its plugin rules to, as
	// "<namespace>/<ingressName>".
	//
	// Set it when the Higress gateway belongs to a platform rather than to this controller.
	// The controller then publishes no Ingress of its own - not the direct one, not the
	// bound one - and attaches what it manages to the route named here instead.
	//
	// Omitted is what every deployment has today: the controller creates llm-fleet-<name>
	// (and the bound route beside it) and owns their whole lifecycle.
	//
	// Always written with the namespace, even for a route in the gateway's own namespace:
	// Higress names a route from an Ingress inside that namespace WITHOUT the prefix and from
	// anywhere else with it, and the controller applies that rule itself. Writing the wrong
	// one of the two matches no route at all, and neither the API server, nor Higress, nor
	// this controller has anything to report about it - so the format is one shape, checked
	// here, rather than a rule each caller has to know.
	//
	// The Ingress must exist and must say this fleet may attach to it:
	//
	//	metadata.annotations["routing.modelsphere.dev/allowed-fleet"]: "<namespace>/<fleet>"
	//
	// Without that, write access to ModelFleet in one namespace would be enough to replace the
	// routing table of any route on the gateway. Consent belongs to the route's owner, and the
	// annotation is on the object only they write.
	//
	// Accepted only on an install that does not manage key-auth. Whoever owns the route also
	// authenticates its callers: were the allow-list ours, withdrawing it would leave the
	// owner's still-live route with none, which on this gateway means open.
	//
	// ⚠ Taking this fleet offline means something different on a route somebody else owns.
	// With its own Ingress the controller deletes it and the gateway answers 404; here all it
	// can do is withdraw its own rules, and requests on the still-live route reach openresty
	// without a member's path prefix - a 502, and only while the route points at openresty
	// with no path rewrite. Stopping traffic for good is the route owner's to do.
	// +optional
	// +kubebuilder:validation:MaxLength=316
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	ExternalRoute string `json:"externalRoute,omitempty"`
	// Service: the openresty Service every member's path lives behind ("ns/name:port",
	// port defaults to 8080). The Ingress points here; the router plugin rewrites the path
	// per member. Defaults to "<fleet ns>/openresty:8080".
	// +optional
	Service string `json:"service,omitempty"`
	// ExtraPlugins: config for gateway plugins this controller has no opinion about, keyed by
	// the WasmPlugin object's name and passed through to it verbatim as this route's match
	// rule. It exists so that adding a plugin to the gateway — rate limiting, context
	// admission, whatever comes next — is a chart change and a few lines of YAML here, not a
	// new field, a new renderer and a new release of this controller.
	//
	// A plugin whose config this controller DOES have an opinion about is not accepted here,
	// because the two writers would fight over one rule: the backend router's table is
	// computed from live ModelRoute state, key-auth's allow-list is cross-checked against the
	// gateway's consumers, and ai-proxy's credential is resolved from a Secret so it never
	// lands in this object. That is refused at reconcile time (GatewaySynced=False, nothing
	// written) rather than by a CEL rule on this field, because a CEL rule on it cannot exist:
	// the API server drops a map whose values carry x-kubernetes-preserve-unknown-fields from
	// the CEL type system, so `self.gateway.extraPlugins` is an undefined field and the whole
	// CRD is rejected at install time. Verbatim passthrough and API-server-side key validation
	// cannot both be had on one field.
	//
	// ⚠ The content is NOT validated: plugin config is checked at the gateway, not by the API
	// server, so a wrong field here applies cleanly and then fails when the gateway loads the
	// plugin — and one plugin that fails to load stalls the config push for every plugin on
	// that gateway. Treat this as writing gateway config directly, because that is what it is.
	//
	// Being a map, each key is its own field under Server-Side Apply: a quota service can own
	// the rate-limit entry while the console owns the rest, with no extra object.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	ExtraPlugins map[string]apiextensionsv1.JSON `json:"extraPlugins,omitempty"`
	// ExternalURL: how clients reach this gateway from outside, e.g.
	// "http://172.28.44.17:31080". The controller publishes it as status.endpoint with "/v1"
	// appended — the one address the console shows. It is configuration rather than something
	// to discover: the gateway Service is a NodePort behind whatever the site puts in front
	// of it, and guessing an address the console would then show to users is worse than
	// requiring it to be stated.
	// +optional
	// +kubebuilder:validation:Pattern=`^https?://[^/]+$`
	ExternalURL string `json:"externalURL,omitempty"`
	// UpstreamAuthSecretRef: the Secret holding the API key the gateway presents to openresty,
	// as "ns/name:key" ("name:key" uses the fleet's namespace). The key is read by the
	// controller and rendered into the ai-proxy plugin config; it never appears in this CR.
	//
	// Omitted = "openresty-api-keys:keys", where that key already lives on these clusters.
	// The gateway needs the same credential as every other caller of openresty, so this is
	// one cluster-wide fact rather than something each fleet should restate. Set it only to
	// point at a different Secret, or to "none" for an openresty that needs no key — a
	// missing default Secret fails the sync rather than quietly publishing a route that will
	// 401 on its first real request.
	//
	// "none" also means the route has no ai-proxy rule, and with it no rewrite of another
	// model name to this fleet's modelName: an APIConsumer may bind this fleet under its own
	// modelName only, and a binding under any other name is refused (FleetHasNoModelMapping).
	// +optional
	UpstreamAuthSecretRef string `json:"upstreamAuthSecretRef,omitempty"`
	// AuthConsumers: the key-auth consumers allowed on this fleet's route. The consumer
	// definitions (and their keys) stay in the gateway chart's defaultConfig — only the
	// allow-list for this route is ours to write, so no key ever lands in this CR.
	//
	// Omitted or empty = nobody may call this route. It renders `allow: []`, which the plugin
	// reads as "nobody is allowed" and answers with 403. That is deliberately NOT the same as
	// writing no rule at all: the gateway runs with global_auth=false, so a route with no
	// key-auth rule is not denied but OPEN, and omitting a field must never be the way a
	// public route comes about. ["*"] is how one is asked for on purpose — that, and only
	// that, writes no rule.
	//
	// Names are checked against what key-auth actually defines before the route is published:
	// a name with a typo is accepted by both the API server and the plugin, and then denies
	// every caller with 403 while this CR reports a healthy sync.
	//
	// Deprecated: superseded by APIConsumer.spec.models. A consumer with a binding in effect
	// ignores this list, and any consumer whose APIConsumer can be written in this fleet's
	// namespace can bind this fleet without appearing here - so this list grants access, it
	// does not restrict it. The authorization boundary is write access to APIConsumer in the
	// fleet's namespace. It stays for what bindings cannot express yet: ["*"] (a binding to a
	// public fleet is refused, so this is the only way to ask for a public route), and grants
	// across namespaces (key-auth consumers are gateway-wide, so this list can name a
	// consumer whose APIConsumer lives elsewhere; a binding resolves its fleet in the
	// consumer's own namespace and cannot).
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:XValidation:rule="!self.exists(c, c == '*') || size(self) == 1",message="authConsumers: \"*\" means \"no authentication on this route\" and cannot be combined with consumer names"
	AuthConsumers []string `json:"authConsumers,omitempty"`
	// StreamGuard: the repetition guard on this fleet's route. ON for every fleet unless this
	// says otherwise, which is the whole point of the field existing at all.
	//
	// It is not in extraPlugins, although that would have worked without a line of controller
	// code, because extraPlugins is written per fleet by whoever creates it - and a protection
	// that each caller has to remember to switch on is missing from the fleet somebody built
	// by copying an older one, silently, with nothing to say so. A default belongs to the
	// controller; extraPlugins is for what ONE fleet wants differently.
	//
	// The parameters stay in the gateway chart's defaultConfig, and this controller COPIES
	// them into each route's rule. Not an empty rule inheriting them: with
	// defaultConfigDisable true the Higress controller never sends defaultConfig to the
	// gateway at all, so an empty rule reaches a plugin whose global config is empty and is
	// refused. Measured on a cluster, after the empty-rule version had been written on the
	// strength of the plugin's own parseRuleConfig - which is right about the plugin and
	// silent about what reaches it.
	//
	// So a fleet turning the guard off is a rule withdrawn, and a chart that changes the
	// thresholds is picked up by every route within one resync.
	//
	// ⚠ The chart's defaultConfig MUST carry a non-empty `detectors`. The plugin refuses a
	// config with none, and a plugin that fails to load stalls the config push for EVERY
	// plugin on that gateway, not just this one. With none configured no rule is written at
	// all, and the fleet's GatewaySynced says so.
	// +optional
	StreamGuard *StreamGuard `json:"streamGuard,omitempty"`
}

// StreamGuard says whether the repetition guard runs on this route.
type StreamGuard struct {
	// Disabled takes the guard off this route. Spelled as the negative so that the safe
	// behaviour is what an absent field means: a fleet nobody thought about is guarded, and
	// turning the guard off is a thing somebody wrote down.
	//
	// What the guard does when it fires is cut the stream - a terminal chunk carrying
	// finish_reason, then [DONE] - so switching it off is a real decision for a route whose
	// callers would rather have a repetitive answer than a truncated one.
	// +optional
	Disabled bool `json:"disabled,omitempty"`
}

// ModelFleetSpec aggregates several single-hardware services into one externally visible model.
//
// Three writers share this object and each owns a disjoint subtree (console: everything but
// trafficPolicy; decision-gen: trafficPolicy; this controller: status). That only holds under
// Server-Side Apply with a per-writer fieldManager — a client-side apply or a constructed-object
// Update will silently wipe the other writer's fields.
//
// defaultMember, when stated, must name a real member: it is where the plugin lands when
// every member is unusable, so a dangling name is a hole in the one path that is supposed to
// have no holes. Leaving it out is fine — the controller takes members[0].
// +kubebuilder:validation:XValidation:rule="!has(self.defaultMember) || self.defaultMember == \"\" || self.members.exists(m, m.name == self.defaultMember)",message="defaultMember must name one of spec.members"
// Stickiness has no landing place in ai-backend-router yet. Refuse it instead of accepting a
// setting that will never take effect.
// +kubebuilder:validation:XValidation:rule="!has(self.trafficPolicy) || !has(self.trafficPolicy.stickiness)",message="trafficPolicy.stickiness is not supported by ai-backend-router yet; it would be silently ignored, so it is refused here"
type ModelFleetSpec struct {
	// ModelName is what the client sends as body.model, and what model-router copies into the
	// x-higress-llm-model header the Ingress matches on. Defaults to metadata.name.
	// +optional
	// +kubebuilder:validation:MaxLength=200
	ModelName string `json:"modelName,omitempty"`
	// Gateway: which gateway fronts this fleet.
	// +optional
	Gateway GatewaySpec `json:"gateway,omitempty"`
	// DefaultMember: where the plugin sends a request when no member is selectable (all
	// disabled, all weights zero, or the plugin errors internally). That round does not
	// overflow afterwards.
	//
	// It makes "set every weight to 0" mean "send everything here", NOT "stop serving" —
	// draining the fleet is removing members or taking the route down, never zeroing weights.
	//
	// Optional: omitted means the first member that is not disabled, which is why a
	// single-hardware fleet never has to state it. Not the first member with a non-zero
	// weight: in the one case this field exists for — every weight zero — there is no such
	// member, and deriving it from weights would let decision-gen move the fallback target
	// just by rewriting a policy, which is the one thing about failure behaviour that should
	// stay put. The field itself cannot go away, because the plugin requires `default` to be
	// the id of one of the model's backends and REJECTS THE WHOLE DECISION TABLE otherwise —
	// not that one model, the whole table, and a plugin that fails to load stalls the config
	// push for every plugin on that gateway (ai-backend-router decisions.go: "default: %q is
	// not one of the model's backends"). That is also why the chosen member stays in the
	// rendered table even when it is unready, at weight 0: dropping it would turn one
	// member's outage into a gateway-wide config freeze.
	//
	// The effective value is reported as status.defaultMember.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	DefaultMember string `json:"defaultMember,omitempty"`
	// Members: one entry per hardware type, each pointing at the service swiss already created.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	Members []FleetMember `json:"members"`
	// TrafficPolicy: decision-gen's field. Absent = every member at weight 0, i.e. only the
	// default member serves.
	// +optional
	TrafficPolicy *TrafficPolicy `json:"trafficPolicy,omitempty"`
}

// TotalCapacity is the fleet's capacity, summed from what each READY member actually reports —
// not from the declared replica counts, and not from accelerator counts (cards are not
// interchangeable across vendors, so adding them up answers no question anyone has).
type TotalCapacity struct {
	// MaxConcurrency: sum of ready members' capabilities.maxConcurrency.
	MaxConcurrency int32 `json:"maxConcurrency"`
	// ReadyReplicas: sum of ready members' discovered backend counts.
	ReadyReplicas int32 `json:"readyReplicas"`
}

// MemberPhase is a member's routing state.
// +kubebuilder:validation:Enum=Ready;Degraded;NotFound;Disabled
type MemberPhase string

const (
	// MemberReady: the referenced ModelRoute exists and has ready backends.
	MemberReady MemberPhase = "Ready"
	// MemberDegraded: the ModelRoute exists but has no ready backend right now.
	MemberDegraded MemberPhase = "Degraded"
	// MemberNotFound: modelRouteRef points at nothing.
	MemberNotFound MemberPhase = "NotFound"
	// MemberDisabled: taken out of rotation by spec.members[].disabled. Reported separately
	// from Degraded because "someone took this out" and "this one is broken" call for
	// opposite reactions, and a console that shows them the same way sends people looking
	// for a fault that is not there.
	MemberDisabled MemberPhase = "Disabled"
)

// MemberStatus is one member as observed, and is the only place the console should read from.
type MemberStatus struct {
	// Name of the member.
	Name string `json:"name"`
	// Phase: Ready / Degraded / NotFound / Disabled. Disabled is a member the fleet itself
	// turned off (members[].disabled), not one that is failing: it has no route on the
	// gateway and takes no traffic, and a console that shows it beside Degraded sends people
	// looking for a fault that is not there.
	Phase MemberPhase `json:"phase"`
	// Hardware, copied from spec so the console renders the pod table in one read.
	// +optional
	Hardware *Hardware `json:"hardware,omitempty"`
	// Path: the gateway path prefix this member resolves to, derived from the ModelRoute.
	// +optional
	Path string `json:"path,omitempty"`
	// ReadyReplicas: ready backends behind the referenced ModelRoute.
	ReadyReplicas int32 `json:"readyReplicas"`
	// EffectiveWeight: the weight actually shipped to the gateway, which is NOT the weight in
	// trafficPolicy once a member goes unready — the remaining members in that tier are
	// renormalised so the dead member's share is redistributed instead of being dropped on the
	// floor. decision-gen must read this, not its own last write, or it computes the next
	// round from traffic that never happened.
	EffectiveWeight int32 `json:"effectiveWeight"`
	// Tier the member was placed in.
	Tier int32 `json:"tier"`
	// MaxConcurrency: in-flight requests this member can take, derived from its ModelRoute as
	// "per-instance ceiling × discovered backends" — the same rule that controller uses to
	// size CART's dynamic concurrency, so the two cannot disagree. It is read rather than
	// declared: the authoritative value is spec.nginx.peers[].maxConcurrency on the
	// ModelRoute, and a copy of it here would be a second source of truth that goes stale
	// exactly when a member scales.
	// +optional
	MaxConcurrency int32 `json:"maxConcurrency,omitempty"`
}

// AppliedExternalRoute is one gateway-owned route this fleet has written rules for.
type AppliedExternalRoute struct {
	// GatewayNamespace: the namespace of the WasmPlugin objects carrying the rules.
	GatewayNamespace string `json:"gatewayNamespace"`
	// Route: the route as those rules name it - without a namespace for an Ingress in the
	// gateway's own namespace, "<namespace>/<name>" for any other.
	Route string `json:"route"`
	// Plugins: the WasmPlugins that may carry a rule of this fleet's for the route.
	// +optional
	// +listType=set
	Plugins []string `json:"plugins,omitempty"`
}

// ModelFleetStatus is written only by this controller, through the status subresource.
type ModelFleetStatus struct {
	// ObservedGeneration: the spec generation this status reflects. Equal to
	// metadata.generation means the gateway has been told; the gateway's own config push adds
	// seconds on top (measured at 15s scale), which GatewaySynced reports.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Endpoint: the single address the console shows.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
	// ModelName actually programmed into the gateway.
	// +optional
	ModelName string `json:"modelName,omitempty"`
	// DefaultMember actually in force, with the default expanded, so the console can show
	// which member catches a request when nothing else is selectable.
	// +optional
	DefaultMember string `json:"defaultMember,omitempty"`
	// TotalCapacity: summed over ready members.
	// +optional
	TotalCapacity *TotalCapacity `json:"totalCapacity,omitempty"`
	// Members: per-member observed state.
	// +optional
	// +listType=map
	// +listMapKey=name
	Members []MemberStatus `json:"members,omitempty"`
	// AppliedExtraPlugins: the gateway.extraPlugins keys this controller has actually written
	// a rule for. Removing a key from the spec is otherwise undetectable - the reconciler
	// only ever sees what is there now - and the rule it wrote would keep enforcing itself on
	// the live route with nothing in the CR to say so. Same reason ModelRoute keeps
	// appliedRouteKey across a rename.
	// +optional
	// +listType=set
	AppliedExtraPlugins []string `json:"appliedExtraPlugins,omitempty"`
	// MemberCount: how many members this fleet has, for the Members print column (a print
	// column cannot count a list itself).
	// +optional
	MemberCount int32 `json:"memberCount,omitempty"`
	// BoundConsumers: the consumers that reach this fleet through an APIConsumer.spec.models
	// binding in effect, under its own modelName or another name. Sorted. A binding grants
	// access without appearing in spec.gateway.authConsumers, so this is where the fleet's
	// owner sees who holds one. Before deleting or replacing this fleet, move these
	// consumers' bindings to the new one first.
	// +optional
	// +listType=set
	BoundConsumers []string `json:"boundConsumers,omitempty"`
	// AppliedGatewayNamespace: the gateway namespace the rules for this fleet's own route were
	// last written to; empty while it is on an external one, see appliedExternalRoutes. For the
	// same reason appliedExtraPlugins exists. Rules are written into WasmPlugins in
	// spec.gateway.namespace, and the reconciler only ever sees the namespace that is there
	// now: change the field and the rules in the old namespace would stay bound to this
	// fleet's Ingress reference forever, with nothing in the CR pointing at them.
	// +optional
	AppliedGatewayNamespace string `json:"appliedGatewayNamespace,omitempty"`
	// AppliedGatewayNamespaces: every gateway namespace that may hold a rule for this fleet's
	// own route. A namespace is added BEFORE the first rule is written there and removed only
	// after all of them have been withdrawn, so one that a failed round only partly wrote to is
	// still cleaned up. appliedGatewayNamespace cannot say that: it is the last one a sync
	// completed in.
	// +optional
	// +listType=set
	AppliedGatewayNamespaces []string `json:"appliedGatewayNamespaces,omitempty"`
	// AppliedBuiltinPlugins: the built-in gateway plugins the install managed when this fleet
	// was last written, so that one it stops managing has its rule taken off this fleet's own
	// route. Recorded because the opposite case looks the same from the gateway: a rule there in
	// a plugin this install never managed is somebody else's.
	// +optional
	// +listType=set
	AppliedBuiltinPlugins []string `json:"appliedBuiltinPlugins,omitempty"`
	// AppliedExternalRoutes: every gateway-owned route that may carry a rule of this fleet's,
	// and in which plugins. Written BEFORE the rules are, and trimmed only after they have
	// been withdrawn, so it is what teardown goes by: the spec says what is wanted, which is
	// not evidence that anything was ever written - and on a route somebody else owns,
	// withdrawing a rule we did not write deletes theirs.
	//
	// Being listed here is also what holding a route means: another fleet is refused on it
	// until the entry is gone.
	// +optional
	// +listType=atomic
	AppliedExternalRoutes []AppliedExternalRoute `json:"appliedExternalRoutes,omitempty"`
	// LastSyncTime: when this fleet's status was last written — on every pass that changed
	// something, including the ones that failed before writing anything to the gateway, and
	// otherwise once per resync interval as a heartbeat. It is NOT stamped on every pass:
	// that write is an update event on this object, which the controller watches, so an
	// unconditional stamp made each round trigger the next one.
	//
	// So a value a little older than the resync interval means "settled, nothing to say",
	// not "stalled". It answers "is the controller still looking at this object", not "when
	// did the gateway last change"; observedGeneration and GatewaySynced answer the latter.
	// +optional
	LastSyncTime *metav1.Time `json:"lastSyncTime,omitempty"`
	// Conditions: Ready (serving), GatewaySynced (objects written), PolicyApplied (the policy
	// was usable — orphan member references show up here as a warning, not as a rejection).
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mf
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.status.modelName`
// Members counts members and Replicas counts engine replicas across them: different numbers,
// and the column used to show the second under the first one's name. A print column's
// JSONPath is evaluated by the API server and has no length() - pointing it at
// .status.members.length() renders an empty column, which is worse than a wrong one - so the
// count is a field.
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.status.memberCount`
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.status.totalCapacity.readyReplicas`
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=`.status.endpoint`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelFleet presents several single-hardware services as one model behind one address, and
// splits traffic across them by weight and tier at the gateway.
type ModelFleet struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ModelFleetSpec   `json:"spec,omitempty"`
	Status ModelFleetStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ModelFleetList is a list of ModelFleet.
type ModelFleetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ModelFleet `json:"items"`
}
