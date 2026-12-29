package sink

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
)

// Per-consumer model bindings (APIConsumer.spec.models), resolved for one gateway.
//
// A binding says "when this consumer sends model N, it means fleet F". Two consumers can bind
// one name to different fleets, so a bound name that is not a fleet's own modelName gets a
// route of its own (a "name route"): key-auth on it allows every consumer bound to the name,
// and the model-binding plugin then sends each one to its fleet's "bound" route. A binding
// whose name IS the fleet's own modelName needs no name route: the consumer simply joins the
// allow list of the fleet's direct route.
//
// This file is the pure part: from the objects to a plan. Both reconcilers use it - the
// fleet reconciler for its two allow lists, the name-route reconciler for everything else -
// so they can never disagree about which binding is in effect.

// Reasons a binding is refused. Each one means: not routed anywhere - and, if all of a
// consumer's bindings are refused, no change to where it could call before it had any.
const (
	BindingFleetNotFound      = "FleetNotFound"
	BindingFleetOtherGateway  = "FleetOnAnotherGateway"
	BindingFleetPublic        = "FleetIsPublic"
	BindingNameIsAnotherFleet = "NameIsAnotherFleet"
	BindingConsumerConflict   = "ConsumerNameConflict"
	BindingNotProgrammed      = "ConsumerNotProgrammed"
	// BindingPluginMissing: the gateway lacks the plugins an alias needs (key-auth to guard
	// its name route, model-binding to leave it). A binding of a fleet's own name needs
	// neither and is unaffected.
	BindingPluginMissing = "BindingPluginMissing"
	// BindingFleetInGatewayNS: an alias of a fleet that lives in the gateway's own namespace.
	// Higress names the routes of Ingresses there without the namespace, so a name route
	// (which lives with its fleets) could not be matched by its "<ns>/<name>" rules. Decided
	// in the plan, not by the name-route reconciler alone, so the fleet reconciler does not
	// count it as in effect either. A binding of the fleet's own name needs no name route
	// and is unaffected.
	BindingFleetInGatewayNS = "FleetInGatewayNamespace"
	// BindingFleetNoModelMapping: an alias of a fleet whose route rewrites no model name. The
	// rewrite to the fleet's modelName is ai-proxy's modelMapping, and a fleet that opts out
	// of the upstream credential has no ai-proxy rule - so the alias would reach
	// ai-backend-router and the engine as sent, and answer 404. A binding of the fleet's own
	// name needs no rewrite and is unaffected.
	BindingFleetNoModelMapping = "FleetHasNoModelMapping"
	// BindingFleetExternalRoute: the fleet is attached to a route the gateway's owner
	// publishes. It has no bound route for an alias to land on, and who may call that route
	// is the owner's to decide.
	BindingFleetExternalRoute = "FleetOnExternalRoute"
)

// BindingConsumer is one APIConsumer of the gateway.
type BindingConsumer struct {
	// Key identifies the object ("namespace/name"); verdicts are keyed by it.
	Key string
	// Namespace: where the consumer's fleets must be.
	Namespace string
	// Consumer is the key-auth consumer name (spec.consumerName, defaulted).
	Consumer string
	Models   []BindingSpec
	// Programmed: the gateway carries this object's credentials under Consumer (its
	// Programmed condition is true and status.consumerName is Consumer). Only such an object
	// speaks for the consumer name: of two objects claiming one name, the consumer
	// reconciler programs the incumbent, and the other must not decide where that
	// consumer's traffic goes - nor, by having bindings, take it off allow lists.
	Programmed bool
}

// BindingSpec is one spec.models entry.
type BindingSpec struct {
	Name  string
	Fleet string
}

// BindingFleet is one ModelFleet, on any gateway (a binding to a fleet on another gateway is
// refused, not silently ignored).
type BindingFleet struct {
	Namespace string
	Name      string
	ModelName string // effective, with the default expanded
	GatewayNS string
	Public    bool // authConsumers ["*"]
	// NoModelMapping: the fleet's route has no ai-proxy rule (it opts out of the upstream
	// credential, or this install does not manage ai-proxy), so nothing rewrites another name to its modelName.
	NoModelMapping bool
	// ExternalRoute: the fleet publishes no route of its own (spec.gateway.externalRoute).
	ExternalRoute bool
}

// Ref is how plans name a fleet: "namespace/name". It is also the value the model-binding
// plugin puts into x-higress-llm-fleet, which the fleet's bound route matches.
func (f BindingFleet) Ref() string { return f.Namespace + "/" + f.Name }

// BindingVerdict says whether one binding is in effect.
type BindingVerdict struct {
	Name     string
	Fleet    string
	Accepted bool
	Reason   string
	Message  string
}

// BindingPlan is everything the gateway needs for the bindings of one gateway namespace.
type BindingPlan struct {
	// Verdicts, per BindingConsumer.Key, in spec order.
	Verdicts map[string][]BindingVerdict
	// NameRoutes: for each bound name that is no fleet's modelName, consumer -> fleet ref.
	NameRoutes map[string]map[string]string
	// ByModelName: fleet ref -> consumers (sorted) that bound the fleet's own modelName to
	// it. They join the allow list of the fleet's direct route.
	ByModelName map[string][]string
	// Bound: fleet ref -> consumers (sorted) with an accepted binding under another name.
	// They are the allow list of the fleet's bound route.
	Bound map[string][]string
	// WithModels: consumers with at least one binding in effect. authConsumers no longer
	// applies to them. A consumer whose bindings are all refused is not here: bindings that
	// are not in effect must not change an allow list, so it keeps exactly the access it had
	// through authConsumers - the same rule as for an object that is not programmed.
	WithModels map[string]bool
}

// PlanBindings resolves the bindings of every consumer on gatewayNS. consumers may include
// consumers of other gateways; they are skipped by the caller, not here: pass only the
// gateway's own. fleets should be every fleet the consumers could name. aliasesBlocked is
// empty when the gateway can serve a name other than a fleet's own; otherwise it says why
// not, and every such binding is refused with BindingPluginMissing. It is decided here, not
// by the name-route reconciler alone, so that the fleet reconciler sees the same refusal and
// does not take the consumer off its authConsumers routes for a binding that cannot work.
func PlanBindings(gatewayNS string, consumers []BindingConsumer, fleets []BindingFleet, aliasesBlocked string) BindingPlan {
	plan := BindingPlan{
		Verdicts:    map[string][]BindingVerdict{},
		NameRoutes:  map[string]map[string]string{},
		ByModelName: map[string][]string{},
		Bound:       map[string][]string{},
		WithModels:  map[string]bool{},
	}
	byRef := map[string]BindingFleet{}
	// A fleet's own modelName, on this gateway, names that fleet for everyone.
	nameOwner := map[string]string{}
	for _, f := range fleets {
		byRef[f.Ref()] = f
		if f.GatewayNS == gatewayNS {
			nameOwner[f.ModelName] = f.Ref()
		}
	}

	// Deterministic: the same objects always give the same plan, so an unchanged cluster
	// produces no writes.
	sorted := append([]BindingConsumer(nil), consumers...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Key < sorted[j].Key })
	claimed := map[string]string{} // consumer name -> object key that has it
	byModel := map[string]map[string]bool{}
	bound := map[string]map[string]bool{}

	for _, c := range sorted {
		if len(c.Models) == 0 {
			continue
		}
		if !c.Programmed {
			v := make([]BindingVerdict, 0, len(c.Models))
			for _, m := range c.Models {
				v = append(v, refuse(m, BindingNotProgrammed,
					fmt.Sprintf("the gateway does not carry this object's credentials as consumer %q "+
						"(yet); bindings follow the object that does", c.Consumer)))
			}
			plan.Verdicts[c.Key] = v
			continue
		}
		// Two objects claiming one consumer name: the consumer reconciler refuses the
		// newcomer at key-auth too. Bindings follow one object only - never a merge, which
		// would let one team's object decide where another team's traffic goes.
		if other, dup := claimed[c.Consumer]; dup {
			v := make([]BindingVerdict, 0, len(c.Models))
			for _, m := range c.Models {
				v = append(v, refuse(m, BindingConsumerConflict,
					fmt.Sprintf("consumer name %q is also claimed by %s", c.Consumer, other)))
			}
			plan.Verdicts[c.Key] = v
			continue
		}
		claimed[c.Consumer] = c.Key

		verdicts := make([]BindingVerdict, 0, len(c.Models))
		for _, m := range c.Models {
			ref := c.Namespace + "/" + m.Fleet
			f, ok := byRef[ref]
			switch {
			case !ok:
				verdicts = append(verdicts, refuse(m, BindingFleetNotFound,
					fmt.Sprintf("no ModelFleet %q in namespace %q", m.Fleet, c.Namespace)))
				continue
			case f.GatewayNS != gatewayNS:
				verdicts = append(verdicts, refuse(m, BindingFleetOtherGateway,
					fmt.Sprintf("fleet %s is on gateway %q, this consumer on %q", ref, f.GatewayNS, gatewayNS)))
				continue
			case f.ExternalRoute:
				verdicts = append(verdicts, refuse(m, BindingFleetExternalRoute,
					fmt.Sprintf("fleet %s is attached to a route the gateway's owner publishes "+
						"(gateway.externalRoute), so it has no route for a binding to reach", ref)))
				continue
			case f.Public:
				verdicts = append(verdicts, refuse(m, BindingFleetPublic,
					fmt.Sprintf("fleet %s is public (authConsumers [\"*\"]): its route has no "+
						"authenticated caller to bind on; call it by its modelName %q", ref, f.ModelName)))
				continue
			}
			if owner, taken := nameOwner[m.Name]; taken && owner != ref {
				verdicts = append(verdicts, refuse(m, BindingNameIsAnotherFleet,
					fmt.Sprintf("%q is the modelName of fleet %s; a fleet's own name means that "+
						"fleet for every caller", m.Name, owner)))
				continue
			}
			if m.Name != f.ModelName && f.Namespace == gatewayNS {
				verdicts = append(verdicts, refuse(m, BindingFleetInGatewayNS,
					fmt.Sprintf("fleet %s is in the gateway's own namespace %q, where Higress names "+
						"routes without a namespace, so a route for the name %q cannot be matched; "+
						"bind the fleet's own modelName %q, or move the fleet", ref, gatewayNS, m.Name, f.ModelName)))
				continue
			}
			if m.Name != f.ModelName && f.NoModelMapping {
				verdicts = append(verdicts, refuse(m, BindingFleetNoModelMapping,
					fmt.Sprintf("fleet %s has no upstream credential rendered for it, so its route has no "+
						"ai-proxy rule to rewrite %q to its modelName %q; bind %q instead", ref, m.Name,
						f.ModelName, f.ModelName)))
				continue
			}
			if m.Name != f.ModelName && aliasesBlocked != "" {
				verdicts = append(verdicts, refuse(m, BindingPluginMissing, aliasesBlocked))
				continue
			}
			verdicts = append(verdicts, BindingVerdict{Name: m.Name, Fleet: m.Fleet, Accepted: true})
			// Only an accepted binding takes the consumer off authConsumers.
			plan.WithModels[c.Consumer] = true
			if m.Name == f.ModelName {
				add(byModel, ref, c.Consumer)
				continue
			}
			if plan.NameRoutes[m.Name] == nil {
				plan.NameRoutes[m.Name] = map[string]string{}
			}
			plan.NameRoutes[m.Name][c.Consumer] = ref
			add(bound, ref, c.Consumer)
		}
		plan.Verdicts[c.Key] = verdicts
	}
	plan.ByModelName = sortedSets(byModel)
	plan.Bound = sortedSets(bound)
	return plan
}

// DirectAllow is the allow list of a fleet's direct route: its authConsumers, minus the
// consumers with a binding in effect (authConsumers no longer applies to them), plus the
// consumers that bound the fleet's own modelName to it. Sorted.
func (p BindingPlan) DirectAllow(fleetRef string, authConsumers []string) []string {
	set := map[string]bool{}
	for _, c := range authConsumers {
		if !p.WithModels[c] {
			set[c] = true
		}
	}
	for _, c := range p.ByModelName[fleetRef] {
		set[c] = true
	}
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// BoundTo: every consumer with a binding in effect to the fleet, under its own modelName or
// another name. Sorted; nil when there are none.
func (p BindingPlan) BoundTo(fleetRef string) []string {
	set := map[string]bool{}
	for _, c := range p.ByModelName[fleetRef] {
		set[c] = true
	}
	for _, c := range p.Bound[fleetRef] {
		set[c] = true
	}
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Strings(out)
	return out
}

// NameRouteIngress is the Ingress name of a bound name's route on one gateway. Model names may
// hold characters an object name cannot ('/', ':', upper case), so the name is hashed; the
// Ingress carries the name itself in an annotation. The gateway namespace is part of the hash:
// name routes live in their fleets' namespace, not the gateway's, so two gateways whose fleets
// share a namespace and both carry one bound name would otherwise want the same object - and
// overwrite each other's labels and ingress class on every pass, neither able to see the
// other's claim.
func NameRouteIngress(gatewayNS, name string) string {
	sum := sha256.Sum256([]byte(gatewayNS + "\x00" + name))
	return "llm-name-" + hex.EncodeToString(sum[:])[:16]
}

func refuse(m BindingSpec, reason, msg string) BindingVerdict {
	return BindingVerdict{Name: m.Name, Fleet: m.Fleet, Reason: reason, Message: msg}
}

func add(sets map[string]map[string]bool, key, value string) {
	if sets[key] == nil {
		sets[key] = map[string]bool{}
	}
	sets[key][value] = true
}

func sortedSets(sets map[string]map[string]bool) map[string][]string {
	out := make(map[string][]string, len(sets))
	for k, set := range sets {
		list := make([]string, 0, len(set))
		for v := range set {
			list = append(list, v)
		}
		sort.Strings(list)
		out[k] = list
	}
	return out
}
