package v1alpha1

import (
	"strings"
	"testing"

	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/listtype"
	apiextvalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// spec.models is checked by the API server, not by the controller: a duplicate name or a
// name with a space must fail at `kubectl apply`. These run the shipped CRD's schema the way
// the API server does: OpenAPI validation plus the listType=map uniqueness check.

func consumerObj(models ...any) map[string]any {
	spec := map[string]any{"credentialsSecretRef": "tenant-a-keys"}
	if models != nil {
		spec["models"] = models
	}
	return map[string]any{
		"apiVersion": GroupVersion.String(),
		"kind":       "APIConsumer",
		"metadata":   map[string]any{"name": "tenant-a", "namespace": "llm-route"},
		"spec":       spec,
	}
}

func binding(name, fleet string) map[string]any {
	return map[string]any{"name": name, "fleet": fleet}
}

// validateConsumer returns the joined errors the API server would report, empty when the
// object is accepted.
func validateConsumer(t *testing.T, obj map[string]any) string {
	t.Helper()
	props := crdSchema(t, "routing.modelsphere.dev_apiconsumers.yaml")
	sv, _, err := apiextvalidation.NewSchemaValidator(props)
	if err != nil {
		t.Fatal(err)
	}
	errs := apiextvalidation.ValidateCustomResource(field.NewPath(""), obj, sv)
	ss, err := structuralschema.NewStructural(props)
	if err != nil {
		t.Fatalf("structural schema: %v", err)
	}
	errs = append(errs, listtype.ValidateListSetsAndMaps(field.NewPath(""), ss, obj)...)
	msgs := make([]string, 0, len(errs))
	for _, e := range errs {
		msgs = append(msgs, e.Error())
	}
	return strings.Join(msgs, "; ")
}

func TestModelsBaselineIsAccepted(t *testing.T) {
	for name, obj := range map[string]map[string]any{
		"no models": consumerObj(),
		"bindings": consumerObj(
			binding("qwen", "qwen-fast"),
			binding("Qwen/Qwen3.5-35B-A3B:latest", "qwen-fast"),
			binding("qwen-3.5-35b-a3b", "qwen.slow-01"),
		),
	} {
		if msg := validateConsumer(t, obj); msg != "" {
			t.Errorf("%s: rejected: %s", name, msg)
		}
	}
}

func TestModelsRejectedByTheSchema(t *testing.T) {
	tooMany := make([]any, 257)
	for i := range tooMany {
		tooMany[i] = binding("m"+strings.Repeat("x", i), "f")
	}
	cases := map[string]struct {
		obj  map[string]any
		want string
	}{
		"duplicate name":    {consumerObj(binding("qwen", "a"), binding("qwen", "b")), "Duplicate value"},
		"name with a space": {consumerObj(binding("qwen 3", "a")), "spec.models[0].name"},
		"non-ASCII name":    {consumerObj(binding("qwén", "a")), "spec.models[0].name"},
		"empty name":        {consumerObj(binding("", "a")), "spec.models[0].name"},
		"name too long":     {consumerObj(binding(strings.Repeat("a", 201), "a")), "spec.models[0].name"},
		"fleet not a name":  {consumerObj(binding("qwen", "Qwen_Fast")), "spec.models[0].fleet"},
		"fleet in another namespace": {consumerObj(binding("qwen", "other/qwen-fast")),
			"spec.models[0].fleet"},
		"no fleet":          {consumerObj(map[string]any{"name": "qwen"}), "spec.models[0].fleet"},
		"too many bindings": {consumerObj(tooMany...), "spec.models"},
	}
	for name, c := range cases {
		msg := validateConsumer(t, c.obj)
		if msg == "" {
			t.Errorf("%s: accepted, want an error on %s", name, c.want)
			continue
		}
		if !strings.Contains(msg, c.want) {
			t.Errorf("%s: error %q does not mention %q", name, msg, c.want)
		}
	}
}
