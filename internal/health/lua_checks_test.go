package health

import (
	"strings"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const readyConditionLua = `
if obj.status ~= nil and obj.status.conditions ~= nil then
  for _, condition in ipairs(obj.status.conditions) do
    if condition.type == "Ready" then
      if condition.status == "True" then
        return {status = "Healthy", message = condition.message}
      end
      return {status = "Degraded", message = condition.message}
    end
  end
end
return {status = "Progressing", message = "Waiting for Ready condition"}
`

func luaReturning(status string) string {
	return `return {status = "` + status + `", message = "from ` + status + ` check"}`
}

func certificate(apiVersion string, readyStatus string, message string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": apiVersion,
		"kind":       "Certificate",
		"metadata":   map[string]any{"name": "web-tls", "namespace": "default"},
	}}
	if readyStatus != "" {
		obj.Object["status"] = map[string]any{
			"conditions": []any{
				map[string]any{"type": "Ready", "status": readyStatus, "message": message},
			},
		}
	}
	return obj
}

func mustLuaChecks(t *testing.T, checks ...LuaCheck) *LuaChecks {
	t.Helper()
	luaChecks, ignored := NewLuaChecks(checks)
	if len(ignored) > 0 {
		t.Fatalf("unexpected ignored checks: %v", ignored)
	}
	return luaChecks
}

func TestGetHealthStatus_CustomResourceUsesLuaCheck(t *testing.T) {
	checks := mustLuaChecks(t, LuaCheck{
		Name:   "certificate",
		Group:  "cert-manager.io",
		Kind:   "Certificate",
		Script: readyConditionLua,
	})

	tests := []struct {
		name            string
		obj             *unstructured.Unstructured
		checks          *LuaChecks
		expectedStatus  health.HealthStatusCode
		expectedMessage string
	}{
		{
			name:            "ready",
			obj:             certificate("cert-manager.io/v1", "True", "Certificate is up to date"),
			checks:          checks,
			expectedStatus:  health.HealthStatusHealthy,
			expectedMessage: "Certificate is up to date",
		},
		{
			name:            "not ready",
			obj:             certificate("cert-manager.io/v1", "False", "Issuing certificate"),
			checks:          checks,
			expectedStatus:  health.HealthStatusDegraded,
			expectedMessage: "Issuing certificate",
		},
		{
			name:            "no status yet",
			obj:             certificate("cert-manager.io/v1", "", ""),
			checks:          checks,
			expectedStatus:  health.HealthStatusProgressing,
			expectedMessage: "Waiting for Ready condition",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			healthStatus := GetHealthStatus(tc.obj, tc.checks)

			assertHealth(t, healthStatus, nil, tc.expectedStatus)
			if healthStatus.Message != tc.expectedMessage {
				t.Errorf("Expected message %q, got %q", tc.expectedMessage, healthStatus.Message)
			}
		})
	}
}

func TestGetHealthStatus_CustomResourceWithoutCheckHasNoHealth(t *testing.T) {
	obj := certificate("cert-manager.io/v1", "False", "Issuing certificate")

	for name, checks := range map[string]*LuaChecks{
		"nil checks": nil,
		"check for another group": mustLuaChecks(t, LuaCheck{
			Name: "other", Group: "example.com", Kind: "Certificate", Script: luaReturning("Degraded"),
		}),
		"check for another kind": mustLuaChecks(t, LuaCheck{
			Name: "other", Group: "cert-manager.io", Kind: "Issuer", Script: luaReturning("Degraded"),
		}),
		"check for another version": mustLuaChecks(t, LuaCheck{
			Name: "other", Group: "cert-manager.io", Kind: "Certificate", Version: "v1beta1",
			Script: luaReturning("Degraded"),
		}),
	} {
		t.Run(name, func(t *testing.T) {
			if healthStatus := GetHealthStatus(obj, checks); healthStatus != nil {
				t.Errorf("Expected nil health status, got %s", healthStatus.Status)
			}
		})
	}
}

func TestGetHealthStatus_LuaCheckVersionMatching(t *testing.T) {
	anyVersion := LuaCheck{
		Name: "any", Group: "cert-manager.io", Kind: "Certificate", Script: luaReturning("Suspended"),
	}
	v1Only := LuaCheck{
		Name: "v1", Group: "cert-manager.io", Kind: "Certificate", Version: "v1", Script: luaReturning("Healthy"),
	}
	v1beta1Only := LuaCheck{
		Name: "v1beta1", Group: "cert-manager.io", Kind: "Certificate", Version: "v1beta1",
		Script: luaReturning("Degraded"),
	}

	tests := []struct {
		name           string
		checks         []LuaCheck
		apiVersion     string
		expectedStatus health.HealthStatusCode
	}{
		{
			name:           "version-less check matches v1",
			checks:         []LuaCheck{anyVersion},
			apiVersion:     "cert-manager.io/v1",
			expectedStatus: health.HealthStatusSuspended,
		},
		{
			name:           "version-less check matches v1beta1",
			checks:         []LuaCheck{anyVersion},
			apiVersion:     "cert-manager.io/v1beta1",
			expectedStatus: health.HealthStatusSuspended,
		},
		{
			name:           "version-specific check beats version-less check",
			checks:         []LuaCheck{anyVersion, v1Only},
			apiVersion:     "cert-manager.io/v1",
			expectedStatus: health.HealthStatusHealthy,
		},
		{
			name:           "version-specific check beats version-less check regardless of order",
			checks:         []LuaCheck{v1Only, anyVersion},
			apiVersion:     "cert-manager.io/v1",
			expectedStatus: health.HealthStatusHealthy,
		},
		{
			name:           "check for another version falls back to version-less check",
			checks:         []LuaCheck{v1beta1Only, anyVersion},
			apiVersion:     "cert-manager.io/v1",
			expectedStatus: health.HealthStatusSuspended,
		},
		{
			name:           "each version uses its own check",
			checks:         []LuaCheck{v1Only, v1beta1Only},
			apiVersion:     "cert-manager.io/v1beta1",
			expectedStatus: health.HealthStatusDegraded,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checks := mustLuaChecks(t, tc.checks...)

			healthStatus := GetHealthStatus(certificate(tc.apiVersion, "", ""), checks)

			assertHealth(t, healthStatus, nil, tc.expectedStatus)
		})
	}
}

func TestGetHealthStatus_LuaCheckOverridesCompiledInCheck(t *testing.T) {
	obj := pathToUnstructured(t, "./testdata/deployment-healthy.yaml")
	checks := mustLuaChecks(t, LuaCheck{
		Name: "deployment", Group: "apps", Kind: "Deployment", Script: luaReturning("Degraded"),
	})

	assertHealth(t, GetHealthStatus(obj, nil), nil, health.HealthStatusHealthy)

	healthStatus := GetHealthStatus(obj, checks)

	assertHealth(t, healthStatus, nil, health.HealthStatusDegraded)
	if healthStatus.Message != "from Degraded check" {
		t.Errorf("Expected the Lua check's message, got %q", healthStatus.Message)
	}
}

func TestGetHealthStatus_LuaCheckReturningNothingDefersToOtherChecks(t *testing.T) {
	obj := pathToUnstructured(t, "./testdata/deployment-healthy.yaml")
	checks := mustLuaChecks(t, LuaCheck{Name: "deployment", Group: "apps", Kind: "Deployment", Script: "return nil"})

	assertHealth(t, GetHealthStatus(obj, checks), nil, health.HealthStatusHealthy)
}

func TestGetHealthStatus_LuaCheckFailuresAreUnknown(t *testing.T) {
	tests := []struct {
		name            string
		script          string
		expectedMessage string
	}{
		{
			name:            "runtime error",
			script:          `error("certificate exploded")`,
			expectedMessage: "certificate exploded",
		},
		{
			name:            "indexing a missing field",
			script:          `return {status = obj.status.missing.field}`,
			expectedMessage: "attempt to index a non-table object",
		},
		{
			name:            "syntax error",
			script:          `return {status = `,
			expectedMessage: "syntax error",
		},
		{
			name:            "invalid status",
			script:          `return {status = "Fine"}`,
			expectedMessage: "invalid health status",
		},
		{
			name:            "not a table",
			script:          `return "Healthy"`,
			expectedMessage: "expect table output from Lua script",
		},
		{
			name:            "standard libraries are disabled",
			script:          `return {status = "Healthy", message = string.upper("ok")}`,
			expectedMessage: "string",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checks := mustLuaChecks(t, LuaCheck{
				Name: "certificate", Group: "cert-manager.io", Kind: "Certificate", Script: tc.script,
			})

			healthStatus := GetHealthStatus(certificate("cert-manager.io/v1", "True", "ok"), checks)

			assertHealth(t, healthStatus, nil, health.HealthStatusUnknown)
			if !strings.Contains(healthStatus.Message, tc.expectedMessage) {
				t.Errorf("Expected message containing %q, got %q", tc.expectedMessage, healthStatus.Message)
			}
		})
	}
}

func TestNewLuaChecks_NameTieBreakIsDeterministic(t *testing.T) {
	first := LuaCheck{Name: "a-check", Group: "cert-manager.io", Kind: "Certificate", Script: luaReturning("Healthy")}
	second := LuaCheck{Name: "b-check", Group: "cert-manager.io", Kind: "Certificate", Script: luaReturning("Degraded")}
	third := LuaCheck{Name: "c-check", Group: "cert-manager.io", Kind: "Certificate", Script: luaReturning("Missing")}
	gvk := schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}

	for name, order := range map[string][]LuaCheck{
		"sorted":   {first, second, third},
		"reversed": {third, second, first},
		"mixed":    {second, first, third},
	} {
		t.Run(name, func(t *testing.T) {
			checks, ignored := NewLuaChecks(order)

			script, found := checks.Script(gvk)
			if !found || script != first.Script {
				t.Errorf("Expected the script of %q, got %q (found: %v)", first.Name, script, found)
			}

			ignoredNames := map[string]bool{}
			for _, check := range ignored {
				ignoredNames[check.Name] = true
			}
			if len(ignored) != 2 || !ignoredNames[second.Name] || !ignoredNames[third.Name] {
				t.Errorf("Expected %q and %q to be ignored, got %v", second.Name, third.Name, ignored)
			}
		})
	}
}

func TestNewLuaChecks_NoChecksIsNil(t *testing.T) {
	checks, ignored := NewLuaChecks(nil)

	if checks != nil || ignored != nil {
		t.Errorf("Expected nil checks and nil ignored, got %v and %v", checks, ignored)
	}
	if _, found := checks.Script(schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}); found {
		t.Error("Expected nil checks to hold no script")
	}
}

func TestLuaChecks_ScriptDoesNotAllocate(t *testing.T) {
	checks := mustLuaChecks(t,
		LuaCheck{Name: "any", Group: "cert-manager.io", Kind: "Certificate", Script: luaReturning("Healthy")},
		LuaCheck{
			Name: "v1", Group: "cert-manager.io", Kind: "Certificate", Version: "v1",
			Script: luaReturning("Healthy"),
		},
	)
	gvk := schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1beta1", Kind: "Certificate"}

	allocs := testing.AllocsPerRun(100, func() {
		if _, found := checks.Script(gvk); !found {
			t.Fatal("Expected a script")
		}
	})
	if allocs != 0 {
		t.Errorf("Expected no allocations, got %v", allocs)
	}
}
