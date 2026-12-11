package cluster

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	engineHealth "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/octopusdeploy/kubernetes-monitor/internal/crypto"
)

var certificateGVK = schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Certificate"}

func luaReturning(status string) string {
	return `return {status = "` + status + `", message = "from ` + status + ` check"}`
}

func resourceHealthCheck(name, resourceVersion, group, kind, lua string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "monitor.octopus.com/v1alpha1",
		"kind":       "ResourceHealthCheck",
		"metadata":   map[string]any{"name": name, "resourceVersion": resourceVersion},
		"spec":       map[string]any{"group": group, "kind": kind, "lua": lua},
	}}
}

func newFakeHealthChecksClient(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{resourceHealthChecksGVR: "ResourceHealthCheckList"},
		objects...,
	)
}

// failListWith makes every list fail with err until the returned func is called.
func failListWith(client *dynamicfake.FakeDynamicClient, err error) (stop func()) {
	failing := true
	client.PrependReactor(
		"list",
		resourceHealthChecksGVR.Resource,
		func(clienttesting.Action) (bool, runtime.Object, error) {
			return failing, nil, err
		},
	)
	return func() { failing = false }
}

func assertLuaStatus(
	t *testing.T, checks *resourceHealthChecks, gvk schema.GroupVersionKind, expected engineHealth.HealthStatusCode,
) {
	t.Helper()
	script, found := checks.current().Script(gvk)
	if expected == "" {
		if found {
			t.Errorf("expected no check for %s, got script %q", gvk, script)
		}
		return
	}
	if !found {
		t.Fatalf("expected a check for %s, found none", gvk)
	}
	if expectedScript := luaReturning(string(expected)); script != expectedScript {
		t.Errorf("expected script %q for %s, got %q", expectedScript, gvk, script)
	}
}

func TestResourceHealthChecks_UnavailableAddOnMeansNoChecks(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{
			name: "CRD not installed",
			err:  apierrors.NewNotFound(resourceHealthChecksGVR.GroupResource(), ""),
		},
		{
			name: "no RBAC",
			err:  apierrors.NewForbidden(resourceHealthChecksGVR.GroupResource(), "", errors.New("denied")),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeHealthChecksClient(
				resourceHealthCheck("certificate", "1", "cert-manager.io", "Certificate", luaReturning("Healthy")),
			)
			checks := newResourceHealthChecks(discardLogger(), client)
			checks.refresh(t.Context())
			assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)

			stopFailing := failListWith(client, tc.err)
			checks.refresh(t.Context())

			if current := checks.current(); current != nil {
				t.Errorf("expected no checks, got %v", current)
			}

			stopFailing()
			checks.refresh(t.Context())
			assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
		})
	}
}

func TestResourceHealthChecks_NoDynamicClientMeansNoChecks(t *testing.T) {
	checks := newResourceHealthChecks(discardLogger(), nil)

	checks.refresh(t.Context())

	if current := checks.current(); current != nil {
		t.Errorf("expected no checks, got %v", current)
	}
}

func TestResourceHealthChecks_RefreshPicksUpAddUpdateRemove(t *testing.T) {
	ctx := t.Context()
	issuerGVK := schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Issuer"}
	client := newFakeHealthChecksClient(
		resourceHealthCheck("certificate", "1", "cert-manager.io", "Certificate", luaReturning("Healthy")),
	)
	resources := client.Resource(resourceHealthChecksGVR)
	checks := newResourceHealthChecks(discardLogger(), client)

	checks.refresh(ctx)
	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
	assertLuaStatus(t, checks, issuerGVK, "")

	// Add
	added := resourceHealthCheck("issuer", "2", "cert-manager.io", "Issuer", luaReturning("Progressing"))
	if _, err := resources.Create(ctx, added, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create: %v", err)
	}
	assertLuaStatus(t, checks, issuerGVK, "") // not until the next refresh
	checks.refresh(ctx)
	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
	assertLuaStatus(t, checks, issuerGVK, engineHealth.HealthStatusProgressing)

	// Update
	updated := resourceHealthCheck("certificate", "3", "cert-manager.io", "Certificate", luaReturning("Degraded"))
	if _, err := resources.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update: %v", err)
	}
	checks.refresh(ctx)
	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusDegraded)
	assertLuaStatus(t, checks, issuerGVK, engineHealth.HealthStatusProgressing)

	// Remove
	if err := resources.Delete(ctx, "certificate", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	checks.refresh(ctx)
	assertLuaStatus(t, checks, certificateGVK, "")
	assertLuaStatus(t, checks, issuerGVK, engineHealth.HealthStatusProgressing)

	if err := resources.Delete(ctx, "issuer", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	checks.refresh(ctx)
	if current := checks.current(); current != nil {
		t.Errorf("expected no checks, got %v", current)
	}
}

func TestResourceHealthChecks_TransientErrorKeepsPreviousChecks(t *testing.T) {
	client := newFakeHealthChecksClient(
		resourceHealthCheck("certificate", "1", "cert-manager.io", "Certificate", luaReturning("Healthy")),
	)
	checks := newResourceHealthChecks(discardLogger(), client)
	checks.refresh(t.Context())
	before := checks.current()

	failListWith(client, apierrors.NewServiceUnavailable("apiserver is restarting"))
	checks.refresh(t.Context())

	if checks.current() != before {
		t.Error("expected the previously loaded checks to be kept")
	}
	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
}

func TestResourceHealthChecks_InvalidItemIsSkipped(t *testing.T) {
	wronglyTyped := resourceHealthCheck("wrongly-typed", "4", "example.com", "Widget", "")
	wronglyTyped.Object["spec"].(map[string]any)["lua"] = int64(1)
	client := newFakeHealthChecksClient(
		resourceHealthCheck("no-kind", "1", "cert-manager.io", "", luaReturning("Degraded")),
		resourceHealthCheck("no-lua", "2", "cert-manager.io", "Issuer", ""),
		resourceHealthCheck("valid", "3", "cert-manager.io", "Certificate", luaReturning("Healthy")),
		wronglyTyped,
	)
	var logs bytes.Buffer
	checks := newResourceHealthChecks(slog.New(slog.NewTextHandler(&logs, nil)), client)

	checks.refresh(t.Context())

	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
	assertLuaStatus(t, checks, schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1", Kind: "Issuer"}, "")
	assertLuaStatus(t, checks, schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}, "")
	for _, name := range []string{"no-kind", "no-lua", "wrongly-typed"} {
		if !strings.Contains(logs.String(), "name="+name) {
			t.Errorf("expected a warning naming %q, got logs:\n%s", name, logs.String())
		}
	}
}

func TestResourceHealthChecks_DuplicateChecksAreIgnoredByName(t *testing.T) {
	client := newFakeHealthChecksClient(
		resourceHealthCheck("b-certificate", "1", "cert-manager.io", "Certificate", luaReturning("Degraded")),
		resourceHealthCheck("a-certificate", "2", "cert-manager.io", "Certificate", luaReturning("Healthy")),
	)
	var logs bytes.Buffer
	checks := newResourceHealthChecks(slog.New(slog.NewTextHandler(&logs, nil)), client)

	checks.refresh(t.Context())

	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
	if !strings.Contains(logs.String(), "name=b-certificate") {
		t.Errorf("expected a warning naming the ignored check, got logs:\n%s", logs.String())
	}
}

func TestResourceHealthChecks_LogsOnlyWhenSomethingChanges(t *testing.T) {
	ctx := t.Context()
	client := newFakeHealthChecksClient(
		resourceHealthCheck("no-lua", "1", "cert-manager.io", "Issuer", ""),
		resourceHealthCheck("valid", "2", "cert-manager.io", "Certificate", luaReturning("Healthy")),
	)
	var logs bytes.Buffer
	checks := newResourceHealthChecks(slog.New(slog.NewTextHandler(&logs, nil)), client)

	assertLogged := func(step string, expected bool) {
		t.Helper()
		if logged := logs.Len() > 0; logged != expected {
			t.Errorf("%s: expected logging %v, got logs:\n%s", step, expected, logs.String())
		}
		logs.Reset()
	}

	checks.refresh(ctx)
	assertLogged("first load", true)
	loaded := checks.current()

	checks.refresh(ctx)
	assertLogged("unchanged list", false)
	if checks.current() != loaded {
		t.Error("expected an unchanged list not to rebuild the checks")
	}

	stopFailing := failListWith(client, apierrors.NewNotFound(resourceHealthChecksGVR.GroupResource(), ""))
	checks.refresh(ctx)
	assertLogged("add-on removed", true)

	checks.refresh(ctx)
	assertLogged("add-on still removed", false)

	stopFailing()
	checks.refresh(ctx)
	assertLogged("add-on installed again", true)
	assertLuaStatus(t, checks, certificateGVK, engineHealth.HealthStatusHealthy)
}

func TestNewPresentMonitoredResource_ReportsLuaCheckStatus(t *testing.T) {
	desiredResource := NewDesiredResourceBuilder().WithNamespace("default").Build()
	liveResource, liveManifest := liveResourceFor(&desiredResource)
	gvk := liveManifest.GroupVersionKind()

	client := newFakeHealthChecksClient(
		resourceHealthCheck("desired", "1", gvk.Group, gvk.Kind, luaReturning("Suspended")),
	)
	shared := newTestSharedCluster(t, ClusterConnection{
		Cache:         mockCacheWithAPIResources(nil, nil),
		DynamicClient: client,
	})
	shared.healthChecks.refresh(t.Context())

	resource, err := NewPresentMonitoredResource(
		testClusterId,
		liveResource,
		liveManifest,
		&desiredResource,
		shared.healthChecks.current(),
		crypto.HashSalt("salt"),
	)
	if err != nil {
		t.Fatalf("NewPresentMonitoredResource: %v", err)
	}

	if resource.Status == nil || resource.Status.Status != engineHealth.HealthStatusSuspended {
		t.Fatalf("expected the Lua check's Suspended status, got %v", resource.Status)
	}
	if resource.Status.Message != "from Suspended check" {
		t.Errorf("expected the Lua check's message, got %q", resource.Status.Message)
	}
}
