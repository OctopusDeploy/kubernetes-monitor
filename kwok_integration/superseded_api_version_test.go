package kwok_integration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
)

const (
	widgetGroup             = "integration.kubernetes-monitor.test"
	widgetKind              = "Widget"
	widgetSupersededVersion = "v1beta1"
	widgetPreferredVersion  = "v1"
)

var (
	crdGVR = schema.GroupVersionResource{
		Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
	}
	widgetCRDName = "widgets." + widgetGroup
)

func widgetGVR(version string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: widgetGroup, Version: version, Resource: "widgets"}
}

// newWidgetCRD serves two versions, so the cluster prefers and stores the newer one while still accepting
// manifests written against the older one.
func newWidgetCRD() *unstructured.Unstructured {
	version := func(name string, storage bool) map[string]interface{} {
		return map[string]interface{}{
			"name":    name,
			"served":  true,
			"storage": storage,
			"schema": map[string]interface{}{
				"openAPIV3Schema": map[string]interface{}{
					"type":                                 "object",
					"x-kubernetes-preserve-unknown-fields": true,
				},
			},
		}
	}

	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": crdGVR.GroupVersion().String(),
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]interface{}{"name": widgetCRDName},
		"spec": map[string]interface{}{
			"group": widgetGroup,
			"scope": "Namespaced",
			"names": map[string]interface{}{
				"kind":     widgetKind,
				"listKind": widgetKind + "List",
				"plural":   "widgets",
				"singular": "widget",
			},
			"versions": []interface{}{
				version(widgetSupersededVersion, false),
				version(widgetPreferredVersion, true),
			},
		},
	}}
}

func newWidget(version string, namespace string, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": widgetGVR(version).GroupVersion().String(),
		"kind":       widgetKind,
		"metadata":   map[string]interface{}{"name": name, "namespace": namespace},
		"spec":       map[string]interface{}{"size": "large"},
	}}
}

// waitForWidgetDiscovery waits for both versions, because the API server publishes a new type a moment after
// accepting its CRD and the monitor reads discovery as soon as it connects.
func waitForWidgetDiscovery(t *testing.T, cfg *envconf.Config) {
	t.Helper()
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg.Client().RESTConfig())
	require.NoError(t, err)

	err = wait.For(func(context.Context) (bool, error) {
		for _, version := range []string{widgetSupersededVersion, widgetPreferredVersion} {
			resources, err := discoveryClient.ServerResourcesForGroupVersion(widgetGVR(version).GroupVersion().String())
			if err != nil || len(resources.APIResources) == 0 {
				return false, nil
			}
		}
		return true, nil
	}, wait.WithTimeout(time.Minute), wait.WithImmediate())
	require.NoError(t, err, "timed out waiting for the Widget CRD to be served")
}

func TestSupersededAPIVersion(t *testing.T) {
	const widgetName = "superseded-widget"

	feature := features.New("Resource deployed with a superseded API version").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)

			_, err = dynamicClient.Resource(crdGVR).Create(ctx, newWidgetCRD(), metav1.CreateOptions{})
			require.NoError(t, err)
			waitForWidgetDiscovery(t, cfg)

			deployed := newWidget(widgetSupersededVersion, cfg.Namespace(), widgetName)
			_, err = dynamicClient.Resource(widgetGVR(widgetSupersededVersion)).
				Namespace(cfg.Namespace()).
				Create(ctx, deployed, metav1.CreateOptions{})
			require.NoError(t, err)

			// Server sends desired resources without knowing whether their type is namespaced.
			desiredResource := cluster.NewDesiredResourceBuilder().
				WithName(widgetName).
				WithNamespace(cfg.Namespace()).
				WithKind(widgetKind).
				WithApiVersion(deployed.GetAPIVersion()).
				WithManifest(deployed).
				WithUnresolvedNamespace().
				Build()

			testCluster := createTestCluster(t, cfg)
			require.NoError(t, testCluster.ReplaceDesiredResources(
				ctx, testApplicationInstanceId, desiredResourceMap(&desiredResource), testHashSalt,
			))

			return context.WithValue(ctx, testContextKey("testCluster"), testCluster)
		}).
		Assess("is monitored as the version the cluster prefers", func(
			ctx context.Context, t *testing.T, cfg *envconf.Config,
		) context.Context {
			testCluster := ctx.Value(testContextKey("testCluster")).(*testTarget)
			applicationInstanceUpdates := testCluster.sweep(ctx)
			require.Len(t, applicationInstanceUpdates, 1)
			update := applicationInstanceUpdates[0]

			assert.Empty(t, update.UnknownMonitoredResources)
			assert.Empty(t, update.MissingMonitoredResources)
			require.Len(t, update.PresentMonitoredResources, 1)

			widget := update.PresentMonitoredResources[0]
			assert.Equal(t, widgetName, widget.Name)
			assert.Equal(t, cfg.Namespace(), widget.Namespace)
			assert.Equal(t, widgetPreferredVersion, widget.GroupVersionKind.Version)
			assert.Equal(t, cluster.SyncStatusOutOfSync, widget.SyncStatus.Status,
				"the cluster holding a different version to the one deployed is reported as a difference")

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)
			require.NoError(t, dynamicClient.Resource(crdGVR).Delete(ctx, widgetCRDName, metav1.DeleteOptions{}))
			return ctx
		}).
		Feature()

	testenv.Test(t, feature)
}
