package kwok_integration

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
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

	// The cluster still accepts autoscaling/v1, but prefers and stores autoscaling/v2.
	hpaSupersededVersion = "v1"
	hpaPreferredVersion  = "v2"
)

var (
	crdGVR = schema.GroupVersionResource{
		Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
	}
	widgetCRDName = "widgets." + widgetGroup
	hpaGVR        = schema.GroupVersionResource{
		Group: "autoscaling", Version: hpaSupersededVersion, Resource: "horizontalpodautoscalers",
	}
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

func newSupersededHPA(namespace string, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": hpaGVR.GroupVersion().String(),
		"kind":       "HorizontalPodAutoscaler",
		"metadata":   map[string]interface{}{"name": name, "namespace": namespace},
		"spec": map[string]interface{}{
			"maxReplicas":                    int64(3),
			"targetCPUUtilizationPercentage": int64(80),
			"scaleTargetRef": map[string]interface{}{
				"apiVersion": "apps/v1", "kind": "Deployment", "name": name,
			},
		},
	}}
}

// Server sends desired resources without knowing whether their type is namespaced.
func unresolvedDesiredResource(deployed *unstructured.Unstructured) *cluster.DesiredResource {
	desiredResource := cluster.NewDesiredResourceBuilder().
		WithName(deployed.GetName()).
		WithNamespace(deployed.GetNamespace()).
		WithKind(deployed.GetKind()).
		WithApiVersion(deployed.GetAPIVersion()).
		WithManifest(deployed).
		WithUnresolvedNamespace().
		Build()
	return &desiredResource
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

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// countRequests returns a copy of the config that counts the requests sent to paths under the prefix.
func countRequests(restConfig *rest.Config, pathPrefix string) (*rest.Config, *atomic.Int32) {
	count := &atomic.Int32{}
	counted := rest.CopyConfig(restConfig)
	counted.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(request *http.Request) (*http.Response, error) {
			if strings.HasPrefix(request.URL.Path, pathPrefix) {
				count.Add(1)
			}
			return next.RoundTrip(request)
		})
	})
	return counted, count
}

func TestSupersededAPIVersion(t *testing.T) {
	const (
		widgetName = "superseded-widget"
		hpaName    = "superseded-hpa"
	)
	var deployedWidget, deployedHPA *unstructured.Unstructured

	feature := features.New("Resources deployed with a superseded API version").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)

			_, err = dynamicClient.Resource(crdGVR).Create(ctx, newWidgetCRD(), metav1.CreateOptions{})
			require.NoError(t, err)
			waitForWidgetDiscovery(t, cfg)

			deployedWidget = newWidget(widgetSupersededVersion, cfg.Namespace(), widgetName)
			_, err = dynamicClient.Resource(widgetGVR(widgetSupersededVersion)).
				Namespace(cfg.Namespace()).
				Create(ctx, deployedWidget, metav1.CreateOptions{})
			require.NoError(t, err)

			deployedHPA = newSupersededHPA(cfg.Namespace(), hpaName)
			_, err = dynamicClient.Resource(hpaGVR).
				Namespace(cfg.Namespace()).
				Create(ctx, deployedHPA, metav1.CreateOptions{})
			require.NoError(t, err)

			return ctx
		}).
		// The monitor lives only as long as the assessment, so it has stopped watching before the teardown
		// deletes the CRD: the cluster cache panics on a CRD change that reaches it while it shuts down.
		Assess("are monitored as the version the cluster prefers", func(
			ctx context.Context, t *testing.T, cfg *envconf.Config,
		) context.Context {
			restConfig, supersededWidgetRequests := countRequests(
				cfg.Client().RESTConfig(),
				"/apis/"+widgetGVR(widgetSupersededVersion).GroupVersion().String()+"/",
			)
			clusters := createTestClusterListWithConfig(t, restConfig, cluster.NoOpUpdater{}, nil)
			testCluster := ensureTestTarget(t, clusters, "cluster-id")
			require.NoError(t, testCluster.ReplaceDesiredResources(
				ctx,
				testApplicationInstanceId,
				desiredResourceMap(unresolvedDesiredResource(deployedWidget), unresolvedDesiredResource(deployedHPA)),
				testHashSalt,
			))

			applicationInstanceUpdates := testCluster.sweep(ctx)
			require.Len(t, applicationInstanceUpdates, 1)
			update := applicationInstanceUpdates[0]

			assert.Empty(t, update.UnknownMonitoredResources)
			assert.Empty(t, update.MissingMonitoredResources)

			monitoredVersions := map[string]string{}
			for _, resource := range update.PresentMonitoredResources {
				monitoredVersions[resource.Name] = resource.GroupVersionKind.Version
				assert.Equal(t, cfg.Namespace(), resource.Namespace)
				assert.Equal(t, cluster.SyncStatusOutOfSync, resource.SyncStatus.Status,
					"the cluster holding a different version to the one deployed is reported as a difference")
				assert.Contains(t, resource.SyncStatus.JsonPatch, `"/apiVersion"`)
			}
			assert.Equal(t,
				map[string]string{widgetName: widgetPreferredVersion, hpaName: hpaPreferredVersion},
				monitoredVersions,
				"resources are reported as the cluster holds them")

			assert.Zero(t, supersededWidgetRequests.Load(),
				"the monitor already holds the resource as the cluster's version, so it shouldn't ask the API "+
					"server for it in the manifest's version on every rescan")

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)
			require.NoError(t, dynamicClient.Resource(hpaGVR).
				Namespace(cfg.Namespace()).
				Delete(ctx, hpaName, metav1.DeleteOptions{}))
			require.NoError(t, dynamicClient.Resource(crdGVR).Delete(ctx, widgetCRDName, metav1.DeleteOptions{}))
			return ctx
		}).
		Feature()

	testenv.Test(t, feature)
}
