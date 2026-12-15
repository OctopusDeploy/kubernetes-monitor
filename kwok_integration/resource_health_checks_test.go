package kwok_integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/yaml"

	engineHealth "github.com/argoproj/argo-cd/gitops-engine/v3/pkg/health"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
)

// The add-on is installed from the files users apply, so the definition and its example are tested as shipped.
const resourceHealthChecksAddOn = "../addons/resource-health-checks"

var (
	resourceHealthChecksDefinitions = schema.GroupVersionResource{
		Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions",
	}
	resourceHealthChecks = schema.GroupVersionResource{
		Group: "monitor.octopus.com", Version: "v1alpha1", Resource: "resourcehealthchecks",
	}
)

func readManifest(t *testing.T, path ...string) *unstructured.Unstructured {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(path...))
	require.NoError(t, err)

	manifest := &unstructured.Unstructured{}
	require.NoError(t, yaml.Unmarshal(content, &manifest.Object))
	return manifest
}

func TestResourceHealthChecks(t *testing.T) {
	const configMapName = "health-checked"

	feature := features.New("Resource health checks add-on").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)

			definition := readManifest(t, resourceHealthChecksAddOn, "crd.yaml")
			_, err = dynamicClient.Resource(resourceHealthChecksDefinitions).
				Create(ctx, definition, metav1.CreateOptions{})
			require.NoError(t, err)

			// The API server serves a new type a moment after accepting its definition.
			err = wait.For(func(ctx context.Context) (bool, error) {
				_, listErr := dynamicClient.Resource(resourceHealthChecks).List(ctx, metav1.ListOptions{})
				return listErr == nil, nil
			}, wait.WithTimeout(time.Minute), wait.WithImmediate())
			require.NoError(t, err, "timed out waiting for the ResourceHealthCheck definition to be served")

			example := readManifest(t, resourceHealthChecksAddOn, "examples", "cert-manager-certificate.yaml")
			_, err = dynamicClient.Resource(resourceHealthChecks).Create(ctx, example, metav1.CreateOptions{})
			require.NoError(t, err)

			// ConfigMaps have no health of their own, so any status reported for one came from the check.
			// Leaving the group out relies on the definition defaulting it to the core group.
			check := &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": resourceHealthChecks.GroupVersion().String(),
				"kind":       "ResourceHealthCheck",
				"metadata":   map[string]interface{}{"name": "config-map-state"},
				"spec": map[string]interface{}{
					"kind": "ConfigMap",
					"lua": `
if obj.data ~= nil and obj.data.state == "broken" then
  return {status = "Degraded", message = "state is broken"}
end
return {status = "Healthy"}
`,
				},
			}}
			_, err = dynamicClient.Resource(resourceHealthChecks).Create(ctx, check, metav1.CreateOptions{})
			require.NoError(t, err)

			configMap := corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: configMapName, Namespace: cfg.Namespace()},
				Data:       map[string]string{"state": "broken"},
			}
			require.NoError(t, cfg.Client().Resources().Create(ctx, &configMap))

			desiredResource := cluster.NewDesiredResourceBuilder().
				WithName(configMapName).
				WithNamespace(cfg.Namespace()).
				WithKind("ConfigMap").
				WithApiVersion("v1").
				WithManifest(&unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "v1",
					"kind":       "ConfigMap",
					"metadata":   map[string]interface{}{"name": configMapName, "namespace": cfg.Namespace()},
					"data":       map[string]interface{}{"state": "broken"},
				}}).
				Build()

			testCluster := createTestCluster(t, cfg)
			require.NoError(t, testCluster.ReplaceDesiredResources(
				ctx, testApplicationInstanceId, desiredResourceMap(&desiredResource), testHashSalt,
			))

			return context.WithValue(ctx, testContextKey("testCluster"), testCluster)
		}).
		Assess("reports the health the check works out", func(
			ctx context.Context, t *testing.T, cfg *envconf.Config,
		) context.Context {
			testCluster := ctx.Value(testContextKey("testCluster")).(*testTarget)
			applicationInstanceUpdates := testCluster.sweep(ctx)
			require.Len(t, applicationInstanceUpdates, 1)
			require.Len(t, applicationInstanceUpdates[0].PresentMonitoredResources, 1)

			configMap := applicationInstanceUpdates[0].PresentMonitoredResources[0]
			require.NotNil(t, configMap.Status)
			assert.Equal(t, engineHealth.HealthStatusDegraded, configMap.Status.Status)
			assert.Equal(t, "state is broken", configMap.Status.Message)

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			// The checks apply to the whole cluster, which every test in this package shares.
			dynamicClient, err := dynamic.NewForConfig(cfg.Client().RESTConfig())
			require.NoError(t, err)
			require.NoError(t, dynamicClient.Resource(resourceHealthChecksDefinitions).
				Delete(ctx, "resourcehealthchecks.monitor.octopus.com", metav1.DeleteOptions{}))
			return ctx
		}).
		Feature()

	testenv.Test(t, feature)
}
