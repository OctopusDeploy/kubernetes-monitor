package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube/kubetest"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakediscovery "k8s.io/client-go/discovery/fake"
	testcore "k8s.io/client-go/testing"

	"github.com/octopusdeploy/kubernetes-monitor/internal/kubernetes"
)

// preferredResourcesDiscovery answers ServerPreferredResources the way an API server does: each type appears
// once, under the version the cluster prefers. The fake it wraps always answers with nothing.
type preferredResourcesDiscovery struct {
	MockCachedDiscoveryClient
	preferred []*metav1.APIResourceList
}

func (d *preferredResourcesDiscovery) ServerPreferredResources() ([]*metav1.APIResourceList, error) {
	return d.preferred, nil
}

// A manifest can be written against a version of a type that the cluster still accepts but no longer prefers.
// The cluster stores, lists and discovers the type under its preferred version only, so the resource has to
// be found by group and kind.
func TestGetMonitoredResources_ManifestVersionSupersededInCluster(t *testing.T) {
	const (
		namespace = "default"
		name      = "app"
	)

	tests := []struct {
		name            string
		clusterResource schema.GroupVersionResource
		kind            string
		deployedVersion string
		deployedSpec    map[string]interface{}
		liveSpec        map[string]interface{}
	}{
		{
			name: "custom resource",
			clusterResource: schema.GroupVersionResource{
				Group: "networking.istio.io", Version: "v1", Resource: "virtualservices",
			},
			kind:            "VirtualService",
			deployedVersion: "v1beta1",
			deployedSpec:    map[string]interface{}{"hosts": []interface{}{"app.example.com"}},
			liveSpec:        map[string]interface{}{"hosts": []interface{}{"app.example.com"}},
		},
		{
			name: "built-in resource",
			clusterResource: schema.GroupVersionResource{
				Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers",
			},
			kind:            "HorizontalPodAutoscaler",
			deployedVersion: "v1",
			deployedSpec: map[string]interface{}{
				"maxReplicas":                    int64(3),
				"targetCPUUtilizationPercentage": int64(80),
			},
			liveSpec: map[string]interface{}{
				"maxReplicas": int64(3),
				"metrics": []interface{}{map[string]interface{}{
					"type": "Resource",
					"resource": map[string]interface{}{
						"name":   "cpu",
						"target": map[string]interface{}{"type": "Utilization", "averageUtilization": int64(80)},
					},
				}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := kubernetes.NewUnstructuredBuilder().
				WithUID(types.UID(uuid.NewString())).
				WithAPIVersion(tt.clusterResource.GroupVersion().String()).WithKind(tt.kind).
				WithNamespace(namespace).WithName(name).
				WithSpec(tt.liveSpec).
				Build()
			live.SetResourceVersion("1")

			deployedAPIVersion := schema.GroupVersion{
				Group: tt.clusterResource.Group, Version: tt.deployedVersion,
			}.String()
			desired := NewDesiredResourceBuilder().
				WithKind(tt.kind).WithApiVersion(deployedAPIVersion).
				WithNamespace(namespace).WithName(name).
				WithManifest(
					kubernetes.NewUnstructuredBuilder().
						WithAPIVersion(deployedAPIVersion).WithKind(tt.kind).
						WithNamespace(namespace).WithName(name).
						WithSpec(tt.deployedSpec).
						Build(),
				).
				WithUnresolvedNamespace().
				Build()

			dynamicClient := fake.NewSimpleDynamicClientWithCustomListKinds(
				runtime.NewScheme(),
				map[schema.GroupVersionResource]string{tt.clusterResource: tt.kind + "List"},
				live,
			)
			// Stamp a resourceVersion on list responses — gitops-engine rejects empty RVs.
			base := dynamicClient.ReactionChain[0]
			dynamicClient.PrependReactor("list", "*", func(action testcore.Action) (bool, runtime.Object, error) {
				handled, ret, err := base.React(action)
				if err != nil || !handled {
					return handled, ret, err
				}
				ret.(metav1.ListInterface).SetResourceVersion("1")
				return handled, ret, err
			})

			// kubectl can't convert a custom resource between versions, and the cache falls back to asking
			// the API server for the resource in the manifest's version when it fails to.
			var liveGets atomic.Int32
			kubectl := (&kubetest.MockKubectlCmd{
				DynamicClient: dynamicClient,
				APIResources: []kube.APIResourceInfo{{
					GroupKind:            schema.GroupKind{Group: tt.clusterResource.Group, Kind: tt.kind},
					GroupVersionResource: tt.clusterResource,
					Meta:                 metav1.APIResource{Namespaced: true},
				}},
			}).WithConvertToVersionFunc(
				func(obj *unstructured.Unstructured, _, version string) (*unstructured.Unstructured, error) {
					if obj.GroupVersionKind().Version != version {
						return nil, errors.New("no conversion between versions")
					}
					return obj, nil
				},
			).WithGetResourceFunc(
				func(
					context.Context, *rest.Config, schema.GroupVersionKind, string, string,
				) (*unstructured.Unstructured, error) {
					liveGets.Add(1)
					return nil, apierrors.NewNotFound(tt.clusterResource.GroupResource(), name)
				},
			)

			interests := newResourceInterests(t.Context(), discardLogger())
			clusterCache := cache.NewClusterCache(
				&rest.Config{Host: "https://test"},
				cache.SetKubectl(kubectl),
				cache.SetPopulateResourceInfoHandler(interests.populateResourceInfo),
			)
			t.Cleanup(func() { clusterCache.Invalidate() })

			shared := ClusterConnection{
				Cache:         clusterCache,
				DynamicClient: dynamicClient,
				Discovery: &preferredResourcesDiscovery{
					MockCachedDiscoveryClient: MockCachedDiscoveryClient{
						&fakediscovery.FakeDiscovery{Fake: &testcore.Fake{}},
					},
					preferred: []*metav1.APIResourceList{{
						GroupVersion: tt.clusterResource.GroupVersion().String(),
						APIResources: []metav1.APIResource{
							{Name: tt.clusterResource.Resource, Namespaced: true, Kind: tt.kind},
						},
					}},
				},
			}.sharedCluster(discardLogger(), interests)

			changes, err := newClusterState(testClusterId, discardLogger(), shared).replaceDesiredResources(
				t.Context(),
				"application-instance",
				map[kube.ResourceKey]*DesiredResource{desired.ResourceKey(): &desired},
				"salt",
			)
			require.NoError(t, err)

			assert.Empty(t, changes.UnknownMonitoredResources)
			assert.Empty(t, changes.MissingMonitoredResources)
			require.Len(t, changes.PresentMonitoredResources, 1)

			present := changes.PresentMonitoredResources[0]
			assert.Equal(t, desired.Id, present.DesiredResourceId)
			assert.Equal(t, live.GetUID(), present.ResourceId)
			assert.Equal(t, tt.clusterResource.Version, present.GroupVersionKind.Version,
				"the resource is reported as the cluster holds it")
			assert.Equal(t, SyncStatusOutOfSync, present.SyncStatus.Status,
				"the cluster holding a different version to the one deployed is a difference worth reporting")
			assert.Contains(t, present.SyncStatus.JsonPatch, `"/apiVersion"`)
			assert.Zero(t, liveGets.Load(),
				"the cached resource is enough, so the API server shouldn't be asked for another version of it")
		})
	}
}
