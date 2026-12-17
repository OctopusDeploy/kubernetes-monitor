package cluster

import (
	"context"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache/mocks"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fakediscovery "k8s.io/client-go/discovery/fake"
	testcore "k8s.io/client-go/testing"

	"github.com/octopusdeploy/kubernetes-monitor/internal/kubernetes"
)

func newDeploymentDesired(id DesiredResourceId, name string) DesiredResource {
	return NewDesiredResourceBuilder().
		WithId(id).
		WithName(name).
		WithNamespace("default").
		WithKind("Deployment").
		WithApiVersion("apps/v1").
		WithManifest(
			kubernetes.NewUnstructuredBuilder().
				WithAPIVersion("apps/v1").
				WithKind("Deployment").
				WithName(name).
				WithNamespace("default").
				Build(),
		).
		Build()
}

// The cache holds a newly desired resource without its manifest until it next lists it, and can go on holding
// one the cluster has since deleted. Fetching tells the two apart.
func TestGetMonitoredResources_CachedWithoutManifest_IsFetchedToConfirmItExists(t *testing.T) {
	deployments := schema.GroupKind{Group: "apps", Kind: "Deployment"}
	live := newDeploymentDesired("live-id", "live")
	deleted := newDeploymentDesired("deleted-id", "deleted")

	mockCache := &mocks.ClusterCache{}
	mockCache.On("GetClusterInfo").Return(cache.ClusterInfo{})
	mockCache.On("GetAPIResources").Return([]kube.APIResourceInfo{{GroupKind: deployments}})
	mockCache.On("IsNamespaced", deployments).Return(true, nil)
	holdResources(mockCache,
		testResource(kube.GetResourceKey(live.Manifest), "apps/v1", nil),
		testResource(kube.GetResourceKey(deleted.Manifest), "apps/v1", nil),
	)

	shared := newTestSharedCluster(t, ClusterConnection{
		Cache:         mockCache,
		DynamicClient: fake.NewSimpleDynamicClient(scheme.Scheme, live.Manifest),
		Discovery: &MockCachedDiscoveryClient{&fakediscovery.FakeDiscovery{
			Fake: &testcore.Fake{Resources: []*metav1.APIResourceList{{
				GroupVersion: "apps/v1",
				APIResources: []metav1.APIResource{{Name: "deployments", Namespaced: true, Kind: "Deployment"}},
			}}},
		}},
	})
	desired := map[kube.ResourceKey]*DesiredResource{
		live.ResourceKey():    &live,
		deleted.ResourceKey(): &deleted,
	}

	present, _, missing, _, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", true)
	require.NoError(t, err)

	require.Contains(t, present, live.Id, "a resource the cluster still has should be present")
	assert.NotNil(t, present[live.Id].Manifest, "the fetched manifest should be reported")
	assert.Contains(t, missing, deleted.Id, "a resource the cluster no longer has should be missing")
	assert.NotContains(t, present, deleted.Id)
}

// A sweep that is cancelled part way must not report resources it never got to fetch as missing.
func TestGetMonitoredResources_CachedWithoutManifest_FailsWhenCancelled(t *testing.T) {
	deployments := schema.GroupKind{Group: "apps", Kind: "Deployment"}
	desiredResource := newDeploymentDesired("id", "app")

	mockCache := &mocks.ClusterCache{}
	mockCache.On("GetClusterInfo").Return(cache.ClusterInfo{})
	mockCache.On("GetAPIResources").Return([]kube.APIResourceInfo{{GroupKind: deployments}})
	mockCache.On("IsNamespaced", deployments).Return(true, nil)
	holdResources(mockCache, testResource(kube.GetResourceKey(desiredResource.Manifest), "apps/v1", nil))

	shared := newTestSharedCluster(t, ClusterConnection{Cache: mockCache})
	desired := map[kube.ResourceKey]*DesiredResource{desiredResource.ResourceKey(): &desiredResource}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, _, _, err := shared.getMonitoredResources(ctx, testClusterId, desired, "salt", true)
	require.ErrorIs(t, err, context.Canceled)
}

// A desired resource that isn't looked up by key is still found when the cache holds its manifest and nothing
// owns it.
func TestGetMonitoredResources_DesiredButNotLookedUp_IsPresentWhenCachedUnowned(t *testing.T) {
	deployments := schema.GroupKind{Group: "apps", Kind: "Deployment"}
	desiredResource := newDeploymentDesired("id", "app")
	key := kube.GetResourceKey(desiredResource.Manifest)
	cached := testResource(key, "apps/v1", nil)
	cached.Resource = testUnstructured(key, "apps/v1", nil)
	// Without a manifest the desired resource isn't looked up by key.
	desiredResource.Manifest = nil

	mockCache := &mocks.ClusterCache{}
	mockCache.On("GetClusterInfo").Return(cache.ClusterInfo{})
	mockCache.On("GetAPIResources").Return([]kube.APIResourceInfo{{GroupKind: deployments}})
	holdResources(mockCache, cached)

	shared := newTestSharedCluster(t, ClusterConnection{Cache: mockCache})
	desired := map[kube.ResourceKey]*DesiredResource{desiredResource.ResourceKey(): &desiredResource}

	present, _, missing, _, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", true)
	require.NoError(t, err)
	assert.Contains(t, present, desiredResource.Id)
	assert.NotContains(t, missing, desiredResource.Id)
}
