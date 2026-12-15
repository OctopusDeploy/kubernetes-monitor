package cluster

import (
	"slices"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The cluster cache reports every version the cluster serves of a type, in an order that varies between
// connections, but only holds resources under the one the cluster prefers.
func TestPreferredAPIVersions_IgnoresListingOrder(t *testing.T) {
	apiResource := func(group string, version string, kind string) kube.APIResourceInfo {
		return kube.APIResourceInfo{
			GroupKind:            schema.GroupKind{Group: group, Kind: kind},
			GroupVersionResource: schema.GroupVersionResource{Group: group, Version: version},
		}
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

	assert.Equal(t, expected, preferredAPIVersions(apiResources))

	slices.Reverse(apiResources)
	assert.Equal(t, expected, preferredAPIVersions(apiResources))
}
