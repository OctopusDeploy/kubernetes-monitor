package cluster

import (
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache/mocks"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/mock"
)

const testClusterId ClusterId = "cluster-id"

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// holdResources makes the mock cache answer IterateHierarchyV2 as a cache holding only resources would, none
// of them with children: it offers each one whose key is asked for.
func holdResources(m *mocks.ClusterCache, resources ...*cache.Resource) {
	m.On("IterateHierarchyV2", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		keys := args.Get(0).([]kube.ResourceKey)
		action := args.Get(1).(func(*cache.Resource, map[kube.ResourceKey]*cache.Resource) bool)
		for _, resource := range resources {
			if slices.Contains(keys, resource.ResourceKey()) {
				action(resource, nil)
			}
		}
	}).Return()
}

// ownedLiveResource is the desired resource as the cache would hold it, with its manifest and an owner. Being
// owned, it's only reported present when it's looked up by key, so a desired resource that must not be looked
// up stays out of the present ones.
func ownedLiveResource(desired DesiredResource) *cache.Resource {
	key := kube.GetResourceKey(desired.Manifest)
	apiVersion := desired.Manifest.GetAPIVersion()
	owners := ownedBy("Owner", "v1", "owner")
	resource := testResource(key, apiVersion, owners)
	resource.Resource = testUnstructured(key, apiVersion, owners)
	return resource
}

func newTestSharedCluster(t *testing.T, connection ClusterConnection) *sharedCluster {
	t.Helper()
	return connection.sharedCluster(discardLogger(), newResourceInterests(t.Context(), discardLogger()))
}

// newTestCluster starts a target over shared that already holds applicationInstances.
func newTestCluster(
	t *testing.T,
	shared *sharedCluster,
	updater MonitoredResourcesUpdater,
	applicationInstances ...*ApplicationInstance,
) *Cluster {
	t.Helper()
	c, err := newCluster(t.Context(), testClusterId, discardLogger(), shared, updater)
	if err != nil {
		t.Fatalf("newCluster: %v", err)
	}

	seedApplicationInstances(t, c, applicationInstances...)
	return c
}

func seedApplicationInstances(t *testing.T, c *Cluster, applicationInstances ...*ApplicationInstance) {
	t.Helper()
	err := do(t.Context(), c.mailbox, func(state *clusterState) {
		for _, applicationInstance := range applicationInstances {
			state.upsertApplicationInstance(applicationInstance)
		}
		state.publishInterests(t.Context())
	})
	if err != nil {
		t.Fatalf("seeding application instances: %v", err)
	}
}

// storedApplicationInstance reads the target's application instance through its mailbox, so the read is
// ordered after every operation sent before it.
func storedApplicationInstance(t *testing.T, c *Cluster, id ApplicationInstanceId) (*ApplicationInstance, bool) {
	t.Helper()
	type stored struct {
		applicationInstance *ApplicationInstance
		ok                  bool
	}
	result, err := ask(t.Context(), c.mailbox, func(state *clusterState) stored {
		applicationInstance, ok := state.getApplicationInstance(id)
		return stored{applicationInstance, ok}
	})
	if err != nil {
		t.Fatalf("reading application instance: %v", err)
	}
	return result.applicationInstance, result.ok
}
