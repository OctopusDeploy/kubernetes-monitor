package cluster

import (
	"sync"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache/mocks"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/octopusdeploy/kubernetes-monitor/internal/crypto"
	"github.com/octopusdeploy/kubernetes-monitor/internal/kubernetes"
)

type spyResourceFilter struct {
	mu       sync.Mutex
	calls    []schema.GroupKind
	excluded map[schema.GroupKind]struct{}
}

func (s *spyResourceFilter) IsExcludedResource(group, kind, cluster string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	gk := schema.GroupKind{Group: group, Kind: kind}
	s.calls = append(s.calls, gk)
	_, excluded := s.excluded[gk]
	return excluded
}

func (s *spyResourceFilter) GetLabelSelector(group, kind, cluster string) string {
	return ""
}

func TestGetMonitoredResources_FiltersTargetObjectsViaResourceFilter(t *testing.T) {
	spy := &spyResourceFilter{
		excluded: map[schema.GroupKind]struct{}{
			{Group: "apps", Kind: "Deployment"}: {},
		},
	}

	mockCache := mocks.ClusterCache{}
	// Both types exist in the cluster; the Deployment is dropped by the resource filter,
	// not because its type is gone. GetAPIResources must list both so they are treated
	// as known (not as vanished CRDs).
	mockCache.On("GetAPIResources").Return([]kube.APIResourceInfo{
		{GroupKind: schema.GroupKind{Group: "", Kind: "Pod"}},
		{GroupKind: schema.GroupKind{Group: "apps", Kind: "Deployment"}},
	})
	mockCache.On("IsNamespaced", schema.GroupKind{Group: "", Kind: "Pod"}).Return(true, nil)
	mockCache.On("GetClusterInfo").Return(cache.ClusterInfo{Server: "test-server"})
	shared := newTestSharedCluster(t, ClusterConnection{
		Cache:          &mockCache,
		ResourceFilter: spy,
	})

	keptPod := NewDesiredResourceBuilder().
		WithId("kept-pod-id").
		WithName("kept-pod").
		WithNamespace("default").
		WithApiVersion("v1").
		WithKind("Pod").
		WithManifest(
			kubernetes.NewUnstructuredBuilder().
				WithAPIVersion("v1").
				WithKind("Pod").
				WithName("kept-pod").
				WithNamespace("default").
				Build(),
		).
		Build()

	droppedDeployment := NewDesiredResourceBuilder().
		WithId("dropped-deploy-id").
		WithName("dropped-deploy").
		WithNamespace("default").
		WithApiVersion("apps/v1").
		WithKind("Deployment").
		WithManifest(
			kubernetes.NewUnstructuredBuilder().
				WithAPIVersion("apps/v1").
				WithKind("Deployment").
				WithName("dropped-deploy").
				WithNamespace("default").
				Build(),
		).
		Build()

	desiredResources := map[kube.ResourceKey]*DesiredResource{
		keptPod.ResourceKey():           &keptPod,
		droppedDeployment.ResourceKey(): &droppedDeployment,
	}
	// Only the non-excluded Pod should be looked up live; the excluded apps/Deployment must be filtered out
	// beforehand.
	holdResources(&mockCache, ownedLiveResource(keptPod), ownedLiveResource(droppedDeployment))

	present, _, _, _, err := shared.getMonitoredResources(t.Context(),
		testClusterId, desiredResources, crypto.HashSalt("salt"), true,
	)
	if !assert.NoError(t, err) {
		return
	}

	assert.Contains(t, present, keptPod.Id, "the kept Pod should be looked up live")
	assert.NotContains(t, present, droppedDeployment.Id, "the excluded Deployment should not be looked up live")

	assert.Contains(t, spy.calls, schema.GroupKind{Group: "apps", Kind: "Deployment"},
		"IsExcludedResource should have been invoked for the Deployment manifest")
	assert.Contains(t, spy.calls, schema.GroupKind{Group: "", Kind: "Pod"},
		"IsExcludedResource should have been invoked for the Pod manifest")
}
