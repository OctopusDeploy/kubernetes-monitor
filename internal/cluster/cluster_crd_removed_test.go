package cluster

import (
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache/mocks"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/runtime/schema"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/octopusdeploy/kubernetes-monitor/internal/kubernetes"
)

var (
	// A custom type whose CRD has been deleted: absent from GetAPIResources().
	goneGK = schema.GroupKind{Group: "widgets.example.com", Kind: "Widget"}
	// A built-in type that is still present in the cluster.
	presentDeployGK = schema.GroupKind{Group: "apps", Kind: "Deployment"}
)

// mockCacheWithAPIResources returns a cache whose discovered API resource list is
// exactly apiResources, holding the given resources.
func mockCacheWithAPIResources(apiResources []kube.APIResourceInfo, held ...*cache.Resource) *mocks.ClusterCache {
	m := &mocks.ClusterCache{}
	m.On("GetClusterInfo").Return(cache.ClusterInfo{})
	m.On("GetAPIResources").Return(apiResources)
	holdResources(m, held...)
	return m
}

func newWidgetDesired(id DesiredResourceId, name string, resolved bool) DesiredResource {
	b := NewDesiredResourceBuilder().
		WithId(id).
		WithName(name).
		WithNamespace("default").
		WithKind("Widget").
		WithApiVersion("widgets.example.com/v1").
		WithManifest(
			kubernetes.NewUnstructuredBuilder().
				WithAPIVersion("widgets.example.com/v1").
				WithKind("Widget").
				WithName(name).
				WithNamespace("default").
				Build(),
		)
	if !resolved {
		b = b.WithUnresolvedNamespace()
	}
	return b.Build()
}

// Path A: CRD gone AND namespace never resolved (e.g. after an agent restart).
// Must be reported Missing, not stranded Unknown.
func TestGetMonitoredResources_GvkGone_Unresolved_ReportedMissing(t *testing.T) {
	m := mockCacheWithAPIResources(
		[]kube.APIResourceInfo{{GroupKind: presentDeployGK, Meta: metav1.APIResource{Namespaced: true}}},
	)
	shared := newTestSharedCluster(t, ClusterConnection{Cache: m})
	widget := newWidgetDesired("widget-id", "my-widget", false)
	desired := map[kube.ResourceKey]*DesiredResource{widget.ResourceKey(): &widget}

	_, _, missing, unknown, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", true)
	assert.NoError(t, err)
	assert.Contains(t, missing, widget.Id, "vanished-GVK resource should be Missing")
	assert.NotContains(t, unknown, widget.Id, "vanished-GVK resource should not be Unknown")
}

// Path B: CRD gone but the resource was resolved before deletion. Must be reported
// Missing AND must not be looked up live (its type can no longer be mapped, so fetching
// it would abort the whole snapshot). A cache still holding it shows it wasn't looked up.
func TestGetMonitoredResources_GvkGone_Resolved_ReportedMissing_NotSentToLiveLookup(t *testing.T) {
	widget := newWidgetDesired("widget-id", "my-widget", true)
	m := mockCacheWithAPIResources(
		[]kube.APIResourceInfo{{GroupKind: presentDeployGK, Meta: metav1.APIResource{Namespaced: true}}},
		ownedLiveResource(widget),
	)
	shared := newTestSharedCluster(t, ClusterConnection{Cache: m})
	desired := map[kube.ResourceKey]*DesiredResource{widget.ResourceKey(): &widget}

	present, _, missing, unknown, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", true)
	assert.NoError(t, err)
	assert.NotContains(t, present, widget.Id, "vanished-GVK resolved resource should not be looked up")
	assert.Contains(t, missing, widget.Id, "vanished-GVK resolved resource should be Missing")
	assert.NotContains(t, unknown, widget.Id)
}

// Safety: the GVK is absent from discovery but discovery only partially succeeded this
// cycle (discoveryHealthy == false), so the absence is not conclusive — the type may still
// exist behind a group whose discovery transiently failed. Must stay Unknown, never Missing.
func TestGetMonitoredResources_GvkGone_DiscoveryUnhealthy_StaysUnknown(t *testing.T) {
	m := mockCacheWithAPIResources(
		[]kube.APIResourceInfo{{GroupKind: presentDeployGK, Meta: metav1.APIResource{Namespaced: true}}},
	)
	shared := newTestSharedCluster(t, ClusterConnection{Cache: m})
	widget := newWidgetDesired("widget-id", "my-widget", true)
	desired := map[kube.ResourceKey]*DesiredResource{widget.ResourceKey(): &widget}

	_, _, missing, unknown, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", false)
	assert.NoError(t, err)
	assert.Contains(t, unknown, widget.Id, "absent GVK under unhealthy discovery should stay Unknown")
	assert.NotContains(t, missing, widget.Id, "absent GVK under unhealthy discovery must not be Missing")
}

// Safety: the GVK is still known to the cluster but the namespace hasn't resolved yet
// (transient / brand-new). Must stay Unknown — never flipped to Missing.
func TestGetMonitoredResources_GvkKnown_Unresolved_StaysUnknown(t *testing.T) {
	m := mockCacheWithAPIResources(
		[]kube.APIResourceInfo{{GroupKind: goneGK, Meta: metav1.APIResource{Namespaced: true}}},
	)
	shared := newTestSharedCluster(t, ClusterConnection{Cache: m})
	widget := newWidgetDesired("widget-id", "my-widget", false)
	desired := map[kube.ResourceKey]*DesiredResource{widget.ResourceKey(): &widget}

	_, _, missing, unknown, err := shared.getMonitoredResources(t.Context(), testClusterId, desired, "salt", true)
	assert.NoError(t, err)
	assert.Contains(t, unknown, widget.Id, "known-GVK but unresolved namespace should stay Unknown")
	assert.NotContains(t, missing, widget.Id)
}
