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
	apiResources := []kube.APIResourceInfo{
		apiResource("networking.istio.io", "v1", "VirtualService"),
		apiResource("networking.istio.io", "v1beta1", "VirtualService"),
		apiResource("networking.istio.io", "v1alpha3", "VirtualService"),
		// A stable version is preferred over a pre-release of a later one.
		apiResource("autoscaling", "v2beta2", "HorizontalPodAutoscaler"),
		apiResource("autoscaling", "v1", "HorizontalPodAutoscaler"),
		apiResource("apps", "v1", "Deployment"),
	}
	expected := map[schema.GroupKind]string{
		{Group: "networking.istio.io", Kind: "VirtualService"}:  "v1",
		{Group: "autoscaling", Kind: "HorizontalPodAutoscaler"}: "v1",
		{Group: "apps", Kind: "Deployment"}:                     "v1",
	}

	assert.Equal(t, expected, preferredAPIVersions(apiResources))

	slices.Reverse(apiResources)
	assert.Equal(t, expected, preferredAPIVersions(apiResources))
}
