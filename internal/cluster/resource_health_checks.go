package cluster

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/octopusdeploy/kubernetes-monitor/internal/health"
)

// resourceHealthChecksGVR is the cluster-scoped custom resource installed by the optional add-on in
// addons/resource-health-checks.
var resourceHealthChecksGVR = schema.GroupVersionResource{
	Group:    "monitor.octopus.com",
	Version:  "v1alpha1",
	Resource: "resourcehealthchecks",
}

type resourceHealthChecksState int

const (
	resourceHealthChecksNotLoaded resourceHealthChecksState = iota
	resourceHealthChecksLoaded
	resourceHealthChecksNotInstalled
	resourceHealthChecksForbidden
)

// listedHealthCheck identifies one revision of a ResourceHealthCheck.
type listedHealthCheck struct {
	name            string
	resourceVersion string
}

// resourceHealthChecks loads the user-defined health checks from the cluster. current is safe to call from
// any goroutine. refresh isn't: it runs once at construction and then only from the refresh loop.
type resourceHealthChecks struct {
	logger *slog.Logger
	client dynamic.Interface // nil when the cluster has no dynamic client, which means no checks

	checks atomic.Pointer[health.LuaChecks]

	// Only refresh touches these
	state  resourceHealthChecksState
	listed []listedHealthCheck
}

func newResourceHealthChecks(logger *slog.Logger, client dynamic.Interface) *resourceHealthChecks {
	return &resourceHealthChecks{logger: logger, client: client}
}

// current returns the checks as of the last refresh. It is nil when there are none.
func (r *resourceHealthChecks) current() *health.LuaChecks {
	return r.checks.Load()
}

// refresh lists the checks and swaps them in if they changed. The add-on being absent or unreadable means
// no checks; any other failure keeps the previous ones.
func (r *resourceHealthChecks) refresh(ctx context.Context) {
	if r.client == nil {
		return
	}

	list, err := r.client.Resource(resourceHealthChecksGVR).List(ctx, metav1.ListOptions{})
	switch {
	case err == nil:
		r.load(list.Items)
	case apierrors.IsNotFound(err):
		r.unavailable(resourceHealthChecksNotInstalled, "Resource health checks add-on is not installed")
	case apierrors.IsForbidden(err):
		r.unavailable(
			resourceHealthChecksForbidden,
			"Not permitted to list resource health checks; continuing without them",
			slog.Any("error", err),
		)
	default:
		r.logger.Warn("Failed to refresh resource health checks; keeping prior checks", slog.Any("error", err))
	}
}

func (r *resourceHealthChecks) unavailable(state resourceHealthChecksState, message string, attrs ...any) {
	if r.state == state {
		return
	}
	r.state = state
	r.listed = nil
	r.checks.Store(nil)
	r.logger.Info(message, attrs...)
}

func (r *resourceHealthChecks) load(items []unstructured.Unstructured) {
	if r.state == resourceHealthChecksLoaded && r.sameAsListed(items) {
		return
	}

	listed := make([]listedHealthCheck, len(items))
	checks := make([]health.LuaCheck, 0, len(items))
	for i := range items {
		item := &items[i]
		listed[i] = listedHealthCheck{name: item.GetName(), resourceVersion: item.GetResourceVersion()}

		// Wrongly typed fields read as empty, and so are skipped like missing ones
		group, _, _ := unstructured.NestedString(item.Object, "spec", "group")
		kind, _, _ := unstructured.NestedString(item.Object, "spec", "kind")
		version, _, _ := unstructured.NestedString(item.Object, "spec", "version")
		script, _, _ := unstructured.NestedString(item.Object, "spec", "lua")
		if kind == "" || script == "" {
			r.logger.Warn("Skipping resource health check without a kind or Lua script",
				slog.String("name", item.GetName()))
			continue
		}

		checks = append(checks, health.LuaCheck{
			Name:    item.GetName(),
			Group:   group,
			Kind:    kind,
			Version: version,
			Script:  script,
		})
	}

	luaChecks, ignored := health.NewLuaChecks(checks)
	for _, check := range ignored {
		r.logger.Warn("Ignoring resource health check: another check for the same resource type takes precedence",
			slog.String("name", check.Name),
			slog.String("group", check.Group),
			slog.String("kind", check.Kind),
			slog.String("version", check.Version))
	}

	r.state = resourceHealthChecksLoaded
	r.listed = listed
	r.checks.Store(luaChecks)
	r.logger.Info("Loaded resource health checks", slog.Int("count", len(checks)-len(ignored)))
}

func (r *resourceHealthChecks) sameAsListed(items []unstructured.Unstructured) bool {
	if len(items) != len(r.listed) {
		return false
	}
	for i := range items {
		if items[i].GetName() != r.listed[i].name || items[i].GetResourceVersion() != r.listed[i].resourceVersion {
			return false
		}
	}
	return true
}

// startRefreshLoop refreshes the checks every interval and exits when ctx is cancelled.
func (r *resourceHealthChecks) startRefreshLoop(ctx context.Context, interval time.Duration) {
	r.logger.Info("Starting resource health checks refresh loop", slog.Duration("interval", interval))

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.refresh(ctx)
		}
	}
}
