//go:build memory_profile

package kwok_integration

import (
	"log/slog"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	"github.com/octopusdeploy/kubernetes-monitor/internal/config"
	"github.com/octopusdeploy/kubernetes-monitor/internal/watcher"
)

// newSweepWatcher is the part of a Watcher the resource monitor loop uses.
func newSweepWatcher(logger *slog.Logger, clusters *cluster.ClusterList) *watcher.Watcher {
	return &watcher.Watcher{
		Logger:                  logger,
		Clusters:                clusters,
		SnapshotSendConcurrency: config.DefaultSnapshotSendConcurrency,
	}
}
