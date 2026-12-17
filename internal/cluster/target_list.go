package cluster

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/client-go/rest"
)

// TargetList owns every target Octopus has sent this monitor. They all monitor the configured cluster
// through one sharedCluster, connected when the first target arrives.
type TargetList struct {
	logger  *slog.Logger
	mailbox mailbox[targetRegistry]
}

type targetRegistry struct {
	// lifetime bounds the shared cluster and every target, which outlive the requests that create them.
	lifetime context.Context

	logger  *slog.Logger
	updater MonitoredResourcesUpdater
	connect func() (*sharedCluster, error)

	shared  *sharedCluster
	targets map[ClusterId]*Target
}

// NewTargetList ties the lifetime of every target, and the cluster connection they share, to parentContext.
func NewTargetList(
	parentContext context.Context,
	defaultClusterConfig *rest.Config,
	logger *slog.Logger,
	defaultMonitoredResourcesUpdater MonitoredResourcesUpdater,
	targetNamespaces []string,
	clusterScopedResources bool,
) *TargetList {
	// TODO: When handling API targets these defaults will need to be updated
	return newTargetList(parentContext, logger, defaultMonitoredResourcesUpdater, func() (*sharedCluster, error) {
		if defaultClusterConfig == nil {
			return nil, errors.New("no cluster connectivity configuration found")
		}
		return newSharedCluster(
			parentContext, logger, defaultClusterConfig, targetNamespaces, clusterScopedResources)
	})
}

// NewTargetListFromConnection is NewTargetList over a connection that's already been made, such as fakes
// in tests. The connection's cache isn't told what the targets are interested in, because NewTargetList
// does that while building the cache.
func NewTargetListFromConnection(
	parentContext context.Context,
	logger *slog.Logger,
	monitoredResourcesUpdater MonitoredResourcesUpdater,
	connection ClusterConnection,
) *TargetList {
	return newTargetList(parentContext, logger, monitoredResourcesUpdater, func() (*sharedCluster, error) {
		return connection.sharedCluster(logger, newResourceInterests(parentContext, logger)), nil
	})
}

func newTargetList(
	parentContext context.Context,
	logger *slog.Logger,
	updater MonitoredResourcesUpdater,
	connect func() (*sharedCluster, error),
) *TargetList {
	l := &TargetList{
		logger:  logger,
		mailbox: newMailbox[targetRegistry](parentContext.Done()),
	}
	go l.mailbox.serve(&targetRegistry{
		lifetime: parentContext,
		logger:   logger,
		updater:  updater,
		connect:  connect,
		targets:  map[ClusterId]*Target{},
	})
	return l
}

func (l *TargetList) EnsureTarget(ctx context.Context, id ClusterId) (*Target, error) {
	ctx, span := tracer.Start(ctx, "TargetList.EnsureTarget")
	defer span.End()
	span.SetAttributes(attribute.String("clusterId", string(id)))

	var target *Target
	err := call(ctx, l.mailbox, func(registry *targetRegistry) (err error) {
		target, err = registry.ensure(id)
		return err
	})
	return target, err
}

func (l *TargetList) GetTarget(ctx context.Context, id ClusterId) (*Target, error) {
	var target *Target
	err := call(ctx, l.mailbox, func(registry *targetRegistry) error {
		var ok bool
		if target, ok = registry.targets[id]; !ok {
			return fmt.Errorf("target %s does not exist", id)
		}
		return nil
	})
	return target, err
}

// sweepConcurrency is how many targets a sweep asks for their monitored resources at once. Each target works
// on its own goroutine, and the consumer of the sweep holds back the ones that have finished.
const sweepConcurrency = 8

// ApplicationInstanceUpdates refreshes discovery and syncs the cluster cache once per sweep, however many
// targets there are. It asks several targets at a time, so their application instances arrive interleaved.
func (l *TargetList) ApplicationInstanceUpdates(ctx context.Context) iter.Seq[*ApplicationInstanceChanges] {
	return func(yield func(*ApplicationInstanceChanges) bool) {
		var shared *sharedCluster
		var targets []*Target
		if err := do(ctx, l.mailbox, func(registry *targetRegistry) {
			shared = registry.shared
			targets = slices.Collect(maps.Values(registry.targets))
		}); err != nil {
			l.logger.Error("Skipping monitored resource sweep because the targets are unavailable",
				slog.Any("error", err))
			return
		}

		// No target has arrived yet, so there's nothing to sweep.
		if shared == nil {
			return
		}

		shared.invalidateDiscovery()
		if err := shared.sync(); err != nil {
			l.logger.Error("Skipping monitored resource sweep because the cluster cache failed to sync",
				slog.Any("error", err))
			return
		}

		// Cancelling releases the workers when the consumer stops early.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		pending := make(chan *Target, len(targets))
		for _, target := range targets {
			pending <- target
		}
		close(pending)

		swept := make(chan []*ApplicationInstanceChanges)
		var workers sync.WaitGroup
		for range min(sweepConcurrency, len(targets)) {
			workers.Go(func() {
				for target := range pending {
					if ctx.Err() != nil {
						return
					}
					updates, err := target.applicationInstanceUpdates(ctx)
					if err != nil {
						l.logger.Error("Skipping monitored resource sweep for target",
							slog.Any("clusterId", target.ClusterId),
							slog.Any("error", err))
						continue
					}
					select {
					case swept <- updates:
					case <-ctx.Done():
						return
					}
				}
			})
		}
		go func() {
			workers.Wait()
			close(swept)
		}()

		for updates := range swept {
			for _, update := range updates {
				if !yield(update) {
					return
				}
			}
		}
	}
}

func (r *targetRegistry) ensure(id ClusterId) (*Target, error) {
	if target, ok := r.targets[id]; ok {
		return target, nil
	}

	if r.shared == nil {
		shared, err := r.connect()
		if err != nil {
			return nil, err
		}
		r.shared = shared
	}

	target, err := newTarget(r.lifetime, id, r.logger, r.shared, r.updater)
	if err != nil {
		return nil, err
	}

	r.targets[id] = target
	return target, nil
}
