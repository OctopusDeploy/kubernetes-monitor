package watcher

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	"github.com/octopusdeploy/kubernetes-monitor/internal/communication"
	log "github.com/octopusdeploy/kubernetes-monitor/internal/logger"
	"github.com/octopusdeploy/kubernetes-monitor/internal/octopusdeploy"
	pb "github.com/octopusdeploy/kubernetes-monitor/internal/protos"
)

const name = "github.com/octopusdeploy/kubernetes-monitor/internal/watcher"

var tracer = otel.Tracer(name)

// Spread out the first loop time so multiple monitors connecting at once don't all run simultaneously
// The first delay is between 3 min and 8 min by default (for a 5 min period)
func firstResourceMonitorDelay(period time.Duration, random func() float64) time.Duration {
	fraction := 0.6 + 1.0*random()
	return time.Duration(float64(period) * fraction).Round(10 * time.Second)
}

func (w *Watcher) StartResourceMonitorLoop(
	ctx context.Context, firstDelay time.Duration, period time.Duration, conn *grpc.ClientConn,
) {
	logger := w.Logger.With(slog.String("component", "ResourceMonitor"))
	logger.Info(
		"Resource monitor loop started",
		slog.Duration("interval", period),
		slog.Duration("firstRunIn", firstDelay),
	)

	if !communication.WaitFor(ctx, firstDelay) {
		logger.InfoContext(ctx, "Shutting down resource monitor service before first run")
		return
	}
	w.UpdateMonitoredResources(context.WithValue(ctx, ContextKey("component"), "tickerTick"), logger, conn)

	ticker := time.NewTicker(period)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.InfoContext(ctx, "Shutting down resource monitor service")
			return
		case <-ticker.C:
			tickerContext := context.WithValue(ctx, ContextKey("component"), "tickerTick")
			w.UpdateMonitoredResources(tickerContext, logger, conn)
		}
	}
}

func (w *Watcher) UpdateMonitoredResources(_ context.Context, logger *slog.Logger, conn *grpc.ClientConn) {
	localContext, correlationId := octopusdeploy.AppendCorrelationId(context.TODO())
	localContext, span := tracer.Start(localContext, "UpdateMonitoredResourcesLoopInvocation")
	defer span.End()
	logger = log.AddCorrelationId(logger, correlationId)

	logger.Info("Running resource monitor loop")
	client := pb.NewLiveStatusServiceClient(conn)
	sweepStart := time.Now()

	// Taking a slot before starting each send holds the sweep back while Server is the slower side, so only
	// a few application instances' replacements are in memory at a time. With no slots the first send would
	// wait forever, so a Watcher built without a concurrency sends one at a time.
	slots := make(chan struct{}, max(w.SnapshotSendConcurrency, 1))
	var sends sync.WaitGroup
	applicationInstanceCount := 0
	for applicationInstanceUpdate := range w.Clusters.ApplicationInstanceUpdates(localContext) {
		applicationInstanceCount++
		slots <- struct{}{}
		sends.Go(func() {
			defer func() { <-slots }()
			sendReplacement(localContext, logger, client, applicationInstanceUpdate)
		})
	}
	sends.Wait()

	logger.Info(
		"Resource monitor loop completed",
		slog.Int("applicationInstances", applicationInstanceCount),
		slog.Duration("duration", time.Since(sweepStart)),
	)
}

func sendReplacement(
	ctx context.Context, logger *slog.Logger, client pb.LiveStatusServiceClient,
	replacement *cluster.ApplicationInstanceChanges,
) {
	replaceResourcesRequest, errors := pb.ToReplaceMonitoredResourceRequest(*replacement)

	if len(errors) > 0 {
		for _, err := range errors {
			logger.Error("Error converting resource to update", slog.Any("error", err))
		}
	}

	logger.Info("Sending resource replacement for desired state",
		slog.Int("presentMonitoredResources", len(replaceResourcesRequest.PresentMonitoredResources)),
		slog.Int("childMonitoredResources", len(replaceResourcesRequest.ChildMonitoredResources)),
		slog.Int("missingMonitoredResources", len(replaceResourcesRequest.MissingMonitoredResources)),
		slog.Int("unknownMonitoredResources", len(replaceResourcesRequest.UnknownMonitoredResources)),
		slog.Any("key", replaceResourcesRequest.ApplicationInstanceId),
	)

	replaceMonitoredResourcesStart := time.Now()
	_, err := client.ReplaceMonitoredResources(ctx, replaceResourcesRequest)
	logger.Info(
		"ReplaceMonitoredResources completed",
		slog.Duration("duration", time.Since(replaceMonitoredResourcesStart)),
		slog.Any("key", replaceResourcesRequest.ApplicationInstanceId),
	)

	if err != nil {
		logger.Error("Error sending resource updates", slog.Any("error", err))
	}
}
