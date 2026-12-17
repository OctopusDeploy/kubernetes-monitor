package watcher

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/OctopusDeploy/octopus-grpc/go/pkg/connection"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	log "github.com/octopusdeploy/kubernetes-monitor/internal/logger"
	"github.com/octopusdeploy/kubernetes-monitor/internal/octopusdeploy"
	pb "github.com/octopusdeploy/kubernetes-monitor/internal/protos"
)

const sendQueueLogInterval = time.Minute

// sendKey is the application instance a send is for. Sends for one application instance go to Server one at
// a time, in the order they were queued.
type sendKey struct {
	clusterId             cluster.ClusterId
	applicationInstanceId cluster.ApplicationInstanceId
}

// pendingSend is everything waiting to be sent for one application instance. It holds each resource once, in
// its latest state, however many changes to it were queued.
type pendingSend struct {
	// ctx and logger are those of the latest change folded in.
	ctx      context.Context
	logger   *slog.Logger
	queuedAt time.Time

	// replace says this is the application instance's complete state rather than changes to it.
	replace bool

	present         map[cluster.DesiredResourceId]*cluster.PresentMonitoredResource
	missing         map[cluster.DesiredResourceId]*cluster.MissingMonitoredResource
	unknown         map[cluster.DesiredResourceId]*cluster.UnknownMonitoredResource
	children        map[kube.ResourceKey]*cluster.ChildMonitoredResource
	deletedChildren map[kube.ResourceKey]struct{}
}

func newPendingSend(replace bool, queuedAt time.Time) *pendingSend {
	return &pendingSend{
		queuedAt:        queuedAt,
		replace:         replace,
		present:         map[cluster.DesiredResourceId]*cluster.PresentMonitoredResource{},
		missing:         map[cluster.DesiredResourceId]*cluster.MissingMonitoredResource{},
		unknown:         map[cluster.DesiredResourceId]*cluster.UnknownMonitoredResource{},
		children:        map[kube.ResourceKey]*cluster.ChildMonitoredResource{},
		deletedChildren: map[kube.ResourceKey]struct{}{},
	}
}

// fold applies changes on top of what is already waiting, so that each resource is left in whichever state it
// was given last.
func (p *pendingSend) fold(changes *cluster.ApplicationInstanceChanges) {
	for _, resource := range changes.PresentMonitoredResources {
		id := resource.DesiredResourceId
		delete(p.missing, id)
		delete(p.unknown, id)
		p.present[id] = resource
	}
	for _, resource := range changes.MissingMonitoredResources {
		id := resource.DesiredResourceId
		delete(p.present, id)
		delete(p.unknown, id)
		p.missing[id] = resource
	}
	for _, resource := range changes.UnknownMonitoredResources {
		id := resource.DesiredResourceId
		delete(p.present, id)
		delete(p.missing, id)
		p.unknown[id] = resource
	}
	for _, resource := range changes.ChildMonitoredResources {
		key := resource.ResourceKey()
		delete(p.deletedChildren, key)
		p.children[key] = resource
	}
	for _, key := range changes.DeletedChildResourceKeys {
		delete(p.children, key)
		// A replacement is the complete state, so leaving the child out of it is what deletes it.
		if !p.replace {
			p.deletedChildren[key] = struct{}{}
		}
	}
}

func (p *pendingSend) changes(key sendKey) cluster.ApplicationInstanceChanges {
	return cluster.ApplicationInstanceChanges{
		ApplicationInstanceId:     key.applicationInstanceId,
		ClusterId:                 key.clusterId,
		PresentMonitoredResources: slices.Collect(maps.Values(p.present)),
		ChildMonitoredResources:   slices.Collect(maps.Values(p.children)),
		MissingMonitoredResources: slices.Collect(maps.Values(p.missing)),
		UnknownMonitoredResources: slices.Collect(maps.Values(p.unknown)),
		DeletedChildResourceKeys:  slices.Collect(maps.Keys(p.deletedChildren)),
	}
}

// send converts here rather than when the changes were queued, so a resource's manifest is only marshalled for
// the state that is actually sent.
func (p *pendingSend) send(key sendKey, client pb.LiveStatusServiceClient) {
	ctx, span := tracer.Start(p.ctx, "pendingSend.send")
	defer span.End()

	changes := p.changes(key)
	if p.replace {
		request, errs := pb.ToReplaceMonitoredResourceRequest(changes)
		logConversionErrors(p.logger, errs, "Error converting resource to replacement")
		if _, err := client.ReplaceMonitoredResources(ctx, request); err != nil {
			p.logger.Error("Error sending resource replacement", slog.Any("error", err.Error()))
		}
		return
	}

	updateRequest, deleteRequest, errs := pb.ToUpdateMonitoredResourceRequest(ctx, changes)
	logConversionErrors(p.logger, errs, "Error converting resource to update")
	if updateRequest != nil {
		if _, err := client.UpdateMonitoredResources(ctx, updateRequest); err != nil {
			p.logger.Error("could not send update", slog.Any("Error", err.Error()))
		}
	}
	if deleteRequest != nil {
		if _, err := client.DeleteChildMonitoredResources(ctx, deleteRequest); err != nil {
			p.logger.Error("Error sending resource deletions", slog.Any("error", err.Error()))
		}
	}
}

func logConversionErrors(logger *slog.Logger, errors []error, message string) {
	for _, err := range errors {
		logger.Error(message, slog.Any("error", err))
	}
}

// sendQueue holds at most one pendingSend per application instance, so it can't grow past the application
// instances being monitored and enqueueing never waits. Changes that arrive while an application instance has
// something waiting, or being sent, are folded together into its next send.
type sendQueue struct {
	mu      sync.Mutex
	ready   *sync.Cond
	pending map[sendKey]*pendingSend
	// order holds the application instances with something pending and nothing being sent, oldest first.
	order    []sendKey
	inFlight map[sendKey]struct{}

	// since counts from the last logDepth line.
	since sendQueueStats
}

type sendQueueStats struct {
	received    int
	folded      int
	peakDepth   int
	longestWait time.Duration
}

func newSendQueue() *sendQueue {
	q := &sendQueue{
		pending:  map[sendKey]*pendingSend{},
		inFlight: map[sendKey]struct{}{},
	}
	q.ready = sync.NewCond(&q.mu)
	return q
}

func (q *sendQueue) enqueue(
	ctx context.Context, logger *slog.Logger, changes *cluster.ApplicationInstanceChanges, replace bool,
) {
	key := sendKey{changes.ClusterId, changes.ApplicationInstanceId}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.since.received++
	p, waiting := q.pending[key]
	if waiting {
		q.since.folded++
	}
	// A replacement is the complete state, so it supersedes whatever was waiting.
	if !waiting || replace {
		queuedAt := time.Now()
		if waiting {
			queuedAt = p.queuedAt
		}
		p = newPendingSend(replace, queuedAt)
		q.pending[key] = p
	}
	p.ctx, p.logger = ctx, logger
	p.fold(changes)

	if _, sending := q.inFlight[key]; !waiting && !sending {
		q.order = append(q.order, key)
		q.ready.Signal()
	}
	q.since.peakDepth = max(q.since.peakDepth, len(q.pending))
}

// next waits for an application instance with something to send. The caller must call done once it has sent.
func (q *sendQueue) next() (sendKey, *pendingSend) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.order) == 0 {
		q.ready.Wait()
	}
	return q.take()
}

// tryNext is next without the wait.
func (q *sendQueue) tryNext() (sendKey, *pendingSend, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.order) == 0 {
		return sendKey{}, nil, false
	}
	key, p := q.take()
	return key, p, true
}

func (q *sendQueue) take() (sendKey, *pendingSend) {
	key := q.order[0]
	q.order = q.order[1:]
	if len(q.order) == 0 {
		q.order = nil
	}

	p := q.pending[key]
	delete(q.pending, key)
	q.inFlight[key] = struct{}{}
	q.since.longestWait = max(q.since.longestWait, time.Since(p.queuedAt))
	return key, p
}

func (q *sendQueue) done(key sendKey) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.inFlight, key)
	if _, waiting := q.pending[key]; waiting {
		q.order = append(q.order, key)
		q.ready.Signal()
	}
}

// runWorker resolves the client per send rather than holding one. These workers
// outlive a connection rebuild, and a stub captures the ClientConn it was built
// with, so one built once would go on sending to a connection already closed.
func (q *sendQueue) runWorker(conn connection.Connection) {
	for {
		key, p := q.next()
		p.send(key, pb.NewLiveStatusServiceClient(conn.Get()))
		q.done(key)
	}
}

// logDepth reports how far behind the workers are each interval, which is what their number has to be sized
// against.
func (q *sendQueue) logDepth(logger *slog.Logger) {
	for range time.Tick(sendQueueLogInterval) {
		q.mu.Lock()
		depth, stats := len(q.pending), q.since
		q.since = sendQueueStats{}
		q.mu.Unlock()

		logger.Info("Monitored resource send queue",
			slog.Int("depth", depth),
			slog.Int("peakDepth", stats.peakDepth),
			slog.Int("received", stats.received),
			slog.Int("folded", stats.folded),
			slog.Duration("longestWait", stats.longestWait),
		)
	}
}

// DefaultMonitoredResourcesUpdater sends monitored resource changes to Server. The workers send several
// application instances' changes at once, but what is sent through here for one application instance reaches
// Server in the order it was queued, with changes to the same resource collapsed into its latest state.
//
// The resource monitor loop sends its replacements to Server itself, so one of those and an update queued
// here can still arrive in either order.
type DefaultMonitoredResourcesUpdater struct {
	logger    *slog.Logger
	sendQueue *sendQueue
}

func NewDefaultMonitoredResourcesUpdater(
	conn connection.Connection, logger *slog.Logger, concurrentConnections int,
) *DefaultMonitoredResourcesUpdater {
	obj := &DefaultMonitoredResourcesUpdater{
		logger:    logger,
		sendQueue: newSendQueue(),
	}
	// Without a worker nothing queued would ever be sent.
	for range max(concurrentConnections, 1) {
		go obj.sendQueue.runWorker(conn)
	}
	go obj.sendQueue.logDepth(logger)
	return obj
}

func (d *DefaultMonitoredResourcesUpdater) enqueue(
	ctx context.Context, spanName string, changes *cluster.ApplicationInstanceChanges, replace bool,
) {
	localContext, correlationId := octopusdeploy.AppendCorrelationId(ctx)
	localLogger := log.AddCorrelationId(d.logger, correlationId)
	localContext, span := tracer.Start(localContext, spanName)
	defer span.End()

	d.sendQueue.enqueue(localContext, localLogger, changes, replace)
}

func (d *DefaultMonitoredResourcesUpdater) Replace(
	ctx context.Context, replacement *cluster.ApplicationInstanceChanges,
) {
	d.enqueue(ctx, "DefaultMonitoredResourcesUpdater.Replace", replacement, true)
}

func (d *DefaultMonitoredResourcesUpdater) Update(ctx context.Context, update *cluster.ApplicationInstanceChanges) {
	d.enqueue(ctx, "DefaultMonitoredResourcesUpdater.Update", update, false)
}
