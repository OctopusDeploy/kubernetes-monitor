package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/cache"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/diff"
	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/mattbaird/jsonpatch"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/octopusdeploy/kubernetes-monitor/internal/crypto"
)

const maxLogSizeBytes = 10 * 1024 * 1024 // 10MiB

const name = "github.com/octopusdeploy/kubernetes-monitor/internal/cluster"

var tracer = otel.Tracer(name)

// Target is one Octopus deployment target rather than a Kubernetes cluster: many targets can monitor the same
// cluster through a sharedCluster. A single goroutine owns its targetState, so commands, sweeps and resource
// changes can't interleave; Target sends them there and passes the changes they return on to Octopus.
type Target struct {
	ClusterId ClusterId

	logger  *slog.Logger
	shared  *sharedCluster
	updater MonitoredResourcesUpdater
	mailbox mailbox[targetState]
}

// ManifestResolver returns the unstructured manifest for a cache.Resource.
// Use the cluster cache's copy when it's there, otherwise fall back to a get.
type ManifestResolver interface {
	ResolveManifest(ctx context.Context, res *cache.Resource) (*unstructured.Unstructured, error)

	// Descendants returns the resources the cluster cache holds below root, each after the resource that
	// owns it. The cache holds resources whose manifests it didn't keep, so some need resolving.
	Descendants(root kube.ResourceKey) []*cache.Resource
}

type MonitoredResourcesUpdater interface {
	Update(ctx context.Context, update *ApplicationInstanceChanges)
	Replace(ctx context.Context, replacement *ApplicationInstanceChanges)
}
type NoOpUpdater struct{}

func (_ NoOpUpdater) Update(_ context.Context, _ *ApplicationInstanceChanges) {}

func (_ NoOpUpdater) Replace(_ context.Context, _ *ApplicationInstanceChanges) {}

// ClusterId identifies a Target by its Octopus machine ID. The name is the one the protocol with Octopus uses.
type ClusterId string

type LogLine struct {
	Timestamp time.Time
	Message   string
}

type Event struct {
	FirstObservedTime   time.Time
	LastObservedTime    time.Time
	Count               int32
	Action              string
	Reason              string
	Note                string
	ReportingController string
	ReportingInstance   string
	Type                string
	Manifest            string
}

func newTarget(
	ctx context.Context,
	id ClusterId,
	logger *slog.Logger,
	shared *sharedCluster,
	updater MonitoredResourcesUpdater,
) (*Target, error) {
	t := &Target{
		ClusterId: id,
		logger:    logger.With(slog.Any("clusterId", id)),
		shared:    shared,
		updater:   updater,
		mailbox:   newMailbox[targetState](ctx.Done()),
	}

	changes := newChangeQueue(ctx)
	if err := shared.interests.subscribe(ctx, id, changes.in); err != nil {
		return nil, err
	}
	go t.run(ctx, changes.out)

	t.logger.Info("Monitoring resource changes for target")
	return t, nil
}

func (t *Target) run(ctx context.Context, changes <-chan resourceChange) {
	state := newTargetState(t.ClusterId, t.logger, t.shared)
	for {
		select {
		case <-ctx.Done():
			return
		case op := <-t.mailbox.ops:
			op(state)
		case change := <-changes:
			t.sendResourceChangeUpdates(ctx, state.applyResourceChange(ctx, change))
		}
	}
}

// DeleteDesiredResourcesExceptForVersion removes all desired resources that were applied with a different
// version that what is provided
func (t *Target) DeleteDesiredResourcesExceptForVersion(
	ctx context.Context, applicationInstanceId ApplicationInstanceId, versionToKeep Version,
) error {
	return do(ctx, t.mailbox, func(state *targetState) {
		state.deleteDesiredResourcesExceptForVersion(ctx, applicationInstanceId, versionToKeep)
	})
}

// DeleteDesiredResources removes only the listed resource IDs from the in-memory desired resource map
// for the given application instance, leaving all others untouched
func (t *Target) DeleteDesiredResources(
	ctx context.Context, applicationInstanceId ApplicationInstanceId, resourceIds []DesiredResourceId,
) error {
	return do(ctx, t.mailbox, func(state *targetState) {
		state.deleteDesiredResources(ctx, applicationInstanceId, resourceIds)
	})
}

// MergeDesiredResources upserts the provided desired resources into the matching application instance,
// sending the updated monitored resources back to server in the process
func (t *Target) MergeDesiredResources(
	ctx context.Context, applicationInstanceId ApplicationInstanceId,
	desiredResources map[kube.ResourceKey]*DesiredResource,
	hashSalt crypto.HashSalt,
) error {
	ctx, span := tracer.Start(ctx, "Target.MergeDesiredResources")
	defer span.End()

	// An empty delta says nothing, so there is nothing to do.
	if len(desiredResources) == 0 {
		return nil
	}

	var update *ApplicationInstanceChanges
	err := call(ctx, t.mailbox, func(state *targetState) (err error) {
		update, err = state.mergeDesiredResources(ctx, applicationInstanceId, desiredResources, hashSalt)
		return err
	})
	if err != nil {
		return err
	}

	t.logApplicationInstanceChanges("Sending resource updates due to updated desired resources", update)
	t.updater.Update(ctx, update)
	return nil
}

// ReplaceDesiredResources takes the entire desired state for the application instance rather than a
// delta. Desired resources absent from the list are dropped, and the resulting monitored resources are
// sent to Server as a complete replacement instead of an update.
func (t *Target) ReplaceDesiredResources(
	ctx context.Context, applicationInstanceId ApplicationInstanceId,
	desiredResources map[kube.ResourceKey]*DesiredResource,
	hashSalt crypto.HashSalt,
) error {
	ctx, span := tracer.Start(ctx, "Target.ReplaceDesiredResources")
	defer span.End()

	var replacement *ApplicationInstanceChanges
	err := call(ctx, t.mailbox, func(state *targetState) (err error) {
		replacement, err = state.replaceDesiredResources(ctx, applicationInstanceId, desiredResources, hashSalt)
		return err
	})
	if err != nil {
		return err
	}

	t.logApplicationInstanceChanges("Sending resource replacement due to replaced desired resources", replacement)
	t.updater.Replace(ctx, replacement)
	return nil
}

// applicationInstanceUpdates expects the caller to have synced the shared cluster, once for every target.
func (t *Target) applicationInstanceUpdates(ctx context.Context) ([]*ApplicationInstanceChanges, error) {
	return ask(ctx, t.mailbox, func(state *targetState) []*ApplicationInstanceChanges {
		return state.monitoredResourceUpdates(ctx)
	})
}

func (t *Target) GetContainerLogs(
	namespace string,
	pod string,
	container string,
	previous bool,
	ctx context.Context,
) ([]LogLine, error) {
	return t.shared.containerLogs(namespace, pod, container, previous, ctx)
}

func (t *Target) GetEvents(
	namespace string,
	name string,
	kind string,
	ctx context.Context,
) ([]Event, error) {
	return t.shared.events(namespace, name, kind, ctx)
}

func (t *Target) logApplicationInstanceChanges(message string, changes *ApplicationInstanceChanges) {
	t.logger.Info(message,
		slog.Int("presentMonitoredResources", len(changes.PresentMonitoredResources)),
		slog.Int("childMonitoredResources", len(changes.ChildMonitoredResources)),
		slog.Int("missingMonitoredResources", len(changes.MissingMonitoredResources)),
		slog.Int("unknownMonitoredResources", len(changes.UnknownMonitoredResources)),
		slog.Any("key", changes.ApplicationInstanceId),
	)
}

func (t *Target) sendResourceChangeUpdates(ctx context.Context, updates []*ApplicationInstanceChanges) {
	for _, update := range updates {
		t.logApplicationInstanceChanges("Sending resource updates due to updated monitored resource", update)
		t.updater.Update(ctx, update)
	}
}

// GetRootParentResource recursively searches for the top level ownerId for the child resource provided.
// When the same UID is visited twice, we break the loop so we don't infinitely loop
func getRootParentResource(ownerId types.UID, childResources map[kube.ResourceKey]*ChildMonitoredResource) types.UID {
	visited := map[types.UID]struct{}{}
	for {
		visited[ownerId] = struct{}{}

		var parent *ChildMonitoredResource
		for _, possibleParentResource := range childResources {
			if ownerId == possibleParentResource.ResourceId {
				parent = possibleParentResource
				break
			}
		}

		if parent == nil {
			return ownerId
		}
		if _, seen := visited[parent.OwnerId]; seen {
			return ownerId
		}
		ownerId = parent.OwnerId
	}
}

// gvkIsKnownToCluster reports whether the desired resource's type is still registered
// in the cluster's discovered API resources. GetAPIResources() is only populated by a
// successful cache sync, and callers of getMonitoredResources bail out when the sync fails,
// so a GroupKind being absent is authoritative — the type genuinely no longer exists (e.g.
// its CRD was deleted) rather than reflecting a transient discovery failure.
func gvkIsKnownToCluster(knownKinds map[schema.GroupKind]struct{}, desiredResource *DesiredResource) bool {
	gk := desiredResource.Details.ManifestType.GroupVersionKind().GroupKind()
	_, known := knownKinds[gk]
	return known
}

func getSyncStatus(manifest *SanitizedManifest, desiredResource *DesiredResource) *SyncStatus {
	// Orphan-ness replaces sync state, so there's nothing to be gained by diffing against a manifest
	// Octopus has stopped expecting.
	if desiredResource.IsOrphaned() {
		syncStatus := NewSyncStatus(desiredResource, SyncStatusOrphaned, "", "")
		return &syncStatus
	}

	if manifest == nil {
		return &SyncStatus{
			Status:  SyncStatusUnknown,
			Message: "Missing resource manifest",
		}
	}

	if desiredResource.Manifest == nil {
		return &SyncStatus{
			Status:  SyncStatusUnknown,
			Message: "Missing desired resource manifest",
		}
	}

	result, err := diff.Diff(
		context.TODO(), desiredResource.Manifest, (*unstructured.Unstructured)(manifest), []diff.Option{}...)

	if err != nil {
		return &SyncStatus{
			Status:  SyncStatusUnknown,
			Message: err.Error(),
		}
	} else {
		if result.Modified {
			jsonPatch, _ := jsonpatch.CreatePatch(result.NormalizedLive, result.PredictedLive)
			patch, marshallErr := json.Marshal(jsonPatch)
			if marshallErr != nil {
				return &SyncStatus{
					Status:  SyncStatusUnknown,
					Message: marshallErr.Error(),
				}
			}
			return &SyncStatus{
				Status:    SyncStatusOutOfSync,
				JsonPatch: string(patch),
			}
		} else {
			return &SyncStatus{
				Status: SyncStatusInSync,
			}
		}
	}
}

func resourceTraceAttributes(res *cache.Resource) []attribute.KeyValue {
	if res == nil {
		return []attribute.KeyValue{
			attribute.String("resourceName", "unknown value"),
		}
	}
	return []attribute.KeyValue{
		attribute.String("resourceName", res.Ref.Name),
		attribute.String("resourceKind", res.Ref.Kind),
		attribute.String("resourceAPIVersion", res.Ref.APIVersion),
		attribute.String("resourceNamespace", res.Ref.Namespace),
		attribute.String("resourceUID", string(res.Ref.UID)),
	}
}

func parseLogs(ctx context.Context, stream io.Reader) ([]LogLine, error) {
	_, span := tracer.Start(ctx, "Cluster.parseLogs")
	defer span.End()

	cb := NewCircularBuffer(maxLogSizeBytes)
	readBuf := make([]byte, 1024) // 1KB buffer
	// Read the stream into the ring buffer
	for {
		n, err := stream.Read(readBuf)
		if n > 0 {
			cb.Write(readBuf[:n])
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
	}

	finalBytes := cb.Bytes()

	lines := bytes.Split(finalBytes, []byte("\n"))
	span.SetAttributes(attribute.Int("logLineCount", len(lines)))
	span.SetAttributes(attribute.Int("logLineSize", len(finalBytes)))

	logLines := make([]LogLine, 0)

	span.AddEvent("splitting log lines")
	for i, l := range lines {
		// Skip empty lines
		if len(l) == 0 {
			continue
		}
		line := string(l)
		ts, message, err := splitLogLine(line)
		// First line may be malformed, so we ignore it
		if i == 0 && err != nil {
			continue
		} else if err != nil {
			return logLines, err
		}
		logLines = append(logLines, LogLine{
			Timestamp: ts,
			Message:   message,
		})
	}
	return logLines, nil
}

func splitLogLine(line string) (time.Time, string, error) {
	split := strings.SplitN(line, " ", 2)
	if len(split) != 2 {
		return time.Time{}, line, errors.New("malformed log line")
	}
	ts, err := time.Parse(time.RFC3339Nano, split[0])
	return ts, split[1], err
}
