package watcher

import (
	"context"
	"log/slog"
	"testing"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	pb "github.com/octopusdeploy/kubernetes-monitor/internal/protos"
)

const (
	queueTestCluster = cluster.ClusterId("cluster-id")
	queueTestApp     = cluster.ApplicationInstanceId("app")
)

func changesFor(app cluster.ApplicationInstanceId) *cluster.ApplicationInstanceChanges {
	return &cluster.ApplicationInstanceChanges{ApplicationInstanceId: app, ClusterId: queueTestCluster}
}

var queueTestParent = cluster.NewPresentMonitoredResourceBuilder().
	ForDesiredResource(cluster.NewDesiredResourceBuilder().Build()).
	Build()

func childNamed(name string) *cluster.ChildMonitoredResource {
	child := cluster.NewChildMonitoredResourceBuilder().WithName(name).WithPresentResourceOwner(queueTestParent).Build()
	return &child
}

func enqueue(q *sendQueue, changes *cluster.ApplicationInstanceChanges, replace bool) {
	q.enqueue(context.Background(), slog.New(slog.DiscardHandler), changes, replace)
}

// taken is the next send's changes, failing the test when nothing is ready to send.
func taken(t *testing.T, q *sendQueue) (sendKey, *pendingSend, cluster.ApplicationInstanceChanges) {
	t.Helper()
	key, p, ok := q.tryNext()
	require.True(t, ok, "expected something ready to send")
	return key, p, p.changes(key)
}

func assertNothingReady(t *testing.T, q *sendQueue) {
	t.Helper()
	_, _, ok := q.tryNext()
	assert.False(t, ok, "expected nothing ready to send")
}

func TestSendQueue_CollapsesChangesToAResource(t *testing.T) {
	t.Run("Repeat updates to a child send its latest state once", func(t *testing.T) {
		q := newSendQueue()
		first, latest := childNamed("pod"), childNamed("pod")
		other := childNamed("other")

		update := changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{first, other}
		enqueue(q, update, false)
		update = changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{latest}
		enqueue(q, update, false)

		_, _, sent := taken(t, q)
		require.Len(t, sent.ChildMonitoredResources, 2)
		assert.Contains(t, sent.ChildMonitoredResources, latest)
		assert.Contains(t, sent.ChildMonitoredResources, other)
		assert.NotContains(t, sent.ChildMonitoredResources, first)
		assertNothingReady(t, q)
	})

	t.Run("A child updated then deleted is only deleted", func(t *testing.T) {
		q := newSendQueue()
		child := childNamed("pod")

		update := changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{child}
		enqueue(q, update, false)
		update = changesFor(queueTestApp)
		update.DeletedChildResourceKeys = []kube.ResourceKey{child.ResourceKey()}
		enqueue(q, update, false)

		_, _, sent := taken(t, q)
		assert.Empty(t, sent.ChildMonitoredResources)
		assert.Equal(t, []kube.ResourceKey{child.ResourceKey()}, sent.DeletedChildResourceKeys)
	})

	t.Run("A child deleted then recreated is only updated", func(t *testing.T) {
		q := newSendQueue()
		child := childNamed("pod")

		update := changesFor(queueTestApp)
		update.DeletedChildResourceKeys = []kube.ResourceKey{child.ResourceKey()}
		enqueue(q, update, false)
		update = changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{child}
		enqueue(q, update, false)

		_, _, sent := taken(t, q)
		assert.Equal(t, []*cluster.ChildMonitoredResource{child}, sent.ChildMonitoredResources)
		assert.Empty(t, sent.DeletedChildResourceKeys)
	})

	t.Run("A desired resource that was present then went missing is only missing", func(t *testing.T) {
		q := newSendQueue()
		desired := cluster.NewDesiredResourceBuilder().Build()
		present := cluster.NewPresentMonitoredResourceBuilder().ForDesiredResource(desired).Build()
		missing := cluster.NewMissingMonitoredResource(queueTestCluster, &desired)

		update := changesFor(queueTestApp)
		update.PresentMonitoredResources = []*cluster.PresentMonitoredResource{&present}
		enqueue(q, update, false)
		update = changesFor(queueTestApp)
		update.MissingMonitoredResources = []*cluster.MissingMonitoredResource{missing}
		enqueue(q, update, false)

		_, _, sent := taken(t, q)
		assert.Empty(t, sent.PresentMonitoredResources)
		assert.Equal(t, []*cluster.MissingMonitoredResource{missing}, sent.MissingMonitoredResources)
	})

	t.Run("Application instances are kept apart", func(t *testing.T) {
		q := newSendQueue()
		child := childNamed("pod")
		for _, app := range []cluster.ApplicationInstanceId{"first", "second"} {
			update := changesFor(app)
			update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{child}
			enqueue(q, update, false)
		}

		firstKey, _, _ := taken(t, q)
		secondKey, _, _ := taken(t, q)
		assert.Equal(t, cluster.ApplicationInstanceId("first"), firstKey.applicationInstanceId)
		assert.Equal(t, cluster.ApplicationInstanceId("second"), secondKey.applicationInstanceId)
	})
}

func TestSendQueue_Replacement(t *testing.T) {
	t.Run("Supersedes the updates waiting before it", func(t *testing.T) {
		q := newSendQueue()
		stale, current := childNamed("stale"), childNamed("current")

		update := changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{stale}
		update.DeletedChildResourceKeys = []kube.ResourceKey{childNamed("gone").ResourceKey()}
		enqueue(q, update, false)
		replacement := changesFor(queueTestApp)
		replacement.ChildMonitoredResources = []*cluster.ChildMonitoredResource{current}
		enqueue(q, replacement, true)

		_, p, sent := taken(t, q)
		assert.True(t, p.replace)
		assert.Equal(t, []*cluster.ChildMonitoredResource{current}, sent.ChildMonitoredResources)
		assert.Empty(t, sent.DeletedChildResourceKeys)
		assertNothingReady(t, q)
	})

	t.Run("Takes in the updates made after it, and stays a replacement", func(t *testing.T) {
		q := newSendQueue()
		kept, removed, added := childNamed("kept"), childNamed("removed"), childNamed("added")

		replacement := changesFor(queueTestApp)
		replacement.ChildMonitoredResources = []*cluster.ChildMonitoredResource{kept, removed}
		enqueue(q, replacement, true)
		update := changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{added}
		update.DeletedChildResourceKeys = []kube.ResourceKey{removed.ResourceKey()}
		enqueue(q, update, false)

		_, p, sent := taken(t, q)
		assert.True(t, p.replace)
		assert.ElementsMatch(t, []*cluster.ChildMonitoredResource{kept, added}, sent.ChildMonitoredResources)
		// Leaving the child out of the complete state is what deletes it.
		assert.Empty(t, sent.DeletedChildResourceKeys)
	})
}

func TestSendQueue_SendsOneApplicationInstanceAtATime(t *testing.T) {
	q := newSendQueue()
	first, second, third := childNamed("pod"), childNamed("pod"), childNamed("pod")

	update := changesFor(queueTestApp)
	update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{first}
	enqueue(q, update, false)
	key, _, _ := taken(t, q)

	// Changes made while the first send is on its way wait for it, collapsing meanwhile.
	for _, child := range []*cluster.ChildMonitoredResource{second, third} {
		update = changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{child}
		enqueue(q, update, false)
	}
	assertNothingReady(t, q)

	// Another application instance isn't held up.
	other := changesFor("other-app")
	other.ChildMonitoredResources = []*cluster.ChildMonitoredResource{childNamed("pod")}
	enqueue(q, other, false)
	otherKey, _, _ := taken(t, q)
	assert.Equal(t, cluster.ApplicationInstanceId("other-app"), otherKey.applicationInstanceId)

	q.done(key)
	_, _, sent := taken(t, q)
	assert.Equal(t, []*cluster.ChildMonitoredResource{third}, sent.ChildMonitoredResources)
}

// recordingClient records the requests a send makes. Any call it doesn't override panics on the nil interface.
type recordingClient struct {
	pb.LiveStatusServiceClient
	updates      []*pb.UpdateMonitoredResourcesRequest
	deletes      []*pb.DeleteChildMonitoredResourcesRequest
	replacements []*pb.ReplaceMonitoredResourcesRequest
}

func (c *recordingClient) UpdateMonitoredResources(
	_ context.Context, in *pb.UpdateMonitoredResourcesRequest, _ ...grpc.CallOption,
) (*pb.UpdateMonitoredResourcesResponse, error) {
	c.updates = append(c.updates, in)
	return &pb.UpdateMonitoredResourcesResponse{}, nil
}

func (c *recordingClient) DeleteChildMonitoredResources(
	_ context.Context, in *pb.DeleteChildMonitoredResourcesRequest, _ ...grpc.CallOption,
) (*pb.DeleteChildMonitoredResourcesResponse, error) {
	c.deletes = append(c.deletes, in)
	return &pb.DeleteChildMonitoredResourcesResponse{}, nil
}

func (c *recordingClient) ReplaceMonitoredResources(
	_ context.Context, in *pb.ReplaceMonitoredResourcesRequest, _ ...grpc.CallOption,
) (*pb.ReplaceMonitoredResourcesResponse, error) {
	c.replacements = append(c.replacements, in)
	return &pb.ReplaceMonitoredResourcesResponse{}, nil
}

func TestPendingSend_Send(t *testing.T) {
	t.Run("Changes go as one update and one delete", func(t *testing.T) {
		q := newSendQueue()
		update := changesFor(queueTestApp)
		update.ChildMonitoredResources = []*cluster.ChildMonitoredResource{childNamed("first"), childNamed("second")}
		update.DeletedChildResourceKeys = []kube.ResourceKey{childNamed("gone").ResourceKey()}
		enqueue(q, update, false)
		key, p, _ := taken(t, q)

		client := &recordingClient{}
		p.send(key, client)

		require.Len(t, client.updates, 1)
		assert.Len(t, client.updates[0].ChildMonitoredResources, 2)
		require.Len(t, client.deletes, 1)
		assert.Len(t, client.deletes[0].ResourceKeys, 1)
		assert.Empty(t, client.replacements)
	})

	t.Run("A replacement goes as a replacement, even when it has nothing in it", func(t *testing.T) {
		q := newSendQueue()
		enqueue(q, changesFor(queueTestApp), true)
		key, p, _ := taken(t, q)

		client := &recordingClient{}
		p.send(key, client)

		require.Len(t, client.replacements, 1)
		assert.Equal(t, string(queueTestApp), client.replacements[0].ApplicationInstanceId.GetValue())
		assert.Empty(t, client.updates)
		assert.Empty(t, client.deletes)
	})
}
