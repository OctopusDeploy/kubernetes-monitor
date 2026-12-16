//go:build memory_profile

// Sweep load harness. See sweep-load-profile.md for how to run it.

package kwok_integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/argoproj/argo-cd/gitops-engine/v3/pkg/utils/kube"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/octopusdeploy/kubernetes-monitor/internal/cluster"
	pb "github.com/octopusdeploy/kubernetes-monitor/internal/protos"
	"github.com/octopusdeploy/kubernetes-monitor/internal/watcher"
)

type sweepLoadConfig struct {
	// targets is how many Octopus machines share the cluster, and applicationInstances how many application
	// instances are spread across them.
	targets              int
	applicationInstances int
	// Each application instance deploys this many deployments, each of replicas pods.
	deploymentsPerApplicationInstance int
	replicas                          int32
	// backgroundDeployments are in the cluster but deployed by nobody, so the cache holds them and no target
	// monitors them.
	backgroundDeployments int
	// namespaces is how many namespaces the deployments are spread over. An application instance's
	// deployments share one. The cluster cache reads a whole namespace to walk any resource's children, so
	// the size of a namespace matters as much as the size of the cluster.
	namespaces int
	// podPaddingBytes of annotations go on each monitored pod, to bring its manifest towards a real one's size.
	podPaddingBytes int

	// churnPerSecond is how many monitored pods change each second while the sweep runs.
	churnPerSecond int

	// replaceLatency and updateLatency are how long the stand-in for Octopus Server takes to answer.
	replaceLatency time.Duration
	updateLatency  time.Duration
	// serverMaxConcurrent caps how many requests the stand-in works on at once, the rest queueing. Zero
	// means it answers every request after its latency, however many are in flight.
	serverMaxConcurrent int

	updateSendConcurrency int

	api memTestConfig
}

// Small scenario used to validate the harness itself.
func TestSweepLoadProfile_Smoke(t *testing.T) {
	runSweepLoadFeature(t, sweepLoadConfig{
		targets:                           5,
		applicationInstances:              40,
		deploymentsPerApplicationInstance: 2,
		replicas:                          3,
		backgroundDeployments:             50,
		namespaces:                        4,
		podPaddingBytes:                   2 << 10,
		churnPerSecond:                    20,
		replaceLatency:                    time.Second,
		updateLatency:                     20 * time.Millisecond,
		updateSendConcurrency:             10,
		api:                               memTestConfig{createConcurrency: 32, qps: 200, burst: 400},
	})
}

// The customer case the sweep changes were made for, with the cluster at a seventh of its size: 91 Octopus
// machines sharing one cluster, about 700 application instances between them, about 55 resource changes a
// second, and a Server that took about 1.1s per replacement and 85ms per update. The real cluster cache held
// about 700,000 resources; this one holds about 100,000, a third of them monitored, in namespaces of about
// 1,000, which is what the real cluster would have with a namespace per application instance.
func TestSweepLoadProfile_91Targets(t *testing.T) {
	runSweepLoadFeature(t, sweepLoadConfig{
		targets:                           91,
		applicationInstances:              700,
		deploymentsPerApplicationInstance: 3,
		replicas:                          14,
		backgroundDeployments:             4150,
		namespaces:                        100,
		podPaddingBytes:                   8 << 10,
		churnPerSecond:                    55,
		replaceLatency:                    1100 * time.Millisecond,
		updateLatency:                     85 * time.Millisecond,
		updateSendConcurrency:             10,
		api:                               memTestConfig{createConcurrency: 64, qps: 1000, burst: 2000},
	})
}

func runSweepLoadFeature(t *testing.T, cfg sweepLoadConfig) {
	t.Helper()
	t.Logf("sweep load config: %+v", cfg)
	namePrefix := sanitizeName(strings.ToLower(t.Name()))

	feat := features.New("sweep load profile").
		Setup(func(ctx context.Context, t *testing.T, env *envconf.Config) context.Context {
			createLoadStacks(ctx, t, highQPSClient(t, env, cfg.api), env, namePrefix, cfg)
			return ctx
		}).
		Assess("sweep while resources change", func(ctx context.Context, t *testing.T, env *envconf.Config) context.Context {
			profileSweepUnderLoad(ctx, t, env, namePrefix, cfg)
			return ctx
		}).
		Feature()

	testenv.Test(t, feat)
}

func (cfg sweepLoadConfig) monitoredDeployments() int {
	return cfg.applicationInstances * cfg.deploymentsPerApplicationInstance
}

func monitoredName(namePrefix string, i int) string { return fmt.Sprintf("%s-app-%d", namePrefix, i) }

func backgroundName(namePrefix string, i int) string { return fmt.Sprintf("%s-bg-%d", namePrefix, i) }

func loadNamespace(namePrefix string, i int) string { return fmt.Sprintf("%s-ns-%d", namePrefix, i) }

// monitoredNamespace is the namespace of an application instance's deployments.
func (cfg sweepLoadConfig) monitoredNamespace(namePrefix string, applicationInstance int) string {
	return loadNamespace(namePrefix, applicationInstance%cfg.namespaces)
}

// monitoredPodLabel is on the pods of the deployments an application instance deploys.
const monitoredPodLabel = "sweep-load/monitored"

// createLoadStacks creates the monitored and background deployments and waits for their pods to run, so
// that the only changes during the sweep are the ones the test makes.
func createLoadStacks(
	ctx context.Context, t *testing.T, client kubernetes.Interface, env *envconf.Config, namePrefix string,
	cfg sweepLoadConfig,
) {
	t.Helper()
	start := time.Now()

	for i := range cfg.namespaces {
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: loadNamespace(namePrefix, i)}}
		if _, err := client.CoreV1().Namespaces().Create(ctx, namespace, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create namespace %s: %v", namespace.Name, err)
		}
	}
	// Pods can't be created in a namespace until it has its default service account.
	for i := range cfg.namespaces {
		waitForDefaultServiceAccountInNamespace(t, env, loadNamespace(namePrefix, i))
	}

	padding := map[string]string{}
	for i := 0; i < cfg.podPaddingBytes; i += 256 {
		padding[fmt.Sprintf("padding.example.com/%d", i/256)] = strings.Repeat("x", 256)
	}

	total := cfg.monitoredDeployments() + cfg.backgroundDeployments
	sem := make(chan struct{}, cfg.api.createConcurrency)
	var wg sync.WaitGroup
	var failed atomic.Int64
	for i := range total {
		name, annotations := monitoredName(namePrefix, i), padding
		namespace := cfg.monitoredNamespace(namePrefix, i/cfg.deploymentsPerApplicationInstance)
		if i >= cfg.monitoredDeployments() {
			name, annotations = backgroundName(namePrefix, i-cfg.monitoredDeployments()), nil
			namespace = loadNamespace(namePrefix, i%cfg.namespaces)
		}
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := createLoadStack(ctx, client, namespace, name, cfg.replicas, annotations); err != nil {
				failed.Add(1)
				t.Logf("create stack %s: %v", name, err)
			}
		})
	}
	wg.Wait()
	if failed.Load() > 0 {
		t.Fatalf("%d stack creations failed", failed.Load())
	}
	t.Logf("created %d deployments in %d namespaces in %s", total, cfg.namespaces, time.Since(start))

	pods := int64(total) * int64(cfg.replicas)
	settleStart := time.Now()
	for {
		created, running, err := countPods(ctx, client)
		if err != nil {
			t.Fatalf("count pods: %v", err)
		}
		if created == pods && running == pods {
			break
		}
		if time.Since(settleStart) > 30*time.Minute {
			t.Fatalf("%d of %d pods created and %d running after %s", created, pods, running, time.Since(settleStart))
		}
		time.Sleep(2 * time.Second)
	}
	t.Logf("all %d pods running after a further %s (%d resources in all)",
		pods, time.Since(settleStart), int64(total)*2+pods)
}

// countPods counts every pod in the cluster, which has none but the ones these deployments own. It counts
// without reading the pods back, which at this scale would take longer than creating them.
func countPods(ctx context.Context, client kubernetes.Interface) (created, running int64, err error) {
	all, err := client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{Limit: 1})
	if err != nil {
		return 0, 0, err
	}
	created = int64(len(all.Items))
	if all.RemainingItemCount != nil {
		created += *all.RemainingItemCount
	}
	notRunning, err := client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
		FieldSelector: "status.phase!=Running", Limit: 1,
	})
	if err != nil {
		return 0, 0, err
	}
	if len(notRunning.Items) == 0 {
		running = created
	}
	return created, running, nil
}

// createLoadStack creates a Deployment and leaves its ReplicaSet and pods to the cluster's own controllers,
// so the chain is owned the way a real one is. The pods go straight onto the node rather than waiting for
// the scheduler.
func createLoadStack(
	ctx context.Context, client kubernetes.Interface, namespace, name string, replicas int32,
	podAnnotations map[string]string,
) error {
	labels := map[string]string{"app": name}
	if podAnnotations != nil {
		labels[monitoredPodLabel] = "true"
	}
	_, err := client.AppsV1().Deployments(namespace).Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: podAnnotations},
				Spec: corev1.PodSpec{
					NodeName:   "node-1",
					Containers: []corev1.Container{{Name: "c", Image: "nginx"}},
				},
			},
		},
	}, metav1.CreateOptions{})
	return err
}

// monitoredPods lists the pods the application instances own, which the controllers named.
func monitoredPods(ctx context.Context, t *testing.T, client kubernetes.Interface) []types.NamespacedName {
	t.Helper()
	var names []types.NamespacedName
	options := metav1.ListOptions{LabelSelector: monitoredPodLabel, Limit: 5000}
	for {
		list, err := client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, options)
		if err != nil {
			t.Fatalf("list monitored pods: %v", err)
		}
		for i := range list.Items {
			names = append(names, types.NamespacedName{Namespace: list.Items[i].Namespace, Name: list.Items[i].Name})
		}
		if options.Continue = list.Continue; options.Continue == "" {
			return names
		}
	}
}

// fakeServer stands in for Octopus Server: it answers each request after a fixed latency and counts what
// it was sent.
type fakeServer struct {
	pb.UnimplementedLiveStatusServiceServer
	cfg   sweepLoadConfig
	slots chan struct{}

	replacements, updates, deletes atomic.Int64
	bytes                          atomic.Int64
	inFlight, peakInFlight         atomic.Int64
}

type serverCounts struct {
	replacements, updates, deletes, bytes int64
}

func (s *fakeServer) counts() serverCounts {
	return serverCounts{s.replacements.Load(), s.updates.Load(), s.deletes.Load(), s.bytes.Load()}
}

func (c serverCounts) since(earlier serverCounts) serverCounts {
	return serverCounts{
		c.replacements - earlier.replacements, c.updates - earlier.updates,
		c.deletes - earlier.deletes, c.bytes - earlier.bytes,
	}
}

func (s *fakeServer) handle(count *atomic.Int64, request proto.Message, latency time.Duration) {
	inFlight := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for peak := s.peakInFlight.Load(); inFlight > peak && !s.peakInFlight.CompareAndSwap(peak, inFlight); {
		peak = s.peakInFlight.Load()
	}

	if s.slots != nil {
		s.slots <- struct{}{}
		defer func() { <-s.slots }()
	}
	time.Sleep(latency)
	count.Add(1)
	s.bytes.Add(int64(proto.Size(request)))
}

func (s *fakeServer) ReplaceMonitoredResources(
	_ context.Context, request *pb.ReplaceMonitoredResourcesRequest,
) (*pb.ReplaceMonitoredResourcesResponse, error) {
	s.handle(&s.replacements, request, s.cfg.replaceLatency)
	return &pb.ReplaceMonitoredResourcesResponse{}, nil
}

func (s *fakeServer) UpdateMonitoredResources(
	_ context.Context, request *pb.UpdateMonitoredResourcesRequest,
) (*pb.UpdateMonitoredResourcesResponse, error) {
	s.handle(&s.updates, request, s.cfg.updateLatency)
	return &pb.UpdateMonitoredResourcesResponse{}, nil
}

func (s *fakeServer) DeleteChildMonitoredResources(
	_ context.Context, request *pb.DeleteChildMonitoredResourcesRequest,
) (*pb.DeleteChildMonitoredResourcesResponse, error) {
	s.handle(&s.deletes, request, s.cfg.updateLatency)
	return &pb.DeleteChildMonitoredResourcesResponse{}, nil
}

// fixedConnection is a connection.Connection to the one fake server.
type fixedConnection struct{ conn *grpc.ClientConn }

func (c fixedConnection) Get() *grpc.ClientConn { return c.conn }
func (c fixedConnection) Rebuild() error        { return nil }
func (c fixedConnection) Close() error          { return c.conn.Close() }

func startFakeServer(t *testing.T, cfg sweepLoadConfig) (*fakeServer, *grpc.ClientConn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &fakeServer{cfg: cfg}
	if cfg.serverMaxConcurrent > 0 {
		server.slots = make(chan struct{}, cfg.serverMaxConcurrent)
	}
	const maxMessageBytes = 256 << 20
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(maxMessageBytes))
	pb.RegisterLiveStatusServiceServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(maxMessageBytes)),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return server, conn
}

func profileSweepUnderLoad(
	ctx context.Context, t *testing.T, env *envconf.Config, namePrefix string, cfg sweepLoadConfig,
) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, conn := startFakeServer(t, cfg)

	targetList := cluster.NewTargetList(
		t.Context(),
		withQPS(env.Client().RESTConfig(), cfg.api),
		logger,
		watcher.NewDefaultMonitoredResourcesUpdater(fixedConnection{conn}, logger, cfg.updateSendConcurrency),
		nil,
		false,
	)
	seedLoadTargets(ctx, t, targetList, namePrefix, cfg)
	waitForServerToGoQuiet(t, server)

	churnClient := highQPSClient(t, env, cfg.api)
	pods := monitoredPods(ctx, t, churnClient)
	churnCtx, stopChurn := context.WithCancel(ctx)
	defer stopChurn()
	var changesMade atomic.Int64
	go churnMonitoredPods(churnCtx, t, churnClient, pods, cfg, &changesMade)
	// Let the changes reach their steady rate before measuring.
	time.Sleep(10 * time.Second)

	stopProfile := startCPUProfile(t)
	before, changesBefore, sweepStart := server.counts(), changesMade.Load(), time.Now()
	server.peakInFlight.Store(0)

	w := newSweepWatcher(logger, targetList)
	w.UpdateMonitoredResources(ctx, logger, conn)

	sweepTook := time.Since(sweepStart)
	stopProfile()
	stopChurn()
	sent := server.counts().since(before)
	changes := changesMade.Load() - changesBefore
	peakInFlight := server.peakInFlight.Load()

	t.Logf("RESULT sweep of %d application instances across %d targets took %s",
		sent.replacements, cfg.targets, sweepTook.Round(time.Millisecond))
	t.Logf("RESULT during the sweep: %d resource changes made, %d updates and %d deletes received",
		changes, sent.updates, sent.deletes)
	t.Logf("RESULT server received %s; peak requests in flight %d", humanBytes(uint64(sent.bytes)), peakInFlight)

	// Updates still on their way when the sweep ended are the monitor being behind, not changes it merged.
	catchUpStart := time.Now()
	waitForServerToGoQuiet(t, server)
	late := server.counts().since(before).updates - sent.updates
	t.Logf("RESULT after the sweep: %d more updates over %s; %.2f updates per change in all",
		late, (time.Since(catchUpStart) - serverQuietFor).Round(time.Second),
		float64(sent.updates+late)/float64(max(changes, 1)))
	reportRuntimeMemStats(t)

	if int(sent.replacements) != cfg.applicationInstances {
		t.Fatalf("expected %d replacements, the server received %d", cfg.applicationInstances, sent.replacements)
	}
}

// seedLoadTargets deploys every application instance to its target, the way Octopus would. Targets are
// seeded side by side; one target's application instances go one at a time, as its commands would.
func seedLoadTargets(
	ctx context.Context, t *testing.T, targetList *cluster.TargetList, namePrefix string, cfg sweepLoadConfig,
) {
	t.Helper()
	start := time.Now()
	targets := make([]*cluster.Target, cfg.targets)
	for i := range targets {
		target, err := targetList.EnsureTarget(ctx, cluster.ClusterId(fmt.Sprintf("machine-%d", i)))
		if err != nil {
			t.Fatalf("EnsureTarget: %v", err)
		}
		targets[i] = target
	}

	seed := func(applicationInstance int) error {
		desired := map[kube.ResourceKey]*cluster.DesiredResource{}
		for d := range cfg.deploymentsPerApplicationInstance {
			name := monitoredName(namePrefix, applicationInstance*cfg.deploymentsPerApplicationInstance+d)
			resource := mapDeploymentToDesiredResource(appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: cfg.monitoredNamespace(namePrefix, applicationInstance),
				},
			})
			desired[resource.ResourceKey()] = resource
		}
		id := cluster.ApplicationInstanceId(fmt.Sprintf("app-%d", applicationInstance))
		return targets[applicationInstance%cfg.targets].ReplaceDesiredResources(ctx, id, desired, "salt")
	}

	// The first replacement does the cluster cache's initial sync.
	if err := seed(0); err != nil {
		t.Fatalf("ReplaceDesiredResources: %v", err)
	}
	t.Logf("first application instance synced the cluster cache in %s", time.Since(start))

	var wg sync.WaitGroup
	var failed atomic.Int64
	for target := range cfg.targets {
		wg.Go(func() {
			for applicationInstance := target; applicationInstance < cfg.applicationInstances; applicationInstance += cfg.targets {
				if applicationInstance == 0 {
					continue
				}
				if err := seed(applicationInstance); err != nil {
					failed.Add(1)
					t.Logf("ReplaceDesiredResources: %v", err)
				}
			}
		})
	}
	wg.Wait()
	if failed.Load() > 0 {
		t.Fatalf("%d application instances failed to seed", failed.Load())
	}
	t.Logf("seeded %d application instances across %d targets in %s",
		cfg.applicationInstances, cfg.targets, time.Since(start))
}

const serverQuietFor = 5 * time.Second

// waitForServerToGoQuiet waits until the server has received nothing for serverQuietFor.
func waitForServerToGoQuiet(t *testing.T, server *fakeServer) {
	t.Helper()
	start := time.Now()
	quietSince, last := time.Now(), server.counts()
	for time.Since(quietSince) < serverQuietFor {
		time.Sleep(500 * time.Millisecond)
		if now := server.counts(); now != last || server.inFlight.Load() > 0 {
			quietSince, last = time.Now(), now
		}
	}
	t.Logf("server quiet after %s, having received %+v", time.Since(start).Round(time.Second), last)
}

// churnMonitoredPods changes monitored pods at a steady rate until ctx ends.
func churnMonitoredPods(
	ctx context.Context, t *testing.T, client kubernetes.Interface, pods []types.NamespacedName,
	cfg sweepLoadConfig, changesMade *atomic.Int64,
) {
	ticker := time.NewTicker(time.Second / time.Duration(cfg.churnPerSecond))
	defer ticker.Stop()
	for n := 0; ; n++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		pod := pods[rand.IntN(len(pods))]
		patch := fmt.Appendf(nil, `{"metadata":{"annotations":{"churn":"%d"}}}`, n)
		go func() {
			_, err := client.CoreV1().Pods(pod.Namespace).Patch(
				ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{},
			)
			if err == nil {
				changesMade.Add(1)
			} else if ctx.Err() == nil {
				t.Logf("patch %s: %v", pod, err)
			}
		}()
	}
}

func startCPUProfile(t *testing.T) (stop func()) {
	t.Helper()
	if err := os.MkdirAll(memTestOutputDir, 0o755); err != nil {
		t.Fatalf("could not create output dir %s: %v", memTestOutputDir, err)
	}
	filename := filepath.Join(memTestOutputDir,
		fmt.Sprintf("cpu-%s-%s.pprof", sanitizeName(t.Name()), time.Now().UTC().Format("20060102T150405Z")))
	f, err := os.Create(filename)
	if err != nil {
		t.Fatalf("could not create cpu profile %s: %v", filename, err)
	}
	if err := pprof.StartCPUProfile(f); err != nil {
		t.Fatalf("start cpu profile: %v", err)
	}
	return func() {
		pprof.StopCPUProfile()
		_ = f.Close()
		t.Logf("cpu profile of the sweep written: %s", filename)
	}
}
