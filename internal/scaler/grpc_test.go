package scaler

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/gerr1t/keda_social_scaler/internal/externalscaler"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
	"github.com/gerr1t/keda_social_scaler/internal/providers/mock"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

type fakeRecorder struct {
	mu      sync.Mutex
	reasons []string
}

func (f *fakeRecorder) ScaledObjectEvent(_ context.Context, _, _, _, reason, _, _ string, _ time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reasons = append(f.reasons, reason)
	return nil
}

func (f *fakeRecorder) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.reasons...)
}

// TestGRPCEndToEnd runs the scaler behind a real gRPC server (in memory) and
// talks to it the way KEDA does.
func TestGRPCEndToEnd(t *testing.T) {
	base := time.Date(2026, 11, 30, 19, 0, 0, 0, time.UTC)
	var offset atomic.Int64
	clock := func() time.Time { return base.Add(time.Duration(offset.Load())) }
	providers.Register(mock.Name, mock.Factory(func() time.Time { return base }))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	rec := &fakeRecorder{}
	done := make(chan struct{})
	srv := New(Options{
		Registry: source.NewRegistry(ctx, log, source.RegistryOptions{LookBack: 6 * time.Hour, Horizon: 48 * time.Hour, Now: clock}),
		Log:      log, Now: clock, Recorder: rec, StreamInterval: 10 * time.Millisecond,
		AllowedNamespaces: map[string]bool{"shop": true},
		Done:              done,
	})

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	externalscaler.RegisterExternalScalerServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := externalscaler.NewExternalScalerClient(conn)

	meta := map[string]string{"provider": "mock", "mock.events": "+30m=load:medium; +40m=load:high", "baselineReplicas": "3", "maxReplicas": "25"}
	ref := &externalscaler.ScaledObjectRef{Name: "web", Namespace: "shop", ScalerMetadata: meta}

	metric := func(at time.Duration) int64 {
		t.Helper()
		offset.Store(int64(at))
		r, err := client.GetMetrics(ctx, &externalscaler.GetMetricsRequest{ScaledObjectRef: ref, MetricName: "s0-social-schedule"})
		if err != nil {
			t.Fatal(err)
		}
		return r.MetricValues[0].MetricValue
	}
	if got := metric(0); got != 3 {
		t.Errorf("before window: %d, want baseline 3", got)
	}
	if got := metric(20 * time.Minute); got != 15 {
		t.Errorf("medium window: %d, want 3×5=15", got)
	}
	if got := metric(31 * time.Minute); got != 25 {
		t.Errorf("high overlaps medium: %d, want 3×10=30 capped at 25", got)
	}
	if got := metric(200 * time.Minute); got != 3 {
		t.Errorf("after hold: %d, want 3", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(rec.got()) < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	want := []string{"ScaleWindowOpened", "LoadLevelChanged", "ScaleWindowClosed"}
	if got := rec.got(); len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Errorf("events %v, want %v", got, want)
	}

	// Other namespaces are refused.
	_, err = client.GetMetricSpec(ctx, &externalscaler.ScaledObjectRef{Name: "x", Namespace: "other", ScalerMetadata: meta})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("other namespace: %v, want PermissionDenied", err)
	}

	// StreamIsActive pushes changes and ends on shutdown.
	offset.Store(0)
	stream, err := client.StreamIsActive(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := stream.Recv(); err != nil || r.Result {
		t.Fatalf("first stream value: %v %v", r, err)
	}
	offset.Store(int64(25 * time.Minute))
	if r, err := stream.Recv(); err != nil || !r.Result {
		t.Fatalf("stream should report active: %v %v", r, err)
	}
	close(done)
	if _, err := stream.Recv(); err == nil {
		t.Error("stream should end on shutdown")
	}
}

// TestTriggersKeepTheirOwnState: two social triggers on one ScaledObject (one
// in a window, one not) must not flip each other's level, which used to log
// "load level changed" and record Opened/Closed events on every evaluation.
func TestTriggersKeepTheirOwnState(t *testing.T) {
	base := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	clock := func() time.Time { return base.Add(20 * time.Minute) }
	providers.Register(mock.Name, mock.Factory(func() time.Time { return base }))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	rec := &fakeRecorder{}
	srv := New(Options{
		Registry: source.NewRegistry(ctx, log, source.RegistryOptions{LookBack: 6 * time.Hour, Horizon: 48 * time.Hour, Now: clock}),
		Log:      log, Now: clock, Recorder: rec,
	})

	inWindow := &externalscaler.ScaledObjectRef{Name: "web", Namespace: "shop",
		ScalerMetadata: map[string]string{"provider": "mock", "mock.events": "+30m=load:medium", "baselineReplicas": "2"}}
	idle := &externalscaler.ScaledObjectRef{Name: "web", Namespace: "shop",
		ScalerMetadata: map[string]string{"provider": "mock", "mock.events": "+300m=load:low", "baselineReplicas": "2"}}

	for range 5 {
		for ref, want := range map[*externalscaler.ScaledObjectRef]int64{inWindow: 10, idle: 2} {
			r, err := srv.GetMetrics(ctx, &externalscaler.GetMetricsRequest{ScaledObjectRef: ref})
			if err != nil {
				t.Fatal(err)
			}
			if got := r.MetricValues[0].MetricValue; got != want {
				t.Errorf("metric %d, want %d", got, want)
			}
		}
	}

	time.Sleep(100 * time.Millisecond) // events are recorded asynchronously
	if got := rec.got(); len(got) != 1 || got[0] != "ScaleWindowOpened" {
		t.Errorf("events %v, want one ScaleWindowOpened", got)
	}
	if n := bytes.Count(logs.Bytes(), []byte(`"msg":"load level changed"`)); n != 0 {
		t.Errorf("%d load level changes logged, want 0 (first evaluations only)", n)
	}
}
