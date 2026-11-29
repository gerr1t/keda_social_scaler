package scaler

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/externalscaler"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
	"github.com/gerr1t/keda_social_scaler/internal/providers/mock"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

func TestServerWithMockProvider(t *testing.T) {
	base := time.Date(2026, 11, 30, 19, 0, 0, 0, time.UTC)
	var offset atomic.Int64
	clock := func() time.Time { return base.Add(time.Duration(offset.Load())) }
	providers.Register(mock.Name, mock.Factory(func() time.Time { return base }))

	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := New(Options{Registry: source.NewRegistry(ctx, log, source.RegistryOptions{LookBack: 6 * time.Hour, Horizon: 48 * time.Hour, Now: clock}), Log: log, Now: clock})

	ref := &externalscaler.ScaledObjectRef{Name: "shop", Namespace: "demo", ScalerMetadata: map[string]string{
		"provider": "mock", "mock.events": "+60m=load:high", "baselineReplicas": "2",
	}}

	spec, err := srv.GetMetricSpec(ctx, ref)
	if err != nil || spec.MetricSpecs[0].TargetSize != 1 {
		t.Fatalf("spec: %v %v", spec, err)
	}
	check := func(at time.Duration, want int64, active bool) {
		t.Helper()
		offset.Store(int64(at))
		m, err := srv.GetMetrics(ctx, &externalscaler.GetMetricsRequest{ScaledObjectRef: ref, MetricName: "s0-social-schedule"})
		if err != nil {
			t.Fatal(err)
		}
		if got := m.MetricValues[0].MetricValue; got != want || m.MetricValues[0].MetricName != "s0-social-schedule" {
			t.Errorf("at +%v: metric %d, want %d", at, got, want)
		}
		a, _ := srv.IsActive(ctx, ref)
		if a.Result != active {
			t.Errorf("at +%v: active %v, want %v", at, a.Result, active)
		}
	}
	check(0, 2, false)
	check(50*time.Minute, 20, true) // lead time 10m before +60m
	check(180*time.Minute, 20, true)
	check(181*time.Minute, 2, false)

	logs := buf.String()
	if strings.Contains(logs, `"level":"none"`) || strings.Contains(logs, `"level":"high"`) {
		t.Error("load level must not overwrite the log level key")
	}
	for _, want := range []string{`"msg":"planned scaling"`, `"msg":"load level changed"`, `"msg":"evaluation"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs missing %s", want)
		}
	}
}

func TestServerInvalidConfig(t *testing.T) {
	log := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	srv := New(Options{Registry: source.NewRegistry(context.Background(), log, source.RegistryOptions{LookBack: time.Hour, Horizon: time.Hour}), Log: log})
	_, err := srv.GetMetricSpec(context.Background(), &externalscaler.ScaledObjectRef{
		ScalerMetadata: map[string]string{"provider": "nope"},
	})
	if err == nil {
		t.Fatal("expected error for unknown provider")
	}
}
