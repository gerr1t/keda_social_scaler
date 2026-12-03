// Package metrics defines the scaler's Prometheus metrics.
package metrics

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

const ns = "keda_social_scaler"

var (
	// Registry holds all scaler metrics plus Go and process collectors.
	Registry = prometheus.NewRegistry()

	Polls = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: ns, Name: "polls_total",
		Help: "Schedule polls by result: success, error, rate_limited, or shared (taken from another replica's snapshot).",
	}, []string{"source", "result"})
	PollDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: ns, Name: "poll_duration_seconds", Help: "Duration of provider API polls.",
		Buckets: []float64{.1, .25, .5, 1, 2.5, 5, 10, 30},
	}, []string{"source"})
	LastSuccess = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "schedule_last_success_timestamp_seconds",
		Help: "Unix time of the schedule currently in use (time() minus this is the schedule age).",
	}, []string{"source"})
	PollInterval = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "poll_interval_seconds",
		Help: "Effective poll interval, including slow-down to stay within the API quota.",
	}, []string{"source"})
	ScheduleEvents = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "schedule_events", Help: "Posts in the cached schedule.",
	}, []string{"source"})
	QuotaRemaining = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "api_quota_remaining", Help: "Remaining provider API calls per rate-limit window.",
	}, []string{"source", "window"})
	QuotaResetSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "api_quota_reset_seconds", Help: "Seconds until the rate-limit window resets (at the last poll).",
	}, []string{"source", "window"})
	LoadLevel = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "load_level", Help: "Current load level per ScaledObject trigger: 0=none, 1=low, 2=medium, 3=high.",
	}, []string{"namespace", "scaledobject", "trigger"})
	DesiredReplicas = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "desired_replicas", Help: "Replica floor reported to KEDA per ScaledObject trigger.",
	}, []string{"namespace", "scaledobject", "trigger"})
	ActiveWindows = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "active_windows", Help: "Scaling windows currently open per ScaledObject trigger.",
	}, []string{"namespace", "scaledobject", "trigger"})
	GRPCRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: ns, Name: "grpc_requests_total", Help: "gRPC requests from KEDA by method and status code.",
	}, []string{"method", "code"})
	BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: ns, Name: "build_info", Help: "Build information; always 1.",
	}, []string{"version", "commit"})
)

func init() {
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		Polls, PollDuration, LastSuccess, PollInterval, ScheduleEvents, QuotaRemaining, QuotaResetSeconds,
		LoadLevel, DesiredReplicas, ActiveWindows, GRPCRequests, BuildInfo,
	)
}

// UnaryInterceptor counts unary gRPC requests.
func UnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	resp, err := h(ctx, req)
	GRPCRequests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
	return resp, err
}

// StreamInterceptor counts streaming gRPC requests when they end.
func StreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	err := h(srv, ss)
	GRPCRequests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
	return err
}
