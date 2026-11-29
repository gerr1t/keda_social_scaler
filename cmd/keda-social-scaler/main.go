// Command keda-social-scaler runs the KEDA external scaler gRPC server.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/gerr1t/keda_social_scaler/internal/externalscaler"
	"github.com/gerr1t/keda_social_scaler/internal/kube"
	"github.com/gerr1t/keda_social_scaler/internal/logging"
	"github.com/gerr1t/keda_social_scaler/internal/metrics"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
	"github.com/gerr1t/keda_social_scaler/internal/providers/buffer"
	"github.com/gerr1t/keda_social_scaler/internal/providers/mock"
	"github.com/gerr1t/keda_social_scaler/internal/scaler"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

// Set at build time with -ldflags "-X main.version=... -X main.commit=... -X main.buildDate=...".
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "--version") {
		fmt.Printf("keda-social-scaler %s (commit %s, built %s)\n", version, commit, buildDate)
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	maxMB, err := strconv.Atoi(env("LOG_FILE_MAX_MB", "50"))
	if err != nil {
		return fmt.Errorf("LOG_FILE_MAX_MB: %w", err)
	}
	log, closer, err := logging.Setup(env("LOG_LEVEL", "info"), os.Getenv("LOG_FILE"), int64(maxMB)<<20)
	if err != nil {
		return err
	}
	defer closer.Close()

	lookBack, err := duration("SCHEDULE_LOOKBACK", "6h")
	if err != nil {
		return err
	}
	horizon, err := duration("SCHEDULE_HORIZON", "168h")
	if err != nil {
		return err
	}
	heartbeat, err := duration("HEARTBEAT_INTERVAL", "10m")
	if err != nil {
		return err
	}
	shutdownDelay, err := duration("SHUTDOWN_DELAY", "5s")
	if err != nil {
		return err
	}

	providers.Register(buffer.Name, buffer.Factory(log))
	providers.Register(mock.Name, mock.Factory(time.Now))
	metrics.BuildInfo.WithLabelValues(version, commit).Set(1)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Kubernetes integrations are optional: without a cluster the scaler
	// still works (e.g. locally with the mock provider).
	kc, kerr := kube.InCluster()
	var (
		obs   *kube.Observer
		rec   scaler.EventRecorder
		store source.Store
	)
	if kerr != nil {
		log.Info("not running in a cluster; snapshots, events and target observation are off", "reason", kerr.Error())
	} else {
		if boolEnv("OBSERVE_TARGETS", false) {
			obs = kube.NewObserver(kc)
		}
		if boolEnv("RECORD_EVENTS", true) {
			rec = kube.NewRecorder(kc)
		}
		if boolEnv("SNAPSHOT_CONFIGMAPS", true) {
			store = kube.NewConfigMapStore(kc, env("SNAPSHOT_PREFIX", "keda-social-scaler-schedule"))
		}
	}

	done := make(chan struct{})
	srv := scaler.New(scaler.Options{
		Registry:          source.NewRegistry(ctx, log, source.RegistryOptions{LookBack: lookBack, Horizon: horizon, Store: store}),
		Log:               log,
		Observer:          obs,
		Recorder:          rec,
		Heartbeat:         heartbeat,
		AllowedNamespaces: set(os.Getenv("ALLOWED_NAMESPACES")),
		Done:              done,
	})

	grpcOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(metrics.UnaryInterceptor),
		grpc.ChainStreamInterceptor(metrics.StreamInterceptor),
	}
	tlsMode := "off"
	if cert := os.Getenv("TLS_CERT_FILE"); cert != "" {
		creds, mode, err := serverTLS(cert, os.Getenv("TLS_KEY_FILE"), os.Getenv("TLS_CA_FILE"))
		if err != nil {
			return err
		}
		grpcOpts, tlsMode = append(grpcOpts, grpc.Creds(creds)), mode
	}

	grpcAddr, httpAddr := env("GRPC_ADDR", ":9090"), env("HTTP_ADDR", ":8080")
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	gs := grpc.NewServer(grpcOpts...)
	externalscaler.RegisterExternalScalerServer(gs, srv)
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus("externalscaler.ExternalScaler", healthpb.HealthCheckResponse_SERVING)

	var shuttingDown atomic.Bool
	mux := http.NewServeMux()
	// Liveness: the process answers.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	// Readiness: stays ready while the scaler serves a (possibly stale)
	// schedule; staleness is reported in logs and metrics instead, because an
	// unready scaler makes KEDA fall back, which is worse than an old schedule.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if shuttingDown.Load() {
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"version": version, "commit": commit, "buildDate": buildDate})
	})
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	httpSrv := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	log.Info("keda-social-scaler starting", "version", version, "commit", commit, "buildDate", buildDate,
		"grpcAddr", grpcAddr, "httpAddr", httpAddr, "tls", tlsMode,
		"providers", providers.Names(), "logLevel", env("LOG_LEVEL", "info"), "logFile", os.Getenv("LOG_FILE"),
		"scheduleLookBack", lookBack.String(), "scheduleHorizon", horizon.String(),
		"observeTargets", obs != nil, "recordEvents", rec != nil, "snapshots", store != nil,
		"allowedNamespaces", os.Getenv("ALLOWED_NAMESPACES"))

	errc := make(chan error, 2)
	go func() { errc <- gs.Serve(lis) }()
	go func() {
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("shutting down", "delay", shutdownDelay.String())
	case err = <-errc:
		log.Error("server failed", "error", err.Error())
	}

	// Become unready first so Kubernetes stops routing KEDA to this pod,
	// then end streams and drain in-flight calls.
	shuttingDown.Store(true)
	hs.Shutdown()
	if err == nil {
		time.Sleep(shutdownDelay)
	}
	close(done)
	stopped := make(chan struct{})
	go func() { gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		log.Warn("forcing gRPC stop")
		gs.Stop()
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(sctx)
	log.Info("stopped")
	return err
}

// serverTLS builds gRPC server credentials. With a CA file, client
// certificates are required (mTLS); KEDA sends one when the trigger sets
// tlsClientCert/tlsClientKey.
func serverTLS(certFile, keyFile, caFile string) (credentials.TransportCredentials, string, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, "", fmt.Errorf("TLS_CERT_FILE/TLS_KEY_FILE: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	mode := "tls"
	if caFile != "" {
		ca, err := os.ReadFile(caFile) //nolint:gosec // path is set by the operator (TLS_CA_FILE)
		if err != nil {
			return nil, "", fmt.Errorf("TLS_CA_FILE: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca) {
			return nil, "", errors.New("TLS_CA_FILE: no certificates found")
		}
		cfg.ClientCAs, cfg.ClientAuth, mode = pool, tls.RequireAndVerifyClientCert, "mtls"
	}
	return credentials.NewTLS(cfg), mode, nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func boolEnv(k string, def bool) bool {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn("ignoring invalid boolean", "env", k, "value", v)
		return def
	}
	return b
}

func set(csv string) map[string]bool {
	m := map[string]bool{}
	for _, v := range strings.Split(csv, ",") {
		if v = strings.TrimSpace(v); v != "" {
			m[v] = true
		}
	}
	return m
}

func duration(k, def string) (time.Duration, error) {
	d, err := time.ParseDuration(env(k, def))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", k, err)
	}
	return d, nil
}
