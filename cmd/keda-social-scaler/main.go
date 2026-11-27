// Command keda-social-scaler runs the KEDA external scaler gRPC server.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/gerr1t/keda_social_scaler/internal/externalscaler"
	"github.com/gerr1t/keda_social_scaler/internal/kube"
	"github.com/gerr1t/keda_social_scaler/internal/logging"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
	"github.com/gerr1t/keda_social_scaler/internal/providers/buffer"
	"github.com/gerr1t/keda_social_scaler/internal/providers/mock"
	"github.com/gerr1t/keda_social_scaler/internal/scaler"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

var version = "dev"

func main() {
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

	providers.Register(buffer.Name, buffer.Factory(log))
	providers.Register(mock.Name, mock.Factory(time.Now))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var obs *kube.Observer
	if strings.EqualFold(env("OBSERVE_TARGETS", "true"), "true") {
		if obs, err = kube.InCluster(); err != nil {
			log.Warn("target observation disabled", "reason", err.Error())
			obs = nil
		}
	}

	srv := scaler.New(scaler.Options{
		Registry:  source.NewRegistry(ctx, log, lookBack, horizon, time.Now),
		Log:       log,
		Observer:  obs,
		Heartbeat: heartbeat,
	})

	grpcAddr, httpAddr := env("GRPC_ADDR", ":9090"), env("HTTP_ADDR", ":8080")
	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	gs := grpc.NewServer()
	externalscaler.RegisterExternalScalerServer(gs, srv)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	hs := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	log.Info("keda-social-scaler starting", "version", version, "grpcAddr", grpcAddr, "httpAddr", httpAddr,
		"providers", providers.Names(), "logLevel", env("LOG_LEVEL", "info"), "logFile", os.Getenv("LOG_FILE"),
		"scheduleLookBack", lookBack.String(), "scheduleHorizon", horizon.String(), "observeTargets", obs != nil)

	errc := make(chan error, 2)
	go func() { errc <- gs.Serve(lis) }()
	go func() {
		if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err = <-errc:
		log.Error("server failed", "error", err.Error())
	}
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = hs.Shutdown(sctx)
	gs.GracefulStop()
	return err
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func duration(k, def string) (time.Duration, error) {
	d, err := time.ParseDuration(env(k, def))
	if err != nil {
		return 0, fmt.Errorf("%s: %w", k, err)
	}
	return d, nil
}
