// Package scaler implements KEDA's ExternalScaler gRPC service.
//
// The scaler exposes one metric per ScaledObject whose value is the desired
// replica count, with a target of 1 (metricType AverageValue). The HPA then
// computes desired = ceil(value / 1) = value, and takes the maximum over all
// triggers, so this trigger acts as a floor next to reactive triggers.
package scaler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/externalscaler"
	"github.com/gerr1t/keda_social_scaler/internal/kube"
	"github.com/gerr1t/keda_social_scaler/internal/metrics"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

// MetricName is reported to KEDA (which prefixes it with the trigger index).
const MetricName = "social-schedule"

// EventRecorder records Kubernetes Events on ScaledObjects.
type EventRecorder interface {
	ScaledObjectEvent(ctx context.Context, namespace, name, eventType, reason, message, dedupKey string, at time.Time) error
}

// Options configures the server.
type Options struct {
	Registry  *source.Registry
	Log       *slog.Logger
	Observer  *kube.Observer // optional
	Recorder  EventRecorder  // optional
	Now       func() time.Time
	Heartbeat time.Duration // interval of the periodic INFO status line
	// StreamInterval is how often StreamIsActive re-evaluates.
	StreamInterval time.Duration
	// AllowedNamespaces restricts which namespaces may use the scaler; empty
	// allows all.
	AllowedNamespaces map[string]bool
	// Done ends open StreamIsActive streams, for a graceful shutdown.
	Done <-chan struct{}
}

// Server implements externalscaler.ExternalScalerServer.
type Server struct {
	externalscaler.UnimplementedExternalScalerServer
	opt Options

	mu     sync.Mutex
	state  map[string]*soState
	setups map[string]setupResult // by hash of the trigger metadata
}

type setupResult struct {
	cfg core.Config
	src *source.Source
}

type soState struct {
	seen          bool
	level         core.Level
	desired       int
	activeIDs     string
	upcomingFP    string
	lastHeartbeat time.Time
	stale         bool
}

// New creates a server.
func New(opt Options) *Server {
	if opt.Now == nil {
		opt.Now = time.Now
	}
	if opt.Heartbeat == 0 {
		opt.Heartbeat = 10 * time.Minute
	}
	if opt.StreamInterval == 0 {
		opt.StreamInterval = 15 * time.Second
	}
	return &Server{opt: opt, state: map[string]*soState{}, setups: map[string]setupResult{}}
}

func (s *Server) IsActive(ctx context.Context, ref *externalscaler.ScaledObjectRef) (*externalscaler.IsActiveResponse, error) {
	d, err := s.evaluate(ctx, ref, "IsActive")
	if err != nil {
		return nil, err
	}
	return &externalscaler.IsActiveResponse{Result: d.Level > core.LevelNone}, nil
}

func (s *Server) StreamIsActive(ref *externalscaler.ScaledObjectRef, stream externalscaler.ExternalScaler_StreamIsActiveServer) error {
	ctx := stream.Context()
	t := time.NewTicker(s.opt.StreamInterval)
	defer t.Stop()
	first, last := true, false
	for {
		d, err := s.evaluate(ctx, ref, "StreamIsActive")
		if err == nil {
			active := d.Level > core.LevelNone
			if first || active != last {
				if err := stream.Send(&externalscaler.IsActiveResponse{Result: active}); err != nil {
					return err
				}
				first, last = false, active
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-s.opt.Done:
			return nil
		case <-t.C:
		}
	}
}

func (s *Server) GetMetricSpec(_ context.Context, ref *externalscaler.ScaledObjectRef) (*externalscaler.GetMetricSpecResponse, error) {
	if _, _, err := s.setup(ref); err != nil {
		s.opt.Log.Error("invalid trigger configuration", "scaledObject", soKey(ref), "error", err.Error())
		return nil, err
	}
	return &externalscaler.GetMetricSpecResponse{MetricSpecs: []*externalscaler.MetricSpec{
		{MetricName: MetricName, TargetSize: 1, TargetSizeFloat: 1},
	}}, nil
}

func (s *Server) GetMetrics(ctx context.Context, req *externalscaler.GetMetricsRequest) (*externalscaler.GetMetricsResponse, error) {
	d, err := s.evaluate(ctx, req.GetScaledObjectRef(), "GetMetrics")
	if err != nil {
		return nil, err
	}
	name := req.GetMetricName()
	if name == "" {
		name = MetricName
	}
	return &externalscaler.GetMetricsResponse{MetricValues: []*externalscaler.MetricValue{
		{MetricName: name, MetricValue: int64(d.Desired), MetricValueFloat: float64(d.Desired)},
	}}, nil
}

// setup parses the trigger metadata and returns the config and the shared
// schedule source. Results are cached per metadata, so KEDA's frequent calls
// do not re-parse the config or rebuild the provider.
func (s *Server) setup(ref *externalscaler.ScaledObjectRef) (core.Config, *source.Source, error) {
	if ref == nil {
		return core.Config{}, nil, status.Error(codes.InvalidArgument, "missing scaledObjectRef")
	}
	if len(s.opt.AllowedNamespaces) > 0 && !s.opt.AllowedNamespaces[ref.GetNamespace()] {
		return core.Config{}, nil, status.Errorf(codes.PermissionDenied,
			"namespace %q is not allowed to use this scaler", ref.GetNamespace())
	}
	h := metaHash(ref.GetScalerMetadata())
	s.mu.Lock()
	r, ok := s.setups[h]
	s.mu.Unlock()
	if ok {
		return r.cfg, r.src, nil
	}
	cfg, err := core.ParseConfig(ref.GetScalerMetadata())
	if err != nil {
		return cfg, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	p, err := providers.New(cfg.Provider, ref.GetScalerMetadata())
	if err != nil {
		return cfg, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	src := s.opt.Registry.Get(p, cfg.MaxHold())
	s.mu.Lock()
	s.setups[h] = setupResult{cfg: cfg, src: src}
	s.mu.Unlock()
	return cfg, src, nil
}

func metaHash(meta map[string]string) string {
	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		fmt.Fprintf(h, "%q=%q;", k, meta[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Server) evaluate(ctx context.Context, ref *externalscaler.ScaledObjectRef, caller string) (core.Decision, error) {
	cfg, src, err := s.setup(ref)
	key := soKey(ref)
	if err != nil {
		s.opt.Log.Error("invalid trigger configuration", "scaledObject", key, "caller", caller, "error", err.Error())
		return core.Decision{}, err
	}
	wctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	events, st, err := src.Events(wctx)
	if err != nil {
		s.opt.Log.Error("no schedule available; KEDA fallback applies", "scaledObject", key, "caller", caller, "error", err.Error())
		return core.Decision{}, status.Error(codes.Unavailable, err.Error())
	}
	now := s.opt.Now()
	d := core.Evaluate(events, cfg, now)
	s.record(ctx, ref, key, triggerID(ref, cfg), caller, cfg, d, st, now)
	return d, nil
}

// record writes the decision log: DEBUG for every evaluation, INFO for level
// changes, changes in planned scaling, and a periodic heartbeat.
//
// State is kept per trigger: a ScaledObject may have several social triggers
// (e.g. two Buffer accounts), and each reports its own floor to KEDA.
func (s *Server) record(ctx context.Context, ref *externalscaler.ScaledObjectRef, key, trigger, caller string,
	cfg core.Config, d core.Decision, st source.Status, now time.Time) {
	log := s.opt.Log.With("scaledObject", key, "trigger", trigger)

	s.mu.Lock()
	state, ok := s.state[key+"#"+trigger]
	if !ok {
		state = &soState{}
		s.state[key+"#"+trigger] = state
	}
	changed := !state.seen || state.level != d.Level || state.desired != d.Desired
	levelChanged := state.level != d.Level
	from, prevIDs := state.level, state.activeIDs
	ids := activeIDs(d.Active)
	state.seen, state.level, state.desired, state.activeIDs = true, d.Level, d.Desired, ids

	planned := plannedScaling(cfg, d.Upcoming)
	upFP := fingerprintPlanned(planned)
	plannedChanged := !ok || upFP != state.upcomingFP
	state.upcomingFP = upFP

	heartbeat := now.Sub(state.lastHeartbeat) >= s.opt.Heartbeat
	if heartbeat || changed {
		state.lastHeartbeat = now
	}
	stale := st.Stale(now)
	staleChanged := stale != state.stale
	state.stale = stale
	s.mu.Unlock()

	labels := []string{ref.GetNamespace(), ref.GetName(), trigger}
	metrics.LoadLevel.WithLabelValues(labels...).Set(float64(d.Level))
	metrics.DesiredReplicas.WithLabelValues(labels...).Set(float64(d.Desired))
	metrics.ActiveWindows.WithLabelValues(labels...).Set(float64(len(d.Active)))
	if levelChanged {
		s.recordEvent(ref, trigger, cfg, d, from, prevIDs, ids, now)
	}

	active := make([]core.WindowLog, 0, len(d.Active))
	for _, w := range d.Active {
		active = append(active, w.Log())
	}
	attrs := []any{
		"loadLevel", d.Level.String(), "factor", d.Factor, "baselineReplicas", cfg.BaselineReplicas,
		"desiredReplicas", d.Desired, "activeWindows", active,
		"scheduleAge", st.Age(now).Round(time.Second).String(),
	}
	needObserve := changed || heartbeat || log.Enabled(ctx, slog.LevelDebug)
	if s.opt.Observer != nil && needObserve {
		octx, cancel := context.WithTimeout(ctx, 3*time.Second)
		obs, err := s.opt.Observer.Observe(octx, ref.GetNamespace(), ref.GetName())
		cancel()
		if err != nil {
			attrs = append(attrs, "observeError", err.Error())
		} else {
			attrs = append(attrs, "observed", obs)
		}
	}

	if changed {
		msg := "load level changed"
		if !ok {
			msg = "first evaluation"
		}
		log.Info(msg, append(attrs, "previousLoadLevel", from.String(), "caller", caller)...)
	} else if heartbeat {
		log.Info("status", append(attrs, "nextPlanned", firstN(planned, 3))...)
	}
	if plannedChanged {
		log.Info("planned scaling", "planned", planned)
	}
	if staleChanged {
		if stale {
			log.Warn("schedule is stale; using last known schedule", "scheduleAge", st.Age(now).Round(time.Second).String(),
				"lastError", errString(st.LastError))
		} else {
			log.Info("schedule is fresh again")
		}
	}
	skipped := d.Skipped
	log.Debug("evaluation", append(attrs, "caller", caller, "upcoming", len(d.Upcoming), "skipped", skipped)...)
}

// recordEvent writes a Kubernetes Event for a load level change. It runs in
// the background so KEDA's call is never slowed down by the API server.
func (s *Server) recordEvent(ref *externalscaler.ScaledObjectRef, trigger string, cfg core.Config, d core.Decision,
	from core.Level, prevIDs, ids string, now time.Time) {
	if s.opt.Recorder == nil {
		return
	}
	var reason, msg, dedup string
	switch {
	case d.Level == core.LevelNone:
		reason = "ScaleWindowClosed"
		msg = fmt.Sprintf("Load level %s -> none: replica floor back to %d; normal scaling takes over", from, d.Desired)
		dedup = "closed/" + trigger + "/" + prevIDs
	case from == core.LevelNone:
		reason = "ScaleWindowOpened"
		dedup = "opened/" + trigger + "/" + d.Level.String() + "/" + ids
	default:
		reason = "LoadLevelChanged"
		dedup = "changed/" + trigger + "/" + from.String() + "/" + d.Level.String() + "/" + ids
	}
	if d.Level > core.LevelNone {
		w := d.Active[0]
		msg = fmt.Sprintf("Load level %s: replica floor %d (baseline %d x factor %g) for %s post %s, published %s, held until %s",
			d.Level, d.Desired, cfg.BaselineReplicas, d.Factor, w.Event.Provider, w.Event.ID,
			w.Event.PublishAt.UTC().Format(time.RFC3339), w.End.UTC().Format(time.RFC3339))
		if len(d.Active) > 1 {
			msg += fmt.Sprintf(" (+%d overlapping)", len(d.Active)-1)
		}
	}
	msg = "Trigger " + trigger + ": " + msg
	ns, name, log := ref.GetNamespace(), ref.GetName(), s.opt.Log
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.opt.Recorder.ScaledObjectEvent(ctx, ns, name, "Normal", reason, msg, dedup, now); err != nil {
			log.Warn("could not record Kubernetes event", "scaledObject", ns+"/"+name, "reason", reason, "error", err.Error())
		}
	}()
}

func activeIDs(ws []core.Window) string {
	ids := make([]string, 0, len(ws))
	for _, w := range ws {
		ids = append(ids, w.Event.Provider+":"+w.Event.ID)
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// Planned is one future scale-up, for logs.
type Planned struct {
	PostID          string    `json:"postId"`
	Provider        string    `json:"provider"`
	Service         string    `json:"service,omitempty"`
	Level           string    `json:"loadLevel"`
	DesiredReplicas int       `json:"desiredReplicas"`
	ScaleUpAt       time.Time `json:"scaleUpAt"`
	PublishAt       time.Time `json:"publishAt"`
	HoldUntil       time.Time `json:"holdUntil"`
}

func plannedScaling(cfg core.Config, upcoming []core.Window) []Planned {
	out := []Planned{}
	for _, w := range upcoming {
		if w.Level == core.LevelNone {
			continue
		}
		desired := int(math.Ceil(float64(cfg.BaselineReplicas) * cfg.Factors[w.Level]))
		if cfg.MaxReplicas > 0 && desired > cfg.MaxReplicas {
			desired = cfg.MaxReplicas
		}
		out = append(out, Planned{
			PostID: w.Event.ID, Provider: w.Event.Provider, Service: w.Event.Service, Level: w.Level.String(),
			DesiredReplicas: desired, ScaleUpAt: w.Start, PublishAt: w.Event.PublishAt, HoldUntil: w.End,
		})
	}
	return out
}

func fingerprintPlanned(p []Planned) string {
	var b strings.Builder
	for _, x := range p {
		b.WriteString(x.PostID + x.Level + x.ScaleUpAt.String() + x.HoldUntil.String() + ";")
	}
	return b.String()
}

func firstN(p []Planned, n int) []Planned {
	if len(p) > n {
		return p[:n]
	}
	return p
}

// triggerID names one trigger of a ScaledObject in logs, events and metrics:
// the provider plus a short hash of the trigger metadata, e.g. "buffer-3f2a9c1d".
func triggerID(ref *externalscaler.ScaledObjectRef, cfg core.Config) string {
	return cfg.Provider + "-" + metaHash(ref.GetScalerMetadata())[:8]
}

func soKey(ref *externalscaler.ScaledObjectRef) string {
	if ref == nil {
		return "?"
	}
	return ref.GetNamespace() + "/" + ref.GetName()
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
