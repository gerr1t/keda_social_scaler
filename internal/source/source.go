// Package source polls providers in the background and caches their schedule.
// Polling a provider is decoupled from KEDA asking for metrics: KEDA's calls
// are evaluated against the cache using the current time, so a window that
// opens between two provider polls is still honoured on time.
package source

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

// Status describes the freshness of a cached schedule.
type Status struct {
	LastSuccess  time.Time
	LastError    error
	PollInterval time.Duration
}

// Age is how old the cached schedule is.
func (s Status) Age(now time.Time) time.Duration { return now.Sub(s.LastSuccess) }

// Stale is true when the last successful poll is more than three intervals ago.
func (s Status) Stale(now time.Time) bool { return s.Age(now) > 3*s.PollInterval }

// Source is one provider account with its cached schedule.
type Source struct {
	p        providers.Provider
	log      *slog.Logger
	lookBack time.Duration
	horizon  time.Duration
	now      func() time.Time

	first chan struct{}

	mu          sync.RWMutex
	events      []core.LoadEvent
	lastSuccess time.Time
	lastErr     error
	fingerprint string
}

func (s *Source) run(ctx context.Context) {
	s.poll(ctx)
	close(s.first)
	t := time.NewTicker(s.p.PollInterval())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.poll(ctx)
		}
	}
}

func (s *Source) poll(ctx context.Context) {
	now := s.now()
	from, to := now.Add(-s.lookBack), now.Add(s.horizon)
	pctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	start := time.Now()
	events, err := s.p.Fetch(pctx, from, to)

	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.lastErr = err
		age := "never"
		if !s.lastSuccess.IsZero() {
			age = now.Sub(s.lastSuccess).Round(time.Second).String()
		}
		s.log.Warn("schedule poll failed; keeping last known schedule", "error", err.Error(), "lastSuccessAge", age)
		return
	}
	s.events, s.lastSuccess, s.lastErr = events, now, nil
	fp := fingerprint(events)
	attrs := []any{"events", len(events), "from", from, "to", to, "durationMs", time.Since(start).Milliseconds()}
	if fp != s.fingerprint {
		s.fingerprint = fp
		s.log.Info("schedule changed", append(attrs, "schedule", events)...)
	} else {
		s.log.Debug("schedule polled, unchanged", attrs...)
	}
}

// Events returns the cached schedule, waiting for the first poll if needed.
func (s *Source) Events(ctx context.Context) ([]core.LoadEvent, Status, error) {
	select {
	case <-s.first:
	case <-ctx.Done():
		return nil, Status{}, errors.New("waiting for first schedule poll: " + ctx.Err().Error())
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Status{LastSuccess: s.lastSuccess, LastError: s.lastErr, PollInterval: s.p.PollInterval()}
	if s.lastSuccess.IsZero() {
		return nil, st, errors.New("no successful schedule poll yet: " + errString(s.lastErr))
	}
	return s.events, st, nil
}

func fingerprint(events []core.LoadEvent) string {
	b, _ := json.Marshal(events)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func errString(err error) string {
	if err == nil {
		return "unknown"
	}
	return err.Error()
}

// Registry shares one Source per provider key across ScaledObjects.
type Registry struct {
	ctx      context.Context
	log      *slog.Logger
	lookBack time.Duration
	horizon  time.Duration
	now      func() time.Time

	mu      sync.Mutex
	sources map[string]*Source
}

// NewRegistry creates a registry. lookBack must exceed the longest hold time
// so that published posts keep counting; horizon controls how far ahead the
// schedule is fetched (and logged).
func NewRegistry(ctx context.Context, log *slog.Logger, lookBack, horizon time.Duration, now func() time.Time) *Registry {
	return &Registry{ctx: ctx, log: log, lookBack: lookBack, horizon: horizon, now: now, sources: map[string]*Source{}}
}

// Get returns the Source for p's key, starting a poller on first use. When a
// Source already exists, the passed provider is discarded.
func (r *Registry) Get(p providers.Provider) *Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.sources[p.Key()]; ok {
		return s
	}
	s := &Source{
		p: p, lookBack: r.lookBack, horizon: r.horizon, now: r.now, first: make(chan struct{}),
		log: r.log.With("source", p.Name(), "pollInterval", p.PollInterval().String()),
	}
	r.sources[p.Key()] = s
	s.log.Info("starting schedule poller")
	go s.run(r.ctx)
	return s
}
