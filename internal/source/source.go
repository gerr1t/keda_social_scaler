// Package source polls providers in the background and caches their schedule.
// Polling a provider is decoupled from KEDA asking for metrics: KEDA's calls
// are evaluated against the cache using the current time, so a window that
// opens between two provider polls is still honoured on time.
//
// Scheduler APIs have small quotas (Buffer Essentials: 3,000 calls per 30
// days), so the poller
//   - shares one poller per provider account across ScaledObjects,
//   - optionally shares the schedule between scaler replicas through a
//     snapshot store (a replica skips its own API call when another replica
//     polled recently), which also restores the schedule after a restart,
//   - slows down when the provider reports that its quota is running out,
//   - honours Retry-After on rate-limit errors.
package source

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/metrics"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

// lookBackMargin is added to the longest hold time a ScaledObject asks for,
// so a published post stays in the fetched range for its whole window.
const lookBackMargin = 15 * time.Minute

// quotaHeadroom slows polling a bit more than strictly needed, leaving room
// for other API clients on the same account.
const quotaHeadroom = 1.2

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

// Snapshot is a persisted schedule, shared between replicas and restarts.
type Snapshot struct {
	Key     string           `json:"key"`
	SavedAt time.Time        `json:"savedAt"`
	From    time.Time        `json:"from"`
	To      time.Time        `json:"to"`
	Events  []core.LoadEvent `json:"events"`
}

// Store persists snapshots. Load returns nil, nil when there is none.
type Store interface {
	Load(ctx context.Context, key string) (*Snapshot, error)
	Save(ctx context.Context, s Snapshot) error
}

// Source is one provider account with its cached schedule.
type Source struct {
	p       providers.Provider
	log     *slog.Logger
	store   Store
	horizon time.Duration
	now     func() time.Time
	label   string

	first   chan struct{}
	refresh chan struct{}

	mu          sync.RWMutex
	lookBack    time.Duration
	interval    time.Duration // effective interval (>= provider interval)
	events      []core.LoadEvent
	lastSuccess time.Time
	lastErr     error
	fingerprint string
	slowedBy    string // quota window that currently slows polling
}

func (s *Source) run(ctx context.Context) {
	s.restore(ctx)
	delay := s.poll(ctx)
	close(s.first)
	t := time.NewTimer(jitter(delay))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.refresh:
			t.Stop() // Go >= 1.23 timers: no stale value to drain
		case <-t.C:
		}
		t.Reset(jitter(s.poll(ctx)))
	}
}

// restore loads a persisted snapshot so a restarted scaler has a schedule
// even when the provider is unreachable.
func (s *Source) restore(ctx context.Context) {
	if s.store == nil {
		return
	}
	snap, err := s.loadSnapshot(ctx)
	if err != nil {
		s.log.Warn("could not load schedule snapshot", "error", err.Error())
		return
	}
	if snap == nil {
		return
	}
	s.mu.Lock()
	s.adopt(snap)
	s.mu.Unlock()
	s.log.Info("restored schedule snapshot", "savedAt", snap.SavedAt, "events", len(snap.Events))
}

func (s *Source) loadSnapshot(ctx context.Context) (*Snapshot, error) {
	lctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	snap, err := s.store.Load(lctx, s.p.Key())
	if err != nil || snap == nil || snap.Key != s.p.Key() {
		return nil, err
	}
	return snap, nil
}

// adopt installs a snapshot; callers hold s.mu.
func (s *Source) adopt(snap *Snapshot) {
	s.events, s.lastSuccess = snap.Events, snap.SavedAt
	s.fingerprint = fingerprint(snap.Events)
	metrics.LastSuccess.WithLabelValues(s.label).Set(float64(snap.SavedAt.Unix()))
	metrics.ScheduleEvents.WithLabelValues(s.label).Set(float64(len(snap.Events)))
}

// poll refreshes the schedule and returns the delay until the next poll.
func (s *Source) poll(ctx context.Context) time.Duration {
	now := s.now()
	s.mu.RLock()
	lookBack, interval := s.lookBack, s.interval
	s.mu.RUnlock()
	from, to := now.Add(-lookBack), now.Add(s.horizon)

	// Another replica may have polled moments ago: use its result.
	if s.store != nil {
		if snap, err := s.loadSnapshot(ctx); err == nil && snap != nil {
			age := now.Sub(snap.SavedAt)
			s.mu.RLock()
			newer := snap.SavedAt.After(s.lastSuccess)
			s.mu.RUnlock()
			if newer && age >= 0 && age < interval*9/10 && !snap.From.After(from) {
				s.mu.Lock()
				changed := fingerprint(snap.Events) != s.fingerprint
				s.adopt(snap)
				s.lastErr = nil
				s.mu.Unlock()
				metrics.Polls.WithLabelValues(s.label, "shared").Inc()
				s.logSchedule(changed, "shared snapshot", snap.Events, from, to, 0)
				return interval - age
			}
		}
	}

	pctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	start := time.Now()
	events, err := s.p.Fetch(pctx, from, to)
	metrics.PollDuration.WithLabelValues(s.label).Observe(time.Since(start).Seconds())
	s.recordQuota()

	if err != nil {
		result, next := "error", interval
		var ra providers.RetryAfterError
		if errors.As(err, &ra) {
			result = "rate_limited"
			if ra.RetryAfter() > next {
				next = ra.RetryAfter()
			}
		}
		metrics.Polls.WithLabelValues(s.label, result).Inc()
		s.mu.Lock()
		s.lastErr = err
		age := "never"
		if !s.lastSuccess.IsZero() {
			age = now.Sub(s.lastSuccess).Round(time.Second).String()
		}
		s.mu.Unlock()
		s.log.Warn("schedule poll failed; keeping last known schedule", "error", err.Error(),
			"lastSuccessAge", age, "nextPollIn", next.Round(time.Second).String())
		return next
	}
	metrics.Polls.WithLabelValues(s.label, "success").Inc()

	s.mu.Lock()
	fp := fingerprint(events)
	changed := fp != s.fingerprint
	s.events, s.lastSuccess, s.lastErr, s.fingerprint = events, now, nil, fp
	s.mu.Unlock()
	metrics.LastSuccess.WithLabelValues(s.label).Set(float64(now.Unix()))
	metrics.ScheduleEvents.WithLabelValues(s.label).Set(float64(len(events)))
	s.logSchedule(changed, "provider", events, from, to, time.Since(start))

	if s.store != nil {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := s.store.Save(sctx, Snapshot{Key: s.p.Key(), SavedAt: now, From: from, To: to, Events: events}); err != nil {
			s.log.Warn("could not save schedule snapshot", "error", err.Error())
		}
		cancel()
	}
	return s.updateInterval()
}

func (s *Source) logSchedule(changed bool, via string, events []core.LoadEvent, from, to time.Time, took time.Duration) {
	attrs := []any{"via", via, "events", len(events), "from", from, "to", to}
	if took > 0 {
		attrs = append(attrs, "durationMs", took.Milliseconds())
	}
	if changed {
		s.log.Info("schedule changed", append(attrs, "schedule", events)...)
	} else {
		s.log.Debug("schedule polled, unchanged", attrs...)
	}
}

func (s *Source) recordQuota() {
	br, ok := s.p.(providers.BudgetReporter)
	if !ok {
		return
	}
	for _, b := range br.Budgets() {
		metrics.QuotaRemaining.WithLabelValues(s.label, b.Window).Set(float64(b.Remaining))
		metrics.QuotaResetSeconds.WithLabelValues(s.label, b.Window).Set(b.ResetIn.Seconds())
	}
}

// updateInterval recomputes the effective interval from the provider's
// reported quota and returns it.
func (s *Source) updateInterval() time.Duration {
	base := s.p.PollInterval()
	next, window := base, ""
	if br, ok := s.p.(providers.BudgetReporter); ok {
		next, window = QuotaInterval(base, br.Budgets())
	}
	s.mu.Lock()
	prev, prevWindow := s.interval, s.slowedBy
	s.interval, s.slowedBy = next, window
	s.mu.Unlock()
	metrics.PollInterval.WithLabelValues(s.label).Set(next.Seconds())
	switch {
	case window != "" && (window != prevWindow || absDiff(prev, next) > prev/5):
		s.log.Info("polling slowed down to stay within the API quota", "quotaWindow", window,
			"configuredInterval", base.String(), "effectiveInterval", next.Round(time.Second).String())
	case window == "" && prevWindow != "":
		s.log.Info("polling back at the configured interval", "interval", base.String())
	}
	return next
}

// QuotaInterval returns the poll interval that keeps polling within every
// reported quota window, and the window that forced a slower interval ("" if
// none). For each window that resets later than the next regular poll, the
// remaining calls are spread over the time until reset.
func QuotaInterval(base time.Duration, budgets []providers.Budget) (time.Duration, string) {
	next, window := base, ""
	for _, b := range budgets {
		var need time.Duration
		switch {
		case b.Remaining <= 0:
			need = b.ResetIn
		case b.ResetIn <= base:
			continue
		default:
			need = time.Duration(float64(b.ResetIn) / float64(b.Remaining) * quotaHeadroom)
		}
		if need > next {
			next, window = need, b.Window
		}
	}
	return next, window
}

// EnsureLookBack makes sure the fetched range starts at least d (plus a
// margin) in the past, so published posts keep counting for their whole hold
// time. It triggers an immediate re-poll when the range grows.
func (s *Source) EnsureLookBack(d time.Duration) {
	need := d + lookBackMargin
	s.mu.Lock()
	grow := need > s.lookBack
	if grow {
		s.log.Info("extending schedule look-back to cover the hold time", "from", s.lookBack.String(), "to", need.String())
		s.lookBack = need
	}
	s.mu.Unlock()
	if grow {
		select {
		case s.refresh <- struct{}{}:
		default:
		}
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
	st := Status{LastSuccess: s.lastSuccess, LastError: s.lastErr, PollInterval: s.interval}
	if s.lastSuccess.IsZero() {
		return nil, st, errors.New("no successful schedule poll yet: " + errString(s.lastErr))
	}
	return s.events, st, nil
}

// Status returns the cache status without waiting.
func (s *Source) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Status{LastSuccess: s.lastSuccess, LastError: s.lastErr, PollInterval: s.interval}
}

func fingerprint(events []core.LoadEvent) string {
	b, _ := json.Marshal(events)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// jitter spreads polls of several replicas by ±10%.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return time.Second
	}
	return d + time.Duration((rand.Float64()*0.2-0.1)*float64(d))
}

func absDiff(a, b time.Duration) time.Duration {
	if a > b {
		return a - b
	}
	return b - a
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
	store    Store
	lookBack time.Duration
	horizon  time.Duration
	now      func() time.Time

	mu      sync.Mutex
	sources map[string]*Source
}

// RegistryOptions configures a Registry.
type RegistryOptions struct {
	// LookBack is the minimum range fetched before now; it grows
	// automatically with the hold times ScaledObjects ask for.
	LookBack time.Duration
	// Horizon controls how far ahead the schedule is fetched (and logged).
	Horizon time.Duration
	// Store optionally persists and shares schedules between replicas.
	Store Store
	Now   func() time.Time
}

// NewRegistry creates a registry.
func NewRegistry(ctx context.Context, log *slog.Logger, o RegistryOptions) *Registry {
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Registry{ctx: ctx, log: log, store: o.Store, lookBack: o.LookBack, horizon: o.Horizon, now: o.Now,
		sources: map[string]*Source{}}
}

// Get returns the Source for p's key, starting a poller on first use, and
// makes sure its look-back covers minLookBack. When a Source already exists,
// the passed provider is discarded.
func (r *Registry) Get(p providers.Provider, minLookBack time.Duration) *Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.sources[p.Key()]; ok {
		if p.PollInterval() != s.p.PollInterval() {
			s.log.Warn("ScaledObjects sharing this provider account ask for different poll intervals; the first one wins",
				"inUse", s.p.PollInterval().String(), "requested", p.PollInterval().String())
		}
		s.EnsureLookBack(minLookBack)
		return s
	}
	lookBack := r.lookBack
	if need := minLookBack + lookBackMargin; need > lookBack {
		lookBack = need
	}
	s := &Source{
		p: p, store: r.store, horizon: r.horizon, now: r.now, label: p.Key(),
		lookBack: lookBack, interval: p.PollInterval(),
		first: make(chan struct{}), refresh: make(chan struct{}, 1),
		log: r.log.With("source", p.Name(), "pollInterval", p.PollInterval().String()),
	}
	r.sources[p.Key()] = s
	metrics.PollInterval.WithLabelValues(s.label).Set(s.interval.Seconds())
	s.log.Info("starting schedule poller", "lookBack", lookBack.String(), "sharedSnapshot", r.store != nil)
	go s.run(r.ctx)
	return s
}

// Sources returns all sources, for health and status reporting.
func (r *Registry) Sources() []*Source {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Source, 0, len(r.sources))
	for _, s := range r.sources {
		out = append(out, s)
	}
	return out
}
