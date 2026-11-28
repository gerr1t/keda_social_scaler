package source

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type fakeProvider struct {
	mu       sync.Mutex
	interval time.Duration
	events   []core.LoadEvent
	err      error
	calls    int
	from     time.Time
	budgets  []providers.Budget
}

func (f *fakeProvider) Name() string                { return "fake" }
func (f *fakeProvider) Key() string                 { return "fake/acct" }
func (f *fakeProvider) PollInterval() time.Duration { return f.interval }
func (f *fakeProvider) Budgets() []providers.Budget { return f.budgets }
func (f *fakeProvider) Fetch(_ context.Context, from, _ time.Time) ([]core.LoadEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.from = from
	return f.events, f.err
}

type memStore struct {
	mu   sync.Mutex
	snap *Snapshot
}

func (m *memStore) Load(context.Context, string) (*Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.snap == nil {
		return nil, nil
	}
	c := *m.snap
	return &c, nil
}

func (m *memStore) Save(_ context.Context, s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = &s
	return nil
}

type rateErr struct{ d time.Duration }

func (e rateErr) Error() string             { return "429" }
func (e rateErr) RetryAfter() time.Duration { return e.d }

var t0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func newSource(p providers.Provider, store Store, now *time.Time) *Source {
	return &Source{
		p: p, store: store, log: quiet, horizon: 24 * time.Hour, label: p.Key(),
		now: func() time.Time { return *now }, lookBack: 6 * time.Hour, interval: p.PollInterval(),
		first: make(chan struct{}), refresh: make(chan struct{}, 1),
	}
}

func TestQuotaInterval(t *testing.T) {
	base := 15 * time.Minute
	// Plenty of quota: configured interval.
	if d, w := QuotaInterval(base, []providers.Budget{{Window: "24h", Remaining: 1700, ResetIn: 20 * time.Hour}}); d != base || w != "" {
		t.Errorf("plenty: %v %q", d, w)
	}
	// Buffer Essentials, 30d window: 2178 calls left, 28.8 days to go.
	d, w := QuotaInterval(base, []providers.Budget{
		{Window: "15m", Remaining: 449, ResetIn: 15 * time.Minute},
		{Window: "30d", Remaining: 2178, ResetIn: 2492941 * time.Second},
	})
	if w != "30d" || d < 22*time.Minute || d > 23*time.Minute {
		t.Errorf("30d window: %v %q", d, w)
	}
	// Exhausted: wait for the reset.
	if d, w := QuotaInterval(base, []providers.Budget{{Window: "24h", Remaining: 0, ResetIn: 3 * time.Hour}}); d != 3*time.Hour || w != "24h" {
		t.Errorf("exhausted: %v %q", d, w)
	}
	// A window that resets before the next poll does not slow down.
	if d, _ := QuotaInterval(base, []providers.Budget{{Window: "15m", Remaining: 1, ResetIn: 5 * time.Minute}}); d != base {
		t.Errorf("short window: %v", d)
	}
}

func TestPollUsesSharedSnapshotFromOtherReplica(t *testing.T) {
	now := t0
	store := &memStore{}
	p := &fakeProvider{interval: 15 * time.Minute}
	other := []core.LoadEvent{{Provider: "fake", ID: "x", PublishAt: t0.Add(time.Hour), Tags: []string{"load:high"}}}
	store.snap = &Snapshot{Key: p.Key(), SavedAt: t0.Add(-2 * time.Minute), From: t0.Add(-7 * time.Hour), Events: other}

	s := newSource(p, store, &now)
	next := s.poll(context.Background())
	if p.calls != 0 {
		t.Fatalf("expected no API call while another replica's snapshot is fresh, got %d", p.calls)
	}
	if next != 13*time.Minute {
		t.Errorf("next poll in %v, want 13m (interval minus snapshot age)", next)
	}
	ev, st, err := s.Events(closedCtx(s))
	if err != nil || len(ev) != 1 || !st.LastSuccess.Equal(t0.Add(-2*time.Minute)) {
		t.Errorf("events %v status %+v err %v", ev, st, err)
	}

	// Once the snapshot is old, this replica polls and saves its own.
	now = t0.Add(20 * time.Minute)
	s.poll(context.Background())
	if p.calls != 1 || !store.snap.SavedAt.Equal(now) {
		t.Errorf("calls %d savedAt %v", p.calls, store.snap.SavedAt)
	}
}

func TestSnapshotNotSharedWhenRangeTooShort(t *testing.T) {
	now := t0
	store := &memStore{snap: &Snapshot{Key: "fake/acct", SavedAt: t0.Add(-time.Minute), From: t0.Add(-time.Hour)}}
	p := &fakeProvider{interval: 15 * time.Minute}
	s := newSource(p, store, &now) // needs 6h look-back
	s.poll(context.Background())
	if p.calls != 1 {
		t.Errorf("snapshot covering only 1h must not replace a 6h look-back poll")
	}
}

func TestRestoreSurvivesProviderOutage(t *testing.T) {
	now := t0
	saved := []core.LoadEvent{{Provider: "fake", ID: "post", PublishAt: t0.Add(-30 * time.Minute), Status: core.StatusPublished}}
	store := &memStore{snap: &Snapshot{Key: "fake/acct", SavedAt: t0.Add(-time.Hour), From: t0.Add(-8 * time.Hour), Events: saved}}
	p := &fakeProvider{interval: 15 * time.Minute, err: errors.New("buffer down")}
	s := newSource(p, store, &now)
	s.restore(context.Background())
	s.poll(context.Background())
	ev, st, err := s.Events(closedCtx(s))
	if err != nil || len(ev) != 1 || st.LastError == nil {
		t.Fatalf("restored schedule must survive a failing provider: %v %+v %v", ev, st, err)
	}
}

func TestRetryAfterDelaysNextPoll(t *testing.T) {
	now := t0
	p := &fakeProvider{interval: 15 * time.Minute, err: rateErr{time.Hour}}
	s := newSource(p, nil, &now)
	if next := s.poll(context.Background()); next != time.Hour {
		t.Errorf("next poll in %v, want Retry-After 1h", next)
	}
}

func TestQuotaSlowsPolling(t *testing.T) {
	now := t0
	p := &fakeProvider{interval: 15 * time.Minute, budgets: []providers.Budget{{Window: "30d", Remaining: 100, ResetIn: 100 * time.Hour}}}
	s := newSource(p, nil, &now)
	next := s.poll(context.Background())
	if next != 72*time.Minute { // 1h per call × 1.2 headroom
		t.Errorf("next poll in %v, want 72m", next)
	}
	if st := s.Status(); st.PollInterval != next {
		t.Errorf("staleness must use the effective interval, got %v", st.PollInterval)
	}
}

func TestRegistryGrowsLookBackForHoldTime(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := t0
	r := NewRegistry(ctx, quiet, RegistryOptions{LookBack: 6 * time.Hour, Horizon: time.Hour, Now: func() time.Time { return now }})
	p := &fakeProvider{interval: time.Hour}
	s := r.Get(p, 2*time.Hour)
	<-s.first
	s.EnsureLookBack(10 * time.Hour)
	s.mu.RLock()
	lb := s.lookBack
	s.mu.RUnlock()
	if lb != 10*time.Hour+lookBackMargin {
		t.Errorf("look-back %v, want hold time + margin", lb)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		calls, from := p.calls, p.from
		p.mu.Unlock()
		if calls >= 2 {
			if want := t0.Add(-10*time.Hour - lookBackMargin); !from.Equal(want) {
				t.Errorf("re-poll from %v, want %v", from, want)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("expected an immediate re-poll after the look-back grew")
}

func closedCtx(s *Source) context.Context {
	select {
	case <-s.first:
	default:
		close(s.first)
	}
	return context.Background()
}
