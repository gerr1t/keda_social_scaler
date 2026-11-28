// Package providers defines the interface every social media scheduler
// integration implements, plus a registry to look them up by name.
package providers

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
)

// Provider fetches scheduled (and recently published) posts from a scheduler.
type Provider interface {
	// Name is the provider name used in trigger metadata, e.g. "buffer".
	Name() string
	// Key identifies the account/organization being polled. ScaledObjects
	// whose metadata resolves to the same key share one poller and cache.
	Key() string
	// Fetch returns all events with a publication time in [from, to].
	Fetch(ctx context.Context, from, to time.Time) ([]core.LoadEvent, error)
	// PollInterval is how often the schedule is refreshed.
	PollInterval() time.Duration
}

// Budget is the remaining API quota of a provider in one rate-limit window,
// as last reported by the provider's API.
type Budget struct {
	// Window names the rate-limit window, e.g. "15m", "24h" or "30d".
	Window    string
	Remaining int
	// ResetIn is the time until the window's quota is restored.
	ResetIn time.Duration
}

// BudgetReporter is implemented by providers whose API reports its remaining
// quota. The poller uses it to slow down before the quota runs out.
type BudgetReporter interface {
	Budgets() []Budget
}

// RetryAfterError is implemented by errors that say when a retry may succeed,
// such as HTTP 429 responses.
type RetryAfterError interface {
	error
	RetryAfter() time.Duration
}

// Factory builds a Provider from ScaledObject trigger metadata.
type Factory func(meta map[string]string) (Provider, error)

var (
	mu        sync.RWMutex
	factories = map[string]Factory{}
)

// Register makes a provider available under name.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	factories[name] = f
}

// New builds the named provider.
func New(name string, meta map[string]string) (Provider, error) {
	mu.RLock()
	f, ok := factories[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown provider %q (available: %v)", name, Names())
	}
	return f(meta)
}

// Names lists registered providers.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	var n []string
	for k := range factories {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}
