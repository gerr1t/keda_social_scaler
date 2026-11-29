// Package buffer implements a provider for Buffer (https://buffer.com) using
// its GraphQL API (https://developers.buffer.com).
package buffer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

const (
	Name = "buffer"

	KeyOrganizationID = "buffer.organizationId"
	KeyAPIKeyEnv      = "buffer.apiKeyEnv" //nolint:gosec // metadata key name, not a credential
	KeyPollInterval   = "buffer.pollInterval"

	DefaultAPIURL    = "https://api.buffer.com"
	DefaultAPIKeyEnv = "BUFFER_API_KEY" //nolint:gosec // environment variable name, not a credential
	// DefaultPollInterval keeps one poller within Buffer's smallest published
	// quota (Essentials: 3,000 calls per 30 days = 2,880 at 15m). The poller
	// slows down further on its own when the reported quota runs low.
	DefaultPollInterval = 15 * time.Minute
	MinPollInterval     = 1 * time.Minute

	// EnvAllowedOrganizations optionally restricts which organization ids
	// ScaledObjects may use (comma-separated).
	EnvAllowedOrganizations = "BUFFER_ALLOWED_ORGANIZATIONS"

	pageSize = 50
	maxPages = 20
)

var (
	safeID     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	safeCursor = regexp.MustCompile(`^[A-Za-z0-9+/=_-]{1,512}$`)
	// The API key variable must start with BUFFER_API_KEY, so a ScaledObject
	// cannot make the scaler send any other secret from its environment.
	safeEnv = regexp.MustCompile(`^BUFFER_API_KEY[A-Z0-9_]*$`)
	// rateLimitItem matches one RateLimit header item: "24h"; r=1785; t=84152
	rateLimitItem = regexp.MustCompile(`^"?([^";]+)"?\s*;(.*)$`)
)

// Provider polls one Buffer organization.
type Provider struct {
	apiURL   string
	apiKey   string
	keyEnv   string
	orgID    string
	interval time.Duration
	client   *http.Client
	log      *slog.Logger

	mu      sync.Mutex
	budgets []providers.Budget
}

// Factory reads buffer.* keys from trigger metadata. The API key is read from
// the scaler's own environment (never from ScaledObject metadata), from the
// variable named by buffer.apiKeyEnv (default BUFFER_API_KEY).
func Factory(log *slog.Logger) providers.Factory {
	return func(meta map[string]string) (providers.Provider, error) {
		org := strings.TrimSpace(meta[KeyOrganizationID])
		if !safeID.MatchString(org) {
			return nil, fmt.Errorf("%s is required and must be a Buffer id, got %q", KeyOrganizationID, org)
		}
		if allowed := strings.TrimSpace(os.Getenv(EnvAllowedOrganizations)); allowed != "" && !contains(allowed, org) {
			return nil, fmt.Errorf("%s %q is not allowed by this scaler (%s)", KeyOrganizationID, org, EnvAllowedOrganizations)
		}
		env := strings.TrimSpace(meta[KeyAPIKeyEnv])
		if env == "" {
			env = DefaultAPIKeyEnv
		}
		if !safeEnv.MatchString(env) {
			return nil, fmt.Errorf("%s: %q is not allowed; the name must start with %s", KeyAPIKeyEnv, env, DefaultAPIKeyEnv)
		}
		key := os.Getenv(env)
		if key == "" {
			return nil, fmt.Errorf("environment variable %s (Buffer API key) is not set in the scaler", env)
		}
		interval := DefaultPollInterval
		if v := strings.TrimSpace(meta[KeyPollInterval]); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", KeyPollInterval, err)
			}
			interval = d
		}
		if interval < MinPollInterval {
			interval = MinPollInterval
		}
		url := os.Getenv("BUFFER_API_URL")
		if url == "" {
			url = DefaultAPIURL
		}
		return New(url, key, env, org, interval, log), nil
	}
}

// New creates a provider; exported for tests.
func New(apiURL, apiKey, keyEnv, orgID string, interval time.Duration, log *slog.Logger) *Provider {
	return &Provider{
		apiURL: apiURL, apiKey: apiKey, keyEnv: keyEnv, orgID: orgID, interval: interval,
		client: &http.Client{Timeout: 30 * time.Second},
		log:    log.With("provider", Name, "organizationId", orgID),
	}
}

func (p *Provider) Name() string                { return Name }
func (p *Provider) Key() string                 { return Name + "/" + p.orgID + "/" + p.keyEnv }
func (p *Provider) PollInterval() time.Duration { return p.interval }

type post struct {
	ID             string     `json:"id"`
	DueAt          *time.Time `json:"dueAt"`
	SentAt         *time.Time `json:"sentAt"`
	Status         string     `json:"status"`
	ChannelID      string     `json:"channelId"`
	SchedulingType string     `json:"schedulingType"`
	Tags           []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"tags"`
	Channel struct {
		Service       string `json:"service"`
		IsQueuePaused bool   `json:"isQueuePaused"`
	} `json:"channel"`
}

type response struct {
	Data struct {
		Posts struct {
			Edges []struct {
				Node post `json:"node"`
			} `json:"edges"`
			PageInfo struct {
				HasNextPage bool   `json:"hasNextPage"`
				EndCursor   string `json:"endCursor"`
			} `json:"pageInfo"`
		} `json:"posts"`
	} `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

// RateLimitError is returned on HTTP 429.
type RateLimitError struct{ Wait time.Duration }

func (e *RateLimitError) Error() string {
	return "buffer rate limit exceeded, retry after " + e.Wait.String()
}

// RetryAfter implements providers.RetryAfterError.
func (e *RateLimitError) RetryAfter() time.Duration { return e.Wait }

// Budgets implements providers.BudgetReporter with the quota reported by the
// last API response.
func (p *Provider) Budgets() []providers.Budget {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]providers.Budget(nil), p.budgets...)
}

// ParseRateLimit parses Buffer's RateLimit header values, e.g.
// `"15m"; r=447; t=751` (window, remaining, seconds until reset).
func ParseRateLimit(values []string) []providers.Budget {
	var out []providers.Budget
	for _, v := range values {
		for _, item := range splitItems(v) {
			m := rateLimitItem.FindStringSubmatch(strings.TrimSpace(item))
			if m == nil {
				continue
			}
			b := providers.Budget{Window: strings.TrimSpace(m[1]), Remaining: -1}
			for _, param := range strings.Split(m[2], ";") {
				k, val, _ := strings.Cut(strings.TrimSpace(param), "=")
				n, err := strconv.Atoi(strings.TrimSpace(val))
				if err != nil {
					continue
				}
				switch strings.TrimSpace(k) {
				case "r":
					b.Remaining = n
				case "t":
					b.ResetIn = time.Duration(n) * time.Second
				}
			}
			if b.Remaining >= 0 {
				out = append(out, b)
			}
		}
	}
	return out
}

// splitItems splits a header value on commas that are not inside quotes.
func splitItems(v string) []string {
	var out []string
	quoted, start := false, 0
	for i, c := range v {
		switch c {
		case '"':
			quoted = !quoted
		case ',':
			if !quoted {
				out = append(out, v[start:i])
				start = i + 1
			}
		}
	}
	return append(out, v[start:])
}

func retryAfter(h string) time.Duration {
	h = strings.TrimSpace(h)
	if n, err := strconv.Atoi(h); err == nil && n >= 0 {
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func contains(list, v string) bool {
	for _, x := range strings.Split(list, ",") {
		if strings.TrimSpace(x) == v {
			return true
		}
	}
	return false
}

func (p *Provider) query(from, to time.Time, after string) string {
	afterArg := ""
	if after != "" {
		afterArg = fmt.Sprintf(`, after: %q`, after)
	}
	return fmt.Sprintf(`query KedaSocialScaler { posts(first: %d%s, input: {
  organizationId: %q
  filter: { status: [scheduled, sending, sent], dueAt: { start: %q, end: %q } }
  sort: [{ field: dueAt, direction: asc }]
}) {
  edges { node { id dueAt sentAt status channelId schedulingType tags { id name } channel { service isQueuePaused } } }
  pageInfo { hasNextPage endCursor }
} }`, pageSize, afterArg, p.orgID, from.UTC().Format(time.RFC3339), to.UTC().Format(time.RFC3339))
}

// Fetch returns scheduled, sending and sent posts due in [from, to].
func (p *Provider) Fetch(ctx context.Context, from, to time.Time) ([]core.LoadEvent, error) {
	var events []core.LoadEvent
	after := ""
	for page := 1; page <= maxPages; page++ {
		resp, err := p.do(ctx, p.query(from, to, after))
		if err != nil {
			return nil, err
		}
		for _, e := range resp.Data.Posts.Edges {
			if ev, ok := p.toEvent(e.Node); ok {
				events = append(events, ev)
			}
		}
		pi := resp.Data.Posts.PageInfo
		if !pi.HasNextPage {
			return events, nil
		}
		if !safeCursor.MatchString(pi.EndCursor) {
			return nil, fmt.Errorf("buffer returned an unexpected cursor")
		}
		after = pi.EndCursor
	}
	p.log.Warn("stopped paging: too many posts in window", "maxPages", maxPages)
	return events, nil
}

func (p *Provider) toEvent(n post) (core.LoadEvent, bool) {
	tags := make([]string, 0, len(n.Tags))
	for _, t := range n.Tags {
		tags = append(tags, t.Name)
	}
	attrs := []any{"postId", n.ID, "status", n.Status, "channelId", n.ChannelID, "service", n.Channel.Service, "tags", tags}
	if n.DueAt == nil {
		p.log.Debug("skipping post without dueAt", attrs...)
		return core.LoadEvent{}, false
	}
	attrs = append(attrs, "dueAt", n.DueAt.UTC())
	var status core.Status
	switch n.Status {
	case "scheduled":
		status = core.StatusScheduled
		if n.Channel.IsQueuePaused {
			p.log.Debug("skipping post: channel queue is paused", attrs...)
			return core.LoadEvent{}, false
		}
	case "sending":
		status = core.StatusPublishing
	case "sent":
		status = core.StatusPublished
	default:
		p.log.Debug("skipping post with status "+n.Status, attrs...)
		return core.LoadEvent{}, false
	}
	p.log.Debug("post", attrs...)
	return core.LoadEvent{
		Provider:  Name,
		ID:        n.ID,
		Channel:   n.ChannelID,
		Service:   n.Channel.Service,
		PublishAt: n.DueAt.UTC(),
		Status:    status,
		Manual:    n.SchedulingType == "notification",
		Tags:      tags,
	}, true
}

func (p *Provider) do(ctx context.Context, q string) (*response, error) {
	body, _ := json.Marshal(map[string]string{"query": q})
	// p.apiURL is fixed (api.buffer.com) or set by the operator via BUFFER_API_URL; never from metadata.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.apiURL, bytes.NewReader(body)) //nolint:gosec // see above
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "keda-social-scaler")
	start := time.Now()
	res, err := p.client.Do(req) //nolint:gosec // see above
	if err != nil {
		return nil, fmt.Errorf("buffer request failed: %w", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 10<<20))
	if err != nil {
		return nil, fmt.Errorf("reading buffer response: %w", err)
	}
	p.log.Debug("buffer api call", "httpStatus", res.StatusCode, "durationMs", time.Since(start).Milliseconds(),
		"rateLimit", res.Header.Values("RateLimit"))
	if b := ParseRateLimit(res.Header.Values("RateLimit")); len(b) > 0 {
		p.mu.Lock()
		p.budgets = b
		p.mu.Unlock()
	}
	if res.StatusCode == http.StatusTooManyRequests {
		return nil, &RateLimitError{Wait: retryAfter(res.Header.Get("Retry-After"))}
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("buffer returned HTTP %d: %s", res.StatusCode, truncate(string(raw), 300))
	}
	var out response
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decoding buffer response: %w", err)
	}
	if len(out.Errors) > 0 {
		msgs := make([]string, 0, len(out.Errors))
		for _, e := range out.Errors {
			msgs = append(msgs, e.Message)
		}
		return nil, fmt.Errorf("buffer graphql errors: %s", strings.Join(msgs, "; "))
	}
	return &out, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
