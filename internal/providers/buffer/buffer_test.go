package buffer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

const page1 = `{"data":{"posts":{"edges":[
 {"node":{"id":"p1","dueAt":"2026-11-30T20:00:00.000Z","status":"scheduled","channelId":"ch1","schedulingType":"automatic","tags":[{"id":"t1","name":"load:high"}],"channel":{"service":"linkedin","isQueuePaused":false}}},
 {"node":{"id":"paused","dueAt":"2026-11-30T21:00:00.000Z","status":"scheduled","channelId":"ch2","schedulingType":"automatic","tags":[],"channel":{"service":"instagram","isQueuePaused":true}}}
],"pageInfo":{"hasNextPage":true,"endCursor":"Y3Vyc29yMQ=="}}}}`

const page2 = `{"data":{"posts":{"edges":[
 {"node":{"id":"p2","dueAt":"2026-11-29T19:00:00.000Z","sentAt":"2026-11-29T19:00:12.000Z","status":"sent","channelId":"ch1","schedulingType":"notification","tags":[{"id":"t2","name":"load:low"},{"id":"t3","name":"blackfriday"}],"channel":{"service":"instagram","isQueuePaused":false}}},
 {"node":{"id":"err","dueAt":"2026-11-29T18:00:00.000Z","status":"error","channelId":"ch1","tags":[],"channel":{"service":"linkedin"}}}
],"pageInfo":{"hasNextPage":false,"endCursor":"Y3Vyc29yMg=="}}}}`

func TestFetchPaginatesAndMaps(t *testing.T) {
	var queries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Errorf("missing auth header")
		}
		var body struct{ Query string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		queries = append(queries, body.Query)
		w.Header().Add("RateLimit", `"15m"; r=449; t=900`)
		if strings.Contains(body.Query, `after: "Y3Vyc29yMQ=="`) {
			io.WriteString(w, page2)
			return
		}
		io.WriteString(w, page1)
	}))
	defer srv.Close()

	p := New(srv.URL, "secret", "BUFFER_API_KEY", "org1", time.Minute, quiet)
	from := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	events, err := p.Fetch(context.Background(), from, from.Add(48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(queries) != 2 {
		t.Fatalf("expected 2 pages, got %d", len(queries))
	}
	if !strings.Contains(queries[0], `organizationId: "org1"`) || !strings.Contains(queries[0], `start: "2026-11-29T00:00:00Z"`) {
		t.Errorf("unexpected query: %s", queries[0])
	}
	if len(events) != 2 {
		t.Fatalf("expected p1 and p2 (paused and error skipped), got %+v", events)
	}
	if events[0].ID != "p1" || events[0].Status != core.StatusScheduled || events[0].Service != "linkedin" || events[0].Tags[0] != "load:high" {
		t.Errorf("p1: %+v", events[0])
	}
	if events[1].ID != "p2" || events[1].Status != core.StatusPublished || !events[1].Manual || len(events[1].Tags) != 2 {
		t.Errorf("p2: %+v", events[1])
	}
}

func TestFetchErrors(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"429": func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		},
		"500": func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
		"graphql": func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, `{"errors":[{"message":"Unauthorized"}]}`)
		},
	}
	for name, h := range cases {
		srv := httptest.NewServer(h)
		p := New(srv.URL, "k", "E", "org1", time.Minute, quiet)
		_, err := p.Fetch(context.Background(), time.Now(), time.Now().Add(time.Hour))
		if err == nil {
			t.Errorf("%s: expected error", name)
		}
		if name == "429" {
			var ra providers.RetryAfterError
			if !errors.As(err, &ra) || ra.RetryAfter() != time.Minute {
				t.Errorf("429: expected RetryAfterError of 1m, got %T %v", err, err)
			}
		}
		srv.Close()
	}
}

func TestFactoryValidation(t *testing.T) {
	f := Factory(quiet)
	t.Setenv("BUFFER_API_KEY_SHOP", "abc")
	t.Setenv("OTHER_SECRET", "abc")
	if _, err := f(map[string]string{}); err == nil {
		t.Error("expected error without organizationId")
	}
	if _, err := f(map[string]string{KeyOrganizationID: `x" } evil`}); err == nil {
		t.Error("expected error for unsafe organizationId")
	}
	if _, err := f(map[string]string{KeyOrganizationID: "org1", KeyAPIKeyEnv: "MISSING_KEY_VAR"}); err == nil {
		t.Error("expected error for missing API key env")
	}
	if _, err := f(map[string]string{KeyOrganizationID: "org1", KeyAPIKeyEnv: "OTHER_SECRET"}); err == nil {
		t.Error("expected error: apiKeyEnv must start with BUFFER_API_KEY")
	}
	p, err := f(map[string]string{KeyOrganizationID: "org1", KeyAPIKeyEnv: "BUFFER_API_KEY_SHOP", KeyPollInterval: "10s"})
	if err != nil {
		t.Fatal(err)
	}
	if p.PollInterval() != MinPollInterval || p.Key() != "buffer/org1/BUFFER_API_KEY_SHOP" {
		t.Errorf("got interval %v key %s", p.PollInterval(), p.Key())
	}
	t.Setenv("BUFFER_API_KEY", "abc")
	if p, err := f(map[string]string{KeyOrganizationID: "org1"}); err != nil || p.PollInterval() != DefaultPollInterval {
		t.Errorf("default poll interval: %v %v", p, err)
	}
	t.Setenv(EnvAllowedOrganizations, "org2, org3")
	if _, err := f(map[string]string{KeyOrganizationID: "org1"}); err == nil {
		t.Error("expected error: organization not in allowlist")
	}
	if _, err := f(map[string]string{KeyOrganizationID: "org3"}); err != nil {
		t.Errorf("org3 is allowed: %v", err)
	}
}

func TestParseRateLimit(t *testing.T) {
	// Format as observed from api.buffer.com (Essentials plan), one header per window.
	got := ParseRateLimit([]string{`"15m"; r=447; t=751`, `"24h"; r=1785; t=84152`, `"30d"; r=2985; t=2589752`})
	want := []providers.Budget{
		{Window: "15m", Remaining: 447, ResetIn: 751 * time.Second},
		{Window: "24h", Remaining: 1785, ResetIn: 84152 * time.Second},
		{Window: "30d", Remaining: 2985, ResetIn: 2589752 * time.Second},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("item %d: got %+v want %+v", i, got[i], want[i])
		}
	}
	// Comma-separated in one header, and garbage.
	if got := ParseRateLimit([]string{`"15m"; r=1; t=2, "24h"; r=3; t=4`, `nonsense`}); len(got) != 2 || got[1].Remaining != 3 {
		t.Errorf("combined header: %+v", got)
	}
}

func TestBudgetsFromResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("RateLimit", `"30d"; r=12; t=3600`)
		io.WriteString(w, `{"data":{"posts":{"edges":[],"pageInfo":{"hasNextPage":false}}}}`)
	}))
	defer srv.Close()
	p := New(srv.URL, "k", "BUFFER_API_KEY", "org1", time.Minute, quiet)
	if _, err := p.Fetch(context.Background(), time.Now(), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if b := p.Budgets(); len(b) != 1 || b[0].Remaining != 12 || b[0].Window != "30d" {
		t.Errorf("budgets: %+v", b)
	}
}
