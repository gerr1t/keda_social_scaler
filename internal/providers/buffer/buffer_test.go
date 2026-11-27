package buffer

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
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
			if _, ok := err.(*RateLimitError); !ok {
				t.Errorf("429: expected RateLimitError, got %T", err)
			}
		}
		srv.Close()
	}
}

func TestFactoryValidation(t *testing.T) {
	f := Factory(quiet)
	t.Setenv("MY_KEY", "abc")
	if _, err := f(map[string]string{}); err == nil {
		t.Error("expected error without organizationId")
	}
	if _, err := f(map[string]string{KeyOrganizationID: `x" } evil`}); err == nil {
		t.Error("expected error for unsafe organizationId")
	}
	if _, err := f(map[string]string{KeyOrganizationID: "org1", KeyAPIKeyEnv: "MISSING_KEY_VAR"}); err == nil {
		t.Error("expected error for missing API key env")
	}
	p, err := f(map[string]string{KeyOrganizationID: "org1", KeyAPIKeyEnv: "MY_KEY", KeyPollInterval: "10s"})
	if err != nil {
		t.Fatal(err)
	}
	if p.PollInterval() != MinPollInterval || p.Key() != "buffer/org1/MY_KEY" {
		t.Errorf("got interval %v key %s", p.PollInterval(), p.Key())
	}
}
