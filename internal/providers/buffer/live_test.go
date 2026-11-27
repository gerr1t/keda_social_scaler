package buffer

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"
)

// TestLive queries the real Buffer API. It only runs when BUFFER_API_KEY and
// BUFFER_ORGANIZATION_ID are set, and only reads data.
func TestLive(t *testing.T) {
	key, org := os.Getenv("BUFFER_API_KEY"), os.Getenv("BUFFER_ORGANIZATION_ID")
	if key == "" || org == "" {
		t.Skip("BUFFER_API_KEY / BUFFER_ORGANIZATION_ID not set")
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	p := New(DefaultAPIURL, key, DefaultAPIKeyEnv, org, time.Minute, log)
	now := time.Now()
	events, err := p.Fetch(context.Background(), now.Add(-7*24*time.Hour), now.Add(14*24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		t.Logf("%s %s %s %s tags=%v", e.PublishAt.Format(time.RFC3339), e.Status, e.Service, e.ID, e.Tags)
	}
}
