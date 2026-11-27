package mock

import (
	"context"
	"testing"
	"time"
)

func TestParseAndFetch(t *testing.T) {
	base := time.Date(2026, 11, 30, 19, 0, 0, 0, time.UTC)
	p, err := Factory(func() time.Time { return base })(map[string]string{
		KeyEvents: "+15m=load:high; 2026-12-01T19:00:00Z=load:low|promo; -10h=load:medium",
	})
	if err != nil {
		t.Fatal(err)
	}
	events, _ := p.Fetch(context.Background(), base.Add(-time.Hour), base.Add(48*time.Hour))
	if len(events) != 2 {
		t.Fatalf("expected 2 events in range, got %+v", events)
	}
	if !events[0].PublishAt.Equal(base.Add(15*time.Minute)) || events[0].Tags[0] != "load:high" {
		t.Errorf("first: %+v", events[0])
	}
	if len(events[1].Tags) != 2 {
		t.Errorf("second: %+v", events[1])
	}
	if _, err := Parse("tomorrow=load:high", base); err == nil {
		t.Error("expected error for invalid time")
	}
	if _, err := Parse("+5m", base); err == nil {
		t.Error("expected error for missing tag")
	}
}
