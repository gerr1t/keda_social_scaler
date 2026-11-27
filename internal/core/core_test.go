package core

import (
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 30, 20, 0, 0, 0, time.UTC)

func ev(id string, at time.Time, tags ...string) LoadEvent {
	return LoadEvent{Provider: "test", ID: id, Channel: "c1", PublishAt: at, Status: StatusScheduled, Tags: tags}
}

func mustConfig(t *testing.T, meta map[string]string) Config {
	t.Helper()
	c, err := ParseConfig(meta)
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	return c
}

func TestLevelFromTags(t *testing.T) {
	cases := []struct {
		tags    []string
		level   Level
		found   bool
		unknown int
	}{
		{nil, LevelNone, false, 0},
		{[]string{"recruitment"}, LevelNone, false, 0},
		{[]string{"load:none"}, LevelNone, true, 0},
		{[]string{"Load:HIGH"}, LevelHigh, true, 0},
		{[]string{"load:low", "load:medium"}, LevelMedium, true, 0},
		{[]string{"load:extreme"}, LevelNone, false, 1},
		{[]string{"load:extreme", "load:low"}, LevelLow, true, 1},
	}
	for _, tc := range cases {
		l, f, u := LevelFromTags(tc.tags, "load:")
		if l != tc.level || f != tc.found || len(u) != tc.unknown {
			t.Errorf("%v: got (%v,%v,%v), want (%v,%v,%d unknown)", tc.tags, l, f, u, tc.level, tc.found, tc.unknown)
		}
	}
}

func TestParseConfigDefaultsAndOverrides(t *testing.T) {
	c := mustConfig(t, nil)
	if c.BaselineReplicas != 1 || c.Factors[LevelHigh] != 10 || c.Lead[LevelLow] != 10*time.Minute || c.Hold[LevelHigh] != 120*time.Minute {
		t.Fatalf("unexpected defaults: %+v", c)
	}
	c = mustConfig(t, map[string]string{
		"factors": "high=20, low=1.5", "baselineReplicas": "2", "leadTime": "15m,high=30m",
		"holdTime": "low=30m", "channelIds": "a, b", "maxReplicas": "25",
	})
	if c.Factors[LevelHigh] != 20 || c.Factors[LevelLow] != 1.5 || c.Factors[LevelMedium] != 5 {
		t.Errorf("factors: %+v", c.Factors)
	}
	if c.Lead[LevelLow] != 15*time.Minute || c.Lead[LevelHigh] != 30*time.Minute {
		t.Errorf("lead: %+v", c.Lead)
	}
	if c.Hold[LevelLow] != 30*time.Minute || c.Hold[LevelHigh] != 120*time.Minute {
		t.Errorf("hold: %+v", c.Hold)
	}
	if !c.ChannelIDs["a"] || !c.ChannelIDs["b"] || c.MaxReplicas != 25 || c.BaselineReplicas != 2 {
		t.Errorf("misc: %+v", c)
	}
}

func TestParseConfigErrors(t *testing.T) {
	for _, meta := range []map[string]string{
		{"factors": "huge=3"},
		{"factors": "10"},
		{"factors": "high=abc"},
		{"leadTime": "soon"},
		{"baselineReplicas": "0"},
		{"baselineReplicas": "x"},
	} {
		if _, err := ParseConfig(meta); err == nil {
			t.Errorf("expected error for %v", meta)
		}
	}
}

func TestEvaluateWindow(t *testing.T) {
	c := mustConfig(t, map[string]string{"baselineReplicas": "2"})
	events := []LoadEvent{ev("p1", t0, "load:high")}
	cases := []struct {
		now  time.Time
		want int
	}{
		{t0.Add(-11 * time.Minute), 2},
		{t0.Add(-10 * time.Minute), 20}, // window opens at lead time
		{t0, 20},
		{t0.Add(120 * time.Minute), 20}, // inclusive end
		{t0.Add(121 * time.Minute), 2},  // back to normal scaling
	}
	for _, tc := range cases {
		d := Evaluate(events, c, tc.now)
		if d.Desired != tc.want {
			t.Errorf("at %v: desired %d, want %d", tc.now.Sub(t0), d.Desired, tc.want)
		}
	}
}

func TestEvaluateOverlapTakesMax(t *testing.T) {
	c := mustConfig(t, map[string]string{"baselineReplicas": "2"})
	events := []LoadEvent{ev("low", t0, "load:low"), ev("high", t0.Add(30*time.Minute), "load:high")}
	d := Evaluate(events, c, t0.Add(25*time.Minute))
	if d.Level != LevelHigh || d.Desired != 20 || len(d.Active) != 2 || d.Active[0].Event.ID != "high" {
		t.Fatalf("got %+v", d)
	}
}

func TestEvaluateNoneAndUntagged(t *testing.T) {
	c := mustConfig(t, map[string]string{"baselineReplicas": "3"})
	events := []LoadEvent{ev("recruit", t0, "load:none"), ev("plain", t0)}
	d := Evaluate(events, c, t0)
	if d.Level != LevelNone || d.Desired != 3 || len(d.Active) != 0 || len(d.Skipped) != 1 {
		t.Fatalf("got %+v", d)
	}
}

func TestEvaluateCapAndChannelFilter(t *testing.T) {
	c := mustConfig(t, map[string]string{"baselineReplicas": "4", "maxReplicas": "30", "channelIds": "c2"})
	e1 := ev("other-channel", t0, "load:high")
	e2 := ev("selected", t0, "load:high")
	e2.Channel = "c2"
	d := Evaluate([]LoadEvent{e1}, c, t0)
	if d.Desired != 4 {
		t.Errorf("unselected channel should not scale, got %d", d.Desired)
	}
	d = Evaluate([]LoadEvent{e1, e2}, c, t0)
	if d.Desired != 30 {
		t.Errorf("expected cap at 30, got %d", d.Desired)
	}
}

func TestEvaluateUpcomingSorted(t *testing.T) {
	c := mustConfig(t, nil)
	events := []LoadEvent{ev("later", t0.Add(2*time.Hour), "load:low"), ev("sooner", t0.Add(time.Hour), "load:medium")}
	d := Evaluate(events, c, t0)
	if len(d.Upcoming) != 2 || d.Upcoming[0].Event.ID != "sooner" {
		t.Fatalf("got %+v", d.Upcoming)
	}
}
