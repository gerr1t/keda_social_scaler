package core

import (
	"math"
	"sort"
	"time"
)

// Window is the period in which an event holds extra capacity:
// [PublishAt - lead, PublishAt + hold].
type Window struct {
	Event LoadEvent `json:"event"`
	Level Level     `json:"-"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// WindowLog is a log-friendly view of a window.
type WindowLog struct {
	ID        string    `json:"id"`
	Provider  string    `json:"provider"`
	Channel   string    `json:"channel"`
	Service   string    `json:"service,omitempty"`
	Level     string    `json:"loadLevel"`
	Status    Status    `json:"status"`
	PublishAt time.Time `json:"publishAt"`
	Start     time.Time `json:"windowStart"`
	End       time.Time `json:"windowEnd"`
	Tags      []string  `json:"tags"`
}

func (w Window) Log() WindowLog {
	return WindowLog{
		ID: w.Event.ID, Provider: w.Event.Provider, Channel: w.Event.Channel, Service: w.Event.Service,
		Level: w.Level.String(), Status: w.Event.Status, PublishAt: w.Event.PublishAt,
		Start: w.Start, End: w.End, Tags: w.Event.Tags,
	}
}

// Skipped records an event that was ignored and why.
type Skipped struct {
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

// Decision is the outcome of one evaluation.
type Decision struct {
	Level   Level
	Factor  float64
	Desired int
	// Active are the windows containing now (level > none), highest level first.
	Active []Window
	// Upcoming are windows that have not started yet, soonest first.
	Upcoming []Window
	Skipped  []Skipped
}

// Windows maps events to windows using the config's tag prefix, channel
// filter, lead and hold times. Events without a load tag are skipped.
func Windows(events []LoadEvent, c Config) (windows []Window, skipped []Skipped) {
	for _, e := range events {
		if len(c.ChannelIDs) > 0 && !c.ChannelIDs[e.Channel] {
			skipped = append(skipped, Skipped{e.ID, "channel not selected"})
			continue
		}
		lvl, found, unknown := LevelFromTags(e.Tags, c.TagPrefix)
		if !found {
			reason := "no " + c.TagPrefix + "<level> tag"
			if len(unknown) > 0 {
				reason = "unknown level tag(s): " + joinTags(unknown)
			}
			skipped = append(skipped, Skipped{e.ID, reason})
			continue
		}
		windows = append(windows, Window{
			Event: e,
			Level: lvl,
			Start: e.PublishAt.Add(-c.Lead[lvl]),
			End:   e.PublishAt.Add(c.Hold[lvl]),
		})
	}
	return windows, skipped
}

// Evaluate computes the desired replica count at time now:
// desired = ceil(baselineReplicas × factor[level]), capped at MaxReplicas,
// where level is the highest level among windows containing now.
// Overlapping events never add up.
func Evaluate(events []LoadEvent, c Config, now time.Time) Decision {
	windows, skipped := Windows(events, c)
	d := Decision{Level: LevelNone, Skipped: skipped}
	for _, w := range windows {
		switch {
		case now.Before(w.Start):
			d.Upcoming = append(d.Upcoming, w)
		case !now.After(w.End):
			if w.Level > LevelNone {
				d.Active = append(d.Active, w)
				if w.Level > d.Level {
					d.Level = w.Level
				}
			}
		}
	}
	sort.SliceStable(d.Active, func(i, j int) bool { return d.Active[i].Level > d.Active[j].Level })
	sort.SliceStable(d.Upcoming, func(i, j int) bool { return d.Upcoming[i].Start.Before(d.Upcoming[j].Start) })

	d.Factor = c.Factors[d.Level]
	if d.Factor <= 0 {
		d.Factor = 1
	}
	d.Desired = int(math.Ceil(float64(c.BaselineReplicas) * d.Factor))
	if d.Desired < 1 {
		d.Desired = 1
	}
	if c.MaxReplicas > 0 && d.Desired > c.MaxReplicas {
		d.Desired = c.MaxReplicas
	}
	return d
}

func joinTags(t []string) string {
	out := ""
	for i, s := range t {
		if i > 0 {
			out += ", "
		}
		out += s
	}
	return out
}
