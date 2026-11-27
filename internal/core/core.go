// Package core holds the provider-agnostic model: load levels, scheduled load
// events, per-ScaledObject scaling configuration and the evaluator that turns
// a schedule into a desired replica count.
package core

import (
	"fmt"
	"strings"
	"time"
)

// Level is the expected load of a scheduled post.
type Level int

const (
	LevelNone Level = iota
	LevelLow
	LevelMedium
	LevelHigh
)

var levelNames = map[Level]string{
	LevelNone:   "none",
	LevelLow:    "low",
	LevelMedium: "medium",
	LevelHigh:   "high",
}

// Levels lists all levels from lowest to highest.
var Levels = []Level{LevelNone, LevelLow, LevelMedium, LevelHigh}

func (l Level) String() string {
	if n, ok := levelNames[l]; ok {
		return n
	}
	return fmt.Sprintf("level(%d)", int(l))
}

// ParseLevel parses "none", "low", "medium" or "high" (case-insensitive).
func ParseLevel(s string) (Level, bool) {
	s = strings.ToLower(strings.TrimSpace(s))
	for l, n := range levelNames {
		if n == s {
			return l, true
		}
	}
	return LevelNone, false
}

// Status is the publication status of a scheduled item, normalized across providers.
type Status string

const (
	StatusScheduled  Status = "scheduled"
	StatusPublishing Status = "publishing"
	StatusPublished  Status = "published"
)

// LoadEvent is a scheduled publication that may cause load. Providers fill in
// everything except the level: tags are mapped to a level per ScaledObject,
// because each ScaledObject can use its own tag prefix.
type LoadEvent struct {
	Provider  string    `json:"provider"`
	ID        string    `json:"id"`
	Channel   string    `json:"channel"`
	Service   string    `json:"service,omitempty"`
	PublishAt time.Time `json:"publishAt"`
	Status    Status    `json:"status"`
	// Manual is true when the scheduler only notifies a human who publishes by
	// hand, so the actual publication time is uncertain.
	Manual bool     `json:"manual,omitempty"`
	Tags   []string `json:"tags"`
}

// LevelFromTags returns the highest level among tags of the form <prefix><level>.
// found is false when no tag carries the prefix with a known level. Tags that
// carry the prefix but an unknown level are returned in unknown.
func LevelFromTags(tags []string, prefix string) (level Level, found bool, unknown []string) {
	p := strings.ToLower(prefix)
	for _, t := range tags {
		lt := strings.ToLower(strings.TrimSpace(t))
		if !strings.HasPrefix(lt, p) {
			continue
		}
		l, ok := ParseLevel(strings.TrimPrefix(lt, p))
		if !ok {
			unknown = append(unknown, t)
			continue
		}
		if !found || l > level {
			level = l
		}
		found = true
	}
	return level, found, unknown
}
