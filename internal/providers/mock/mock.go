// Package mock is a provider for tests and demos that serves a fixed schedule
// from trigger metadata, without calling any external service.
//
// mock.events is a semicolon-separated list of <time>=<tag>[|<tag>...], where
// <time> is RFC 3339 or an offset from the moment the provider was created
// ("+15m", "-1h"):
//
//	mock.events: "+15m=load:high; 2026-12-01T19:00:00Z=load:low|promo"
package mock

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/providers"
)

const (
	Name      = "mock"
	KeyEvents = "mock.events"
)

type Provider struct {
	spec   string
	events []core.LoadEvent
}

// Factory parses mock.events relative to now.
func Factory(now func() time.Time) providers.Factory {
	return func(meta map[string]string) (providers.Provider, error) {
		spec := strings.TrimSpace(meta[KeyEvents])
		events, err := Parse(spec, now())
		if err != nil {
			return nil, err
		}
		return &Provider{spec: spec, events: events}, nil
	}
}

// Parse parses a mock.events specification.
func Parse(spec string, base time.Time) ([]core.LoadEvent, error) {
	var events []core.LoadEvent
	for i, item := range strings.Split(spec, ";") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		at, tags, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("%s: entry %q must look like <time>=<tag>", KeyEvents, item)
		}
		at = strings.TrimSpace(at)
		var t time.Time
		if strings.HasPrefix(at, "+") || strings.HasPrefix(at, "-") {
			d, err := time.ParseDuration(at)
			if err != nil {
				return nil, fmt.Errorf("%s: invalid offset %q", KeyEvents, at)
			}
			t = base.Add(d)
		} else {
			var err error
			if t, err = time.Parse(time.RFC3339, at); err != nil {
				return nil, fmt.Errorf("%s: invalid time %q", KeyEvents, at)
			}
		}
		var tagList []string
		for _, tag := range strings.Split(tags, "|") {
			if tag = strings.TrimSpace(tag); tag != "" {
				tagList = append(tagList, tag)
			}
		}
		events = append(events, core.LoadEvent{
			Provider: Name, ID: fmt.Sprintf("mock-%d", i+1), Channel: "mock",
			PublishAt: t.UTC(), Status: core.StatusScheduled, Tags: tagList,
		})
	}
	return events, nil
}

func (p *Provider) Name() string                { return Name }
func (p *Provider) Key() string                 { return Name + "/" + p.spec }
func (p *Provider) PollInterval() time.Duration { return time.Minute }

func (p *Provider) Fetch(_ context.Context, from, to time.Time) ([]core.LoadEvent, error) {
	var out []core.LoadEvent
	for _, e := range p.events {
		if !e.PublishAt.Before(from) && !e.PublishAt.After(to) {
			out = append(out, e)
		}
	}
	return out, nil
}
