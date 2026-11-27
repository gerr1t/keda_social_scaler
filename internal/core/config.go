package core

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Metadata keys understood by the core (provider-specific keys are prefixed
// with the provider name, e.g. "buffer.organizationId").
const (
	KeyProvider         = "provider"
	KeyTagPrefix        = "tagPrefix"
	KeyFactors          = "factors"
	KeyBaselineReplicas = "baselineReplicas"
	KeyMaxReplicas      = "maxReplicas"
	KeyLeadTime         = "leadTime"
	KeyHoldTime         = "holdTime"
	KeyChannelIDs       = "channelIds"
)

// Defaults.
const (
	DefaultTagPrefix        = "load:"
	DefaultBaselineReplicas = 1
	DefaultLeadTime         = 10 * time.Minute
	DefaultHoldTime         = 120 * time.Minute
)

// DefaultFactors maps each level to its replica multiplier.
func DefaultFactors() map[Level]float64 {
	return map[Level]float64{LevelNone: 1, LevelLow: 2, LevelMedium: 5, LevelHigh: 10}
}

// Config is the scaling configuration of one ScaledObject trigger.
type Config struct {
	Provider         string
	TagPrefix        string
	Factors          map[Level]float64
	BaselineReplicas int
	// MaxReplicas caps the desired count; 0 means no cap (the ScaledObject's
	// maxReplicaCount still applies).
	MaxReplicas int
	Lead        map[Level]time.Duration
	Hold        map[Level]time.Duration
	// ChannelIDs restricts events to these channels; empty means all.
	ChannelIDs map[string]bool
}

// ParseConfig reads the core settings from ScaledObject trigger metadata.
func ParseConfig(meta map[string]string) (Config, error) {
	c := Config{
		Provider:         "buffer",
		TagPrefix:        DefaultTagPrefix,
		Factors:          DefaultFactors(),
		BaselineReplicas: DefaultBaselineReplicas,
		Lead:             perLevelDuration(DefaultLeadTime),
		Hold:             perLevelDuration(DefaultHoldTime),
	}
	if v := strings.TrimSpace(meta[KeyProvider]); v != "" {
		c.Provider = strings.ToLower(v)
	}
	if v, ok := meta[KeyTagPrefix]; ok && strings.TrimSpace(v) != "" {
		c.TagPrefix = strings.TrimSpace(v)
	}
	if v := meta[KeyFactors]; strings.TrimSpace(v) != "" {
		if err := parseLevelMap(v, func(l *Level, s string) error {
			f, err := strconv.ParseFloat(s, 64)
			if err != nil || f < 0 {
				return fmt.Errorf("invalid factor %q", s)
			}
			if l == nil {
				return fmt.Errorf("factors need a level, e.g. high=10")
			}
			c.Factors[*l] = f
			return nil
		}); err != nil {
			return c, fmt.Errorf("%s: %w", KeyFactors, err)
		}
	}
	var err error
	if c.BaselineReplicas, err = intOr(meta, KeyBaselineReplicas, DefaultBaselineReplicas); err != nil {
		return c, err
	}
	if c.BaselineReplicas < 1 {
		return c, fmt.Errorf("%s must be >= 1", KeyBaselineReplicas)
	}
	if c.MaxReplicas, err = intOr(meta, KeyMaxReplicas, 0); err != nil {
		return c, err
	}
	if v := meta[KeyLeadTime]; strings.TrimSpace(v) != "" {
		if err := parseDurations(v, c.Lead); err != nil {
			return c, fmt.Errorf("%s: %w", KeyLeadTime, err)
		}
	}
	if v := meta[KeyHoldTime]; strings.TrimSpace(v) != "" {
		if err := parseDurations(v, c.Hold); err != nil {
			return c, fmt.Errorf("%s: %w", KeyHoldTime, err)
		}
	}
	if v := strings.TrimSpace(meta[KeyChannelIDs]); v != "" {
		c.ChannelIDs = map[string]bool{}
		for _, id := range strings.Split(v, ",") {
			if id = strings.TrimSpace(id); id != "" {
				c.ChannelIDs[id] = true
			}
		}
	}
	return c, nil
}

// MaxHold returns the longest hold time of all levels.
func (c Config) MaxHold() time.Duration {
	var m time.Duration
	for _, d := range c.Hold {
		if d > m {
			m = d
		}
	}
	return m
}

func perLevelDuration(d time.Duration) map[Level]time.Duration {
	m := map[Level]time.Duration{}
	for _, l := range Levels {
		m[l] = d
	}
	return m
}

// parseDurations accepts "10m" (all levels), "high=15m" (one level) or a
// comma-separated mix such as "10m,high=15m". Plain values apply first.
func parseDurations(s string, into map[Level]time.Duration) error {
	return parseLevelMap(s, func(l *Level, v string) error {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return fmt.Errorf("invalid duration %q", v)
		}
		if l == nil {
			for _, lv := range Levels {
				into[lv] = d
			}
			return nil
		}
		into[*l] = d
		return nil
	})
}

// parseLevelMap calls set for each comma-separated entry. Entries without a
// level ("10m") are applied before entries with one ("high=15m").
func parseLevelMap(s string, set func(l *Level, v string) error) error {
	var plain []string
	type kv struct {
		l Level
		v string
	}
	var leveled []kv
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, hasEq := strings.Cut(part, "=")
		if !hasEq {
			plain = append(plain, part)
			continue
		}
		l, ok := ParseLevel(k)
		if !ok {
			return fmt.Errorf("unknown level %q", k)
		}
		leveled = append(leveled, kv{l, strings.TrimSpace(v)})
	}
	for _, v := range plain {
		if err := set(nil, v); err != nil {
			return err
		}
	}
	for _, e := range leveled {
		l := e.l
		if err := set(&l, e.v); err != nil {
			return err
		}
	}
	return nil
}

func intOr(meta map[string]string, key string, def int) (int, error) {
	v := strings.TrimSpace(meta[key])
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid integer %q", key, v)
	}
	return n, nil
}
