package lorn

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// Compactor shrinks context messages before a model call.
// It runs only when context is on and the message count is above the limit.
type Compactor interface {
	Compact(ctx context.Context, msgs []Message) ([]Message, error)
}

// CompactionConfig selects a strategy. Driver none is the default.
type CompactionConfig struct {
	Driver string `yaml:"driver"`
	Limit  int    `yaml:"limit"`
}

type CompactionOpener func(limit int) Compactor

var (
	compactMu     sync.Mutex
	compactOpener = map[string]CompactionOpener{}
)

// RegisterCompactor adds a strategy. Call it before the turn runs.
// A later registration replaces the same name.
func RegisterCompactor(name string, open CompactionOpener) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || open == nil {
		return
	}
	compactMu.Lock()
	defer compactMu.Unlock()
	compactOpener[name] = open
}

func lookupCompactor(name string) (CompactionOpener, bool) {
	compactMu.Lock()
	defer compactMu.Unlock()
	open, ok := compactOpener[strings.ToLower(name)]
	return open, ok
}

func init() {
	RegisterCompactor("window", func(limit int) Compactor { return WindowCompactor{Limit: limit} })
}

// WindowCompactor keeps the last Limit messages.
type WindowCompactor struct {
	Limit int
}

// Compact returns the tail of msgs when the list is longer than Limit.
func (w WindowCompactor) Compact(_ context.Context, msgs []Message) ([]Message, error) {
	if w.Limit <= 0 || len(msgs) <= w.Limit {
		return msgs, nil
	}
	out := make([]Message, w.Limit)
	copy(out, msgs[len(msgs)-w.Limit:])
	return out, nil
}

func resolveCompaction(cfg *Config, spec TurnSpec, req SubmitRequest) (string, int) {
	driver := firstNonEmpty(req.Compaction, spec.Compaction.Driver)
	limit := req.CompactionLimit
	if limit == 0 {
		limit = spec.Compaction.Limit
	}
	if cfg != nil {
		if driver == "" {
			driver = cfg.Compaction.Driver
		}
		if limit == 0 {
			limit = cfg.Compaction.Limit
		}
	}
	if strings.TrimSpace(driver) == "" {
		driver = "none"
	}
	return strings.ToLower(strings.TrimSpace(driver)), limit
}

func (rt *Runtime) compact(ctx context.Context, rec RunRecord, msgs []Message) ([]Message, error) {
	driver := strings.ToLower(strings.TrimSpace(rec.Compaction))
	if driver == "" || driver == "none" || rec.CompactionLimit <= 0 || len(msgs) <= rec.CompactionLimit {
		return msgs, nil
	}
	open, ok := lookupCompactor(driver)
	if !ok {
		return nil, fmt.Errorf("lorn: unknown compactor %q", rec.Compaction)
	}
	return open(rec.CompactionLimit).Compact(ctx, msgs)
}
