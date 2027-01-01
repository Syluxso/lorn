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

// CompressionConfig selects a strategy. Driver none is the default.
type CompressionConfig struct {
	Driver string `yaml:"driver"`
	Limit  int    `yaml:"limit"`
}

type CompressionOpener func(limit int) Compactor

var (
	compactMu     sync.Mutex
	compactOpener = map[string]CompressionOpener{}
)

// RegisterCompression adds a strategy. Call it before the turn runs.
// A later registration replaces the same name.
func RegisterCompression(name string, open CompressionOpener) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || open == nil {
		return
	}
	compactMu.Lock()
	defer compactMu.Unlock()
	compactOpener[name] = open
}

func lookupCompression(name string) (CompressionOpener, bool) {
	compactMu.Lock()
	defer compactMu.Unlock()
	open, ok := compactOpener[strings.ToLower(name)]
	return open, ok
}

func init() {
	RegisterCompression("window", func(limit int) Compactor { return WindowCompression{Limit: limit} })
}

// WindowCompression keeps the last Limit messages.
type WindowCompression struct {
	Limit int
}

// Compact returns the tail of msgs when the list is longer than Limit.
func (w WindowCompression) Compact(_ context.Context, msgs []Message) ([]Message, error) {
	if w.Limit <= 0 || len(msgs) <= w.Limit {
		return msgs, nil
	}
	out := make([]Message, w.Limit)
	copy(out, msgs[len(msgs)-w.Limit:])
	return out, nil
}

func resolveCompression(cfg *Config, spec InvocationSpec, req EnqueueRequest) (string, int) {
	driver := firstNonEmpty(req.Compression, spec.Compression.Driver)
	limit := req.CompressionLimit
	if limit == 0 {
		limit = spec.Compression.Limit
	}
	if cfg != nil {
		if driver == "" {
			driver = cfg.Compression.Driver
		}
		if limit == 0 {
			limit = cfg.Compression.Limit
		}
	}
	if strings.TrimSpace(driver) == "" {
		driver = "none"
	}
	return strings.ToLower(strings.TrimSpace(driver)), limit
}

func (rt *Runtime) compact(ctx context.Context, rec RunRecord, msgs []Message) ([]Message, error) {
	driver := strings.ToLower(strings.TrimSpace(rec.Compression))
	if driver == "" || driver == "none" || rec.CompressionLimit <= 0 || len(msgs) <= rec.CompressionLimit {
		return msgs, nil
	}
	open, ok := lookupCompression(driver)
	if !ok {
		return nil, fmt.Errorf("lorn: unknown compression %q", rec.Compression)
	}
	return open(rec.CompressionLimit).Compact(ctx, msgs)
}
