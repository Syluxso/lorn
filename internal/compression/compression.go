// Package compression holds the built-in window strategy and picks a strategy for a run.
package compression

import (
	"context"
	"fmt"
	"strings"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/limits"
)

func init() {
	core.RegisterCompression("window", func(limit int) core.Compactor { return Window{Limit: limit} })
	// The runtime runs "summary" itself, because it needs the model and the store.
	// This fallback only serves a custom loop that calls Apply directly: it keeps a window.
	core.RegisterCompression("summary", func(limit int) core.Compactor { return Window{Limit: limit} })
}

// Window keeps the last Limit messages.
type Window struct {
	Limit int
}

// Compact returns the tail of msgs when the list is longer than Limit.
func (w Window) Compact(_ context.Context, msgs []core.Message) ([]core.Message, error) {
	if w.Limit <= 0 || len(msgs) <= w.Limit {
		return msgs, nil
	}
	out := make([]core.Message, w.Limit)
	copy(out, msgs[len(msgs)-w.Limit:])
	return out, nil
}

// Resolve picks the strategy and limit: the request, then the invocation, then config.
func Resolve(cfg *core.Config, spec core.InvocationSpec, req core.EnqueueRequest) (string, int) {
	driver := limits.FirstNonEmpty(req.Compression, spec.Compression.Driver)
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

// Apply runs the run's strategy when the message count is above its limit.
func Apply(ctx context.Context, rec core.RunRecord, msgs []core.Message) ([]core.Message, error) {
	driver := strings.ToLower(strings.TrimSpace(rec.Compression))
	if driver == "" || driver == "none" || rec.CompressionLimit <= 0 || len(msgs) <= rec.CompressionLimit {
		return msgs, nil
	}
	open, ok := core.LookupCompression(driver)
	if !ok {
		return nil, fmt.Errorf("lorn: unknown compression %q", rec.Compression)
	}
	return open(rec.CompressionLimit).Compact(ctx, msgs)
}
