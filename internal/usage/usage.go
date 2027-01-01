// Package usage holds the built-in token counters and records usage for a model call.
package usage

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/limits"
)

func init() {
	core.RegisterUsage("provider", provider{})
	core.RegisterUsage("estimate", estimate{})
}

type provider struct{}

func (provider) Count(_ context.Context, _ core.Completion, res core.CompletionResult) (core.Usage, error) {
	return res.Usage, nil
}

type estimate struct{}

func (estimate) Count(_ context.Context, req core.Completion, res core.CompletionResult) (core.Usage, error) {
	in := 0
	for _, msg := range req.Messages {
		in += Estimate(msg.Content)
	}
	out := Estimate(res.Text)
	return core.Usage{Input: in, Output: out, Total: in + out}, nil
}

// Estimate is roughly four characters per token, and at least one for non-empty text.
func Estimate(text string) int {
	n := utf8.RuneCountInString(text)
	if n == 0 {
		return 0
	}
	if n/4 < 1 {
		return 1
	}
	return n / 4
}

// Resolve picks the counter: the request, then the invocation, then config. Empty is none.
func Resolve(cfg *core.Config, spec core.InvocationSpec, req core.EnqueueRequest) string {
	driver := limits.FirstNonEmpty(req.Usage, spec.Usage)
	if driver == "" && cfg != nil {
		driver = cfg.Usage.Driver
	}
	if strings.TrimSpace(driver) == "" {
		return "none"
	}
	return strings.ToLower(strings.TrimSpace(driver))
}

// Count records usage for one model call with the named counter.
// usage.missing estimate fills a zero count. usage.fields keeps only the listed fields.
func Count(ctx context.Context, cfg *core.Config, req core.Completion, res core.CompletionResult, driver string) (core.Usage, error) {
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" || driver == "none" {
		return core.Usage{}, nil
	}
	counter, ok := core.LookupUsage(driver)
	if !ok {
		return core.Usage{}, fmt.Errorf("lorn: unknown usage counter %q", driver)
	}
	u, err := counter.Count(ctx, req, res)
	if err != nil {
		return core.Usage{}, err
	}
	missing := "ignore"
	var fields []string
	if cfg != nil {
		if cfg.Usage.Missing != "" {
			missing = strings.ToLower(strings.TrimSpace(cfg.Usage.Missing))
		}
		fields = cfg.Usage.Fields
	}
	switch missing {
	case "", "ignore":
	case "estimate":
		if u.Empty() && driver != "estimate" {
			u, err = estimate{}.Count(ctx, req, res)
			if err != nil {
				return core.Usage{}, err
			}
		}
	default:
		return core.Usage{}, fmt.Errorf("lorn: unknown usage missing %q", cfg.Usage.Missing)
	}
	return keep(u, fields), nil
}

func keep(u core.Usage, fields []string) core.Usage {
	if len(fields) == 0 {
		return u
	}
	var out core.Usage
	for _, field := range fields {
		switch strings.ToLower(strings.TrimSpace(field)) {
		case "input":
			out.Input = u.Input
		case "output":
			out.Output = u.Output
		case "total":
			out.Total = u.Total
		}
	}
	return out
}
