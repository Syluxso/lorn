package lorn

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"
)

// Usage is a token count for one call or a roll-up.
type Usage struct {
	Input  int `json:"input,omitempty"`
	Output int `json:"output,omitempty"`
	Total  int `json:"total,omitempty"`
}

func (u Usage) empty() bool { return u.Input == 0 && u.Output == 0 && u.Total == 0 }

func addUsage(a, b Usage) Usage {
	return Usage{Input: a.Input + b.Input, Output: a.Output + b.Output, Total: a.Total + b.Total}
}

// UsageConfig selects how token counts are recorded.
// Driver none stores nothing. missing ignore leaves gaps at zero.
// missing estimate fills a zero result from text length.
type UsageConfig struct {
	Driver  string   `yaml:"driver"`
	Missing string   `yaml:"missing"`
	Fields  []string `yaml:"fields"`
}

// UsageCounter computes token counts for one model call.
type UsageCounter interface {
	Count(ctx context.Context, req Completion, res CompletionResult) (Usage, error)
}

var (
	usageMu      sync.Mutex
	usageCounter = map[string]UsageCounter{}
)

// RegisterUsage adds a counter. Call it before the turn runs.
func RegisterUsage(name string, counter UsageCounter) {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || counter == nil {
		return
	}
	usageMu.Lock()
	defer usageMu.Unlock()
	usageCounter[name] = counter
}

func lookupUsage(name string) (UsageCounter, bool) {
	usageMu.Lock()
	defer usageMu.Unlock()
	c, ok := usageCounter[strings.ToLower(name)]
	return c, ok
}

type providerCounter struct{}

func (providerCounter) Count(_ context.Context, _ Completion, res CompletionResult) (Usage, error) {
	return res.Usage, nil
}

type estimateCounter struct{}

func (estimateCounter) Count(_ context.Context, req Completion, res CompletionResult) (Usage, error) {
	in := 0
	for _, msg := range req.Messages {
		in += estimateTokens(msg.Content)
	}
	out := estimateTokens(res.Text)
	return Usage{Input: in, Output: out, Total: in + out}, nil
}

func estimateTokens(text string) int {
	n := utf8.RuneCountInString(text)
	if n == 0 {
		return 0
	}
	tokens := n / 4
	if tokens < 1 {
		return 1
	}
	return tokens
}

func init() {
	RegisterUsage("provider", providerCounter{})
	RegisterUsage("estimate", estimateCounter{})
}

func resolveUsageDriver(cfg *Config, spec InvocationSpec, req EnqueueRequest) string {
	driver := firstNonEmpty(req.Usage, spec.Usage, "")
	if driver == "" && cfg != nil {
		driver = cfg.Usage.Driver
	}
	if strings.TrimSpace(driver) == "" {
		return "none"
	}
	return strings.ToLower(strings.TrimSpace(driver))
}

func (rt *Runtime) countUsage(ctx context.Context, req Completion, res CompletionResult, driver string) (Usage, error) {
	driver = strings.ToLower(strings.TrimSpace(driver))
	if driver == "" || driver == "none" {
		return Usage{}, nil
	}
	counter, ok := lookupUsage(driver)
	if !ok {
		return Usage{}, fmt.Errorf("lorn: unknown usage counter %q", driver)
	}
	u, err := counter.Count(ctx, req, res)
	if err != nil {
		return Usage{}, err
	}
	missing := "ignore"
	var fields []string
	if rt.cfg != nil {
		if rt.cfg.Usage.Missing != "" {
			missing = strings.ToLower(strings.TrimSpace(rt.cfg.Usage.Missing))
		}
		fields = rt.cfg.Usage.Fields
	}
	switch missing {
	case "", "ignore":
	case "estimate":
		if u.empty() && driver != "estimate" {
			u, err = estimateCounter{}.Count(ctx, req, res)
			if err != nil {
				return Usage{}, err
			}
		}
	default:
		return Usage{}, fmt.Errorf("lorn: unknown usage missing %q", rt.cfg.Usage.Missing)
	}
	return keepUsageFields(u, fields), nil
}

func keepUsageFields(u Usage, fields []string) Usage {
	if len(fields) == 0 {
		return u
	}
	var out Usage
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
