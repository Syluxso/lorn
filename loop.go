package lorn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// Loop runs the model calls (and optional tool calls) for one turn.
// The default implementation ships with Lorn. Callers may embed it or supply their own.
type Loop interface {
	Run(ctx context.Context, rt *Runtime, rec RunRecord) error
}

// DefaultLoop is the built-in loop.
// It respects maxLoops (config or per-turn override) and will call registered tools
// when the model returns tool_calls and the envelope allows them.
// Zero tools or maxLoops <= 1 keeps the original fixed-step behavior.
type DefaultLoop struct{}

// Run executes the turn.
func (DefaultLoop) Run(ctx context.Context, rt *Runtime, rec RunRecord) error {
	return rt.executeSteps(ctx, rec)
}

// maxLoopsFor returns the effective limit for this turn.
// Per-turn override wins; otherwise config; otherwise 1 (single pass).
func maxLoopsFor(cfg *Config, rec RunRecord) int {
	if rec.MaxLoops > 0 {
		return rec.MaxLoops
	}
	if cfg != nil && cfg.MaxLoops > 0 {
		return cfg.MaxLoops
	}
	return 1
}

// parseToolCalls extracts tool calls from model text when present.
// Returns nil when the text is not a tool-call payload.
func parseToolCalls(text string) []struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
} {
	var probe struct {
		ToolCalls []struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		} `json:"tool_calls"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(text)), &probe); err != nil {
		return nil
	}
	if len(probe.ToolCalls) == 0 {
		return nil
	}
	return probe.ToolCalls
}

// callTools runs each allowed, registered tool and returns result messages.
func callTools(ctx context.Context, calls []struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}, allow []string) []Message {
	var out []Message
	for _, c := range calls {
		if len(allow) > 0 && !contains(allow, c.Name) {
			out = append(out, Message{Role: "tool", Content: fmt.Sprintf("tool %s is not allowed", c.Name)})
			continue
		}
		t, ok := lookupTool(c.Name)
		if !ok {
			out = append(out, Message{Role: "tool", Content: fmt.Sprintf("tool %s is not registered", c.Name)})
			continue
		}
		res, err := t.Call(ctx, c.Arguments)
		if err != nil {
			out = append(out, Message{Role: "tool", Content: err.Error()})
			continue
		}
		out = append(out, Message{Role: "tool", Content: res})
	}
	return out
}
