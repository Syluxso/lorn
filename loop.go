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

// ToolCall is one request from the model.
type ToolCall struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// parseToolCalls extracts tool calls from model text when present.
// Returns nil when the text is not a tool-call payload.
func parseToolCalls(text string) []ToolCall {
	var probe struct {
		ToolCalls []ToolCall `json:"tool_calls"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(text)), &probe); err != nil {
		return nil
	}
	if len(probe.ToolCalls) == 0 {
		return nil
	}
	return probe.ToolCalls
}

// callTools runs each allowed, registered tool and returns one result per call.
func callTools(ctx context.Context, calls []ToolCall, allow []string) []ToolCall {
	var out []ToolCall
	for _, c := range calls {
		res := ToolCall{Name: c.Name}
		switch {
		case len(allow) > 0 && !contains(allow, c.Name):
			res.Arguments = map[string]any{"error": fmt.Sprintf("tool %s is not allowed", c.Name)}
		default:
			t, ok := lookupTool(c.Name)
			if !ok {
				res.Arguments = map[string]any{"error": fmt.Sprintf("tool %s is not registered", c.Name)}
				break
			}
			text, err := t.Call(ctx, c.Arguments)
			if err != nil {
				res.Arguments = map[string]any{"error": err.Error()}
				break
			}
			res.Arguments = map[string]any{"result": text}
		}
		out = append(out, res)
	}
	return out
}

func toolResultText(c ToolCall) string {
	raw, err := json.Marshal(c.Arguments)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}
