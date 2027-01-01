package lorn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
)

// Loop runs the model calls (and optional tool calls) for one turn.
// The default implementation ships with Lorn. Callers may embed it or supply their own.
type Loop interface {
	Run(ctx context.Context, rt *Runtime, rec RunRecord) error
}

// DefaultLoop is the built-in loop.
// Tool mode none, or an empty tool list, is one model pass per named step.
// auto, required, sequential, and parallel pass tool definitions and run tool calls.
// maxLoops caps the model calls in that tool path. The per-turn value wins.
type DefaultLoop struct{}

// Run executes the turn.
func (DefaultLoop) Run(ctx context.Context, rt *Runtime, rec RunRecord) error {
	return rt.executeSteps(ctx, rec)
}

// resolveToolPolicy picks one policy. The enqueue value wins, then the invocation, then the mode.
// An empty value is none.
func resolveToolPolicy(req, turn, env string) (string, error) {
	raw := firstNonEmpty(req, turn, env)
	mode := strings.ToLower(strings.TrimSpace(raw))
	switch mode {
	case "", "none", "auto", "required", "sequential", "parallel":
		if mode == "" {
			return "none", nil
		}
		return mode, nil
	default:
		return "", fmt.Errorf("lorn: unknown tool policy %q", raw)
	}
}

// maxLoopsFor returns the effective limit for this turn.
// Per-turn override wins; otherwise config; otherwise 8.
func maxLoopsFor(cfg *Config, rec RunRecord) int {
	if rec.MaxLoops > 0 {
		return rec.MaxLoops
	}
	if cfg != nil && cfg.MaxLoops > 0 {
		return cfg.MaxLoops
	}
	return 8
}

// ToolCall is one request from the model.
type ToolCall struct {
	ID        string         `json:"id,omitempty"`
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

// callTools runs allowed, registered tools and returns one result per executed call.
// sequential runs only the first call. parallel runs the rest of the calls together.
func callTools(ctx context.Context, calls []ToolCall, allow []string, mode string) []ToolCall {
	if len(calls) == 0 {
		return nil
	}
	if mode == "sequential" {
		calls = calls[:1]
	}
	if mode == "parallel" && len(calls) > 1 {
		out := make([]ToolCall, len(calls))
		var wg sync.WaitGroup
		for i, c := range calls {
			wg.Add(1)
			go func(i int, c ToolCall) {
				defer wg.Done()
				out[i] = runOneTool(ctx, c, allow)
			}(i, c)
		}
		wg.Wait()
		return out
	}
	out := make([]ToolCall, 0, len(calls))
	for _, c := range calls {
		out = append(out, runOneTool(ctx, c, allow))
	}
	return out
}

func runOneTool(ctx context.Context, c ToolCall, allow []string) ToolCall {
	res := ToolCall{ID: c.ID, Name: c.Name}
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
	return res
}

func callsFromResult(rec RunRecord, out CompletionResult) []ToolCall {
	if len(out.ToolCalls) > 0 {
		return out.ToolCalls
	}
	if rec.TextProtocol && rec.Fence != "" {
		return parseFencedToolCalls(out.Text, rec.Fence)
	}
	return nil
}

func parseFencedToolCalls(text, fence string) []ToolCall {
	start := "<<" + fence + ">>"
	end := "<</" + fence + ">>"
	i := strings.Index(text, start)
	if i < 0 {
		return nil
	}
	j := strings.Index(text[i+len(start):], end)
	if j < 0 {
		return nil
	}
	inner := text[i+len(start) : i+len(start)+j]
	return parseToolCalls(inner)
}

func toolResultText(c ToolCall) string {
	raw, err := json.Marshal(c.Arguments)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}
