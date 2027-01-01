package lorn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

type childSpec struct {
	Invocation       string `json:"invocation"`
	Input            string `json:"input"`
	Mode             string `json:"mode"`
	ToolPolicy       string `json:"toolPolicy"`
	InheritContext   *bool  `json:"inheritContext"`
	Wait             *bool  `json:"wait"`
	Model            string `json:"model"`
	MaxLoops         int    `json:"maxLoops"`
	Compression      string `json:"compression"`
	CompressionLimit int    `json:"compressionLimit"`
	Usage            string `json:"usage"`
}

func parseChildren(text string) []childSpec {
	var probe struct {
		Children []childSpec `json:"children"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(text)), &probe); err != nil {
		return nil
	}
	return probe.Children
}

func encodeMessages(msgs []Message) string {
	if len(msgs) == 0 {
		return ""
	}
	raw, err := json.Marshal(msgs)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeMessages(raw string) []Message {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var msgs []Message
	if err := json.Unmarshal([]byte(raw), &msgs); err != nil {
		return nil
	}
	return msgs
}

func (rt *Runtime) parentSnapshot(ctx context.Context, id string) ([]Message, error) {
	rec, err := rt.async.Get(ctx, Scope{}, id)
	if err != nil {
		return nil, err
	}
	env, err := rt.liveMode(rec.Mode)
	if err != nil {
		return nil, err
	}
	var msgs []Message
	if env.System != "" {
		msgs = append(msgs, Message{Role: "system", Content: env.System})
	}
	if rec.Input != "" {
		msgs = append(msgs, Message{Role: "user", Content: rec.Input})
	}
	steps, err := rt.mem.Steps(ctx, Scope{}, id)
	if err != nil {
		return nil, err
	}
	for _, step := range steps {
		if step.Role == "" || step.Role == "invocation" {
			continue
		}
		msgs = append(msgs, Message{Role: step.Role, Content: step.Content})
	}
	return msgs, nil
}

type spawnTool struct {
	rt *Runtime
}

func (s spawnTool) Name() string { return "lorn.spawn" }
func (s spawnTool) Description() string {
	return "Starts one child invocation."
}
func (s spawnTool) Parameters() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"invocation":       map[string]any{"type": "string"},
			"input":            map[string]any{"type": "string"},
			"mode":             map[string]any{"type": "string"},
			"toolPolicy":       map[string]any{"type": "string"},
			"inheritContext":   map[string]any{"type": "boolean"},
			"wait":             map[string]any{"type": "boolean"},
			"model":            map[string]any{"type": "string"},
			"maxLoops":         map[string]any{"type": "number"},
			"compression":      map[string]any{"type": "string"},
			"compressionLimit": map[string]any{"type": "number"},
			"usage":            map[string]any{"type": "string"},
			"conversation":     map[string]any{"type": "string"},
		},
	}
}

func (s spawnTool) Call(ctx context.Context, args map[string]any) (string, error) {
	state, _ := ctx.Value(loopKey{}).(loopState)
	if state.rec.ID == "" {
		return "", fmt.Errorf("lorn: spawn needs a parent invocation")
	}
	req := EnqueueRequest{
		Invocation:       strArg(args, "invocation"),
		Input:            strArg(args, "input"),
		Mode:             strArg(args, "mode"),
		ToolPolicy:       strArg(args, "toolPolicy"),
		Model:            strArg(args, "model"),
		MaxLoops:         intArg(args, "maxLoops"),
		Compression:      strArg(args, "compression"),
		CompressionLimit: intArg(args, "compressionLimit"),
		Usage:            strArg(args, "usage"),
		ConversationID:   strArg(args, "conversation"),
		ParentID:         state.rec.ID,
		ParentType:       "invocation",
		ParentMessages:   append([]Message(nil), state.messages...),
		EntityID:         state.rec.EntityID,
		Owner:            state.rec.Owner,
	}
	if v, ok := args["inheritContext"].(bool); ok {
		req.InheritContext = boolPtr(v)
	}
	if v, ok := args["wait"].(bool); ok {
		req.Wait = boolPtr(v)
	}
	id, err := s.rt.Enqueue(ctx, req)
	if err != nil {
		return "", err
	}
	if req.Wait != nil && *req.Wait {
		if err := s.rt.Await(ctx, Scope{}, id); err != nil {
			return "", err
		}
		child, err := s.rt.Get(ctx, Scope{}, id)
		if err != nil {
			return "", err
		}
		return childFinalText(child), nil
	}
	return id, nil
}

func strArg(args map[string]any, key string) string {
	v, _ := args[key].(string)
	return v
}

func intArg(args map[string]any, key string) int {
	switch v := args[key].(type) {
	case int:
		return v
	case float64:
		return int(v)
	case json.Number:
		n, _ := v.Int64()
		return int(n)
	default:
		return 0
	}
}

func (rt *Runtime) limitChild(ctx context.Context, parent RunRecord, req *EnqueueRequest) error {
	mode, err := rt.liveMode(parent.Mode)
	if err != nil {
		return err
	}
	if strings.TrimSpace(req.Mode) == "" {
		return fmt.Errorf("lorn: child invocation needs a mode")
	}
	if !mode.Children.Enabled {
		return fmt.Errorf("lorn: mode cannot spawn")
	}
	if len(mode.Children.Modes) == 0 || !contains(mode.Children.Modes, req.Mode) {
		return fmt.Errorf("lorn: child mode %q is not allowed", req.Mode)
	}
	childMode, err := rt.liveMode(req.Mode)
	if err != nil {
		return err
	}
	spec := rt.cfg.Invocations[req.Invocation]
	if req.Invocation == "" {
		spec = rt.cfg.Invocations["agent"]
	}
	model := firstNonEmpty(req.Model, spec.Model, childMode.Model, "echo")
	if len(mode.Children.Models) == 0 || !contains(mode.Children.Models, model) {
		return fmt.Errorf("lorn: child model %q is not allowed", model)
	}
	childPolicy, err := resolveToolPolicy(req.ToolPolicy, spec.ToolPolicy, childMode.ToolPolicy)
	if err != nil {
		return err
	}
	childRank, err := policyRank(childPolicy)
	if err != nil {
		return err
	}
	parentRank, err := policyRank(parent.ToolPolicy)
	if err != nil {
		return err
	}
	if childRank > parentRank {
		return fmt.Errorf("lorn: child tool policy %q is above %q", childPolicy, parent.ToolPolicy)
	}
	if !toolsSubset(childMode.Tools, mode.Tools) {
		return fmt.Errorf("lorn: child tools are not a subset of the parent")
	}
	if req.InheritContext != nil && *req.InheritContext {
		if mode.Children.InheritContext == nil || !*mode.Children.InheritContext {
			return fmt.Errorf("lorn: child cannot inherit context")
		}
	}
	remaining := maxLoopsFor(rt.cfg, parent)
	if state, ok := ctx.Value(loopKey{}).(loopState); ok && state.remaining > 0 {
		remaining = state.remaining
	}
	childLoops := req.MaxLoops
	if childLoops == 0 {
		childLoops = spec.MaxLoops
	}
	if childLoops == 0 {
		childLoops = remaining
	}
	if childLoops > remaining {
		return fmt.Errorf("lorn: child maxLoops %d is above the remaining %d", childLoops, remaining)
	}
	parentUsage := parent.UsageDriver
	childUsage := resolveUsageDriver(rt.cfg, spec, *req)
	if strings.TrimSpace(req.Usage) != "" && parentUsage != "" && parentUsage != "none" && childUsage != parentUsage {
		return fmt.Errorf("lorn: child usage %q is above the parent", childUsage)
	}
	depth := parent.Depth + 1
	if parent.MaxChildDepth <= 0 || depth > parent.MaxChildDepth {
		return fmt.Errorf("lorn: child depth %d is above the limit %d", depth, parent.MaxChildDepth)
	}
	type counter interface {
		CountChildren(context.Context, string) (int, error)
	}
	if c, ok := rt.async.(counter); ok {
		n, err := c.CountChildren(ctx, parent.ID)
		if err != nil {
			return err
		}
		if parent.MaxChildren <= 0 || n >= parent.MaxChildren {
			return fmt.Errorf("lorn: child count %d is above the limit %d", n+1, parent.MaxChildren)
		}
	}
	if parent.TreeBudget > 0 && req.TreeBudget > parent.TreeBudget {
		return fmt.Errorf("lorn: limit %d is above the ceiling %d", req.TreeBudget, parent.TreeBudget)
	}
	return nil
}

func childFinalText(inv Invocation) string {
	text := ""
	for _, step := range inv.Steps {
		if step.Role == "assistant" {
			text = step.Content
		}
	}
	return text
}
