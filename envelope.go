package lorn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	judgeSystem    = `Reply with JSON only: {"verdict":"pass|fail|hold","reason":"..."}.`
	servitorSystem = `Reply with JSON only. Use {"tool_calls":[{"name":"...","arguments":{}}]} or {"rejected":true,"reason":"..."}. No other text.`
)

// Mode is a named preset for one invocation. It fills defaults. It does not add a second loop.
type Mode struct {
	Context    *bool          `yaml:"context" json:"context,omitempty"`
	System     string         `yaml:"system" json:"system,omitempty"`
	Tools      []string       `yaml:"tools" json:"tools,omitempty"`
	Output     string         `yaml:"output" json:"output,omitempty"`
	Model      string         `yaml:"model" json:"model,omitempty"`
	ToolPolicy string         `yaml:"toolPolicy" json:"toolPolicy,omitempty"`
	Children   ChildrenConfig `yaml:"children" json:"children,omitempty"`
}

// ChildrenConfig is the mode gate for lorn.spawn.
// Enabled must be true. Empty mode or model lists refuse every child.
type ChildrenConfig struct {
	Enabled        bool     `yaml:"enabled" json:"enabled,omitempty"`
	Modes          []string `yaml:"modes" json:"modes,omitempty"`
	Models         []string `yaml:"models" json:"models,omitempty"`
	MaxDepth       int      `yaml:"maxDepth" json:"maxDepth,omitempty"`
	MaxChildren    int      `yaml:"maxChildren" json:"maxChildren,omitempty"`
	InheritContext *bool    `yaml:"inheritContext" json:"inheritContext,omitempty"`
}

// BuiltinModes returns Chat, Judge, Servitor, and Blind.
// Chat keeps context. Judge returns a verdict. Servitor is the double gate. Blind is one shot.
func BuiltinModes() map[string]Mode {
	return map[string]Mode{
		"chat":     {Context: boolPtr(true), Output: "text", Model: "echo"},
		"judge":    {Context: boolPtr(false), System: judgeSystem, Output: "verdict", Model: "echo"},
		"servitor": {Context: boolPtr(false), System: servitorSystem, Output: "tool_calls", Model: "echo"},
		"blind":    {Context: boolPtr(false), Output: "text", Model: "echo"},
	}
}

func boolPtr(v bool) *bool { return &v }

func mergeModes(base, over map[string]Mode) map[string]Mode {
	out := map[string]Mode{}
	for name, env := range base {
		out[name] = env
	}
	for name, env := range over {
		prev, ok := out[name]
		if !ok {
			if env.Context == nil {
				env.Context = boolPtr(true)
			}
			if env.Output == "" {
				env.Output = "text"
			}
			out[name] = env
			continue
		}
		out[name] = mergeMode(prev, env)
	}
	return out
}

func mergeMode(base, over Mode) Mode {
	if over.Context != nil {
		base.Context = over.Context
	}
	if over.System != "" {
		base.System = over.System
	}
	if over.Tools != nil {
		base.Tools = over.Tools
	}
	if over.ToolPolicy != "" {
		base.ToolPolicy = over.ToolPolicy
	}
	if over.Output != "" {
		base.Output = over.Output
	}
	if over.Model != "" {
		base.Model = over.Model
	}
	if over.Children.Enabled || over.Children.Modes != nil || over.Children.Models != nil || over.Children.InheritContext != nil || over.Children.MaxDepth != 0 || over.Children.MaxChildren != 0 {
		base.Children = over.Children
	}
	return base
}

// ContextStore keeps prior messages for turns with context enabled.
type ContextStore interface {
	Prior(ctx context.Context, scope Scope, conversationID, exceptInvocationID string) ([]Message, error)
	Remember(ctx context.Context, scope Scope, conversationID, turnID string, msgs []Message) error
}

func (rt *Runtime) modeAndContext(spec InvocationSpec, req EnqueueRequest) (string, bool, error) {
	name := req.Mode
	if req.ParentID == "" {
		name = firstNonEmpty(req.Mode, spec.Mode)
	} else if strings.TrimSpace(req.Mode) == "" {
		return "", false, fmt.Errorf("lorn: child invocation needs a mode")
	}
	var env Mode
	if name != "" {
		var ok bool
		env, ok = rt.cfg.Modes[name]
		if !ok {
			return "", false, fmt.Errorf("lorn: unknown mode %q", name)
		}
	}
	on := true
	if env.Context != nil {
		on = *env.Context
	}
	if spec.Context != nil {
		on = *spec.Context
	}
	if req.Context != nil {
		on = *req.Context
	}
	return name, on, nil
}

func (rt *Runtime) liveMode(name string) (Mode, error) {
	if name == "" {
		return Mode{}, nil
	}
	env, ok := rt.cfg.Modes[name]
	if !ok {
		return Mode{}, fmt.Errorf("lorn: unknown mode %q", name)
	}
	return env, nil
}

func shapeOutput(env Mode, text string) (string, error) {
	switch env.Output {
	case "", "text":
		return text, nil
	case "verdict":
		return shapeVerdict(text), nil
	case "tool_calls":
		return shapeToolCalls(text, env.Tools), nil
	default:
		return "", fmt.Errorf("lorn: unknown mode output %q", env.Output)
	}
}

func shapeVerdict(text string) string {
	var v struct {
		Verdict string `json:"verdict"`
		Reason  string `json:"reason"`
	}
	if !decodeExact(text, &v) || (v.Verdict != "pass" && v.Verdict != "fail" && v.Verdict != "hold") || v.Reason == "" {
		raw, _ := json.Marshal(struct {
			Verdict string `json:"verdict"`
			Reason  string `json:"reason"`
		}{Verdict: "hold", Reason: "model output is not a verdict"})
		return string(raw)
	}
	raw, _ := json.Marshal(v)
	return string(raw)
}

func shapeToolCalls(text string, allow []string) string {
	if err := validateServitorResult(text, allow); err != nil {
		return rejectJSON(err.Error())
	}
	return strings.TrimSpace(text)
}

func validateServitorEnvelope(text string) error {
	var env struct {
		Envelope    string         `json:"envelope"`
		Intent      string         `json:"intent"`
		Payload     map[string]any `json:"payload"`
		Context     map[string]any `json:"context"`
		Constraints map[string]any `json:"constraints"`
	}
	if !decodeExact(text, &env) {
		return fmt.Errorf("envelope is not servitor.v1")
	}
	if env.Envelope != "servitor.v1" || strings.TrimSpace(env.Intent) == "" || env.Payload == nil {
		return fmt.Errorf("envelope is not servitor.v1")
	}
	return nil
}

func validateServitorResult(text string, allow []string) error {
	var probe struct {
		ToolCalls []struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		} `json:"tool_calls"`
		Rejected bool           `json:"rejected"`
		Reason   string         `json:"reason"`
		Details  map[string]any `json:"details"`
	}
	if !decodeExact(text, &probe) {
		return fmt.Errorf("model output is not tool calls")
	}
	hasCalls := len(probe.ToolCalls) > 0
	if probe.Rejected == hasCalls {
		return fmt.Errorf("model output is not tool calls")
	}
	if probe.Rejected {
		if probe.Reason == "" {
			return fmt.Errorf("model output is not tool calls")
		}
		return nil
	}
	for _, call := range probe.ToolCalls {
		if strings.TrimSpace(call.Name) == "" || call.Arguments == nil {
			return fmt.Errorf("model output is not tool calls")
		}
		if len(allow) > 0 && !contains(allow, call.Name) {
			return fmt.Errorf("tool %s is not allowed", call.Name)
		}
	}
	return nil
}

func decodeExact(text string, dest any) bool {
	dec := json.NewDecoder(strings.NewReader(strings.TrimSpace(text)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dest); err != nil {
		return false
	}
	var extra any
	if err := dec.Decode(&extra); err != nil {
		return true
	}
	return false
}

func rejectJSON(reason string) string {
	raw, _ := json.Marshal(struct {
		Rejected bool   `json:"rejected"`
		Reason   string `json:"reason"`
	}{Rejected: true, Reason: reason})
	return string(raw)
}

func contains(list []string, name string) bool {
	for _, item := range list {
		if item == name {
			return true
		}
	}
	return false
}

func contextString(v *bool) string {
	if v == nil {
		return ""
	}
	if *v {
		return "true"
	}
	return "false"
}

func parseContext(raw string) *bool {
	switch strings.TrimSpace(raw) {
	case "true":
		return boolPtr(true)
	case "false":
		return boolPtr(false)
	default:
		return nil
	}
}

// ParseContextFlag reads the CLI context value. Empty keeps the envelope default.
func ParseContextFlag(raw string) (*bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	switch raw {
	case "true", "false":
		return parseContext(raw), nil
	default:
		return nil, fmt.Errorf("lorn: context must be true or false")
	}
}

// compact is used by tests that compare JSON text.
