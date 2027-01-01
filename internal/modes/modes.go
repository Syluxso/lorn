// Package modes holds the built-in modes and the output shapes they enforce.
package modes

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/Syluxso/lorn/core"
)

const (
	judgeSystem    = `Reply with JSON only: {"verdict":"pass|fail|hold","reason":"..."}.`
	servitorSystem = `Reply with JSON only. Use {"tool_calls":[{"name":"...","arguments":{}}]} or {"rejected":true,"reason":"..."}. No other text.`
)

// Builtin returns Chat, Judge, Servitor, and Blind.
// Chat keeps context. Judge returns a verdict. Servitor is the double gate. Blind is one shot.
func Builtin() map[string]core.Mode {
	return map[string]core.Mode{
		"chat":     {Context: core.BoolPtr(true), Output: "text", Model: "echo"},
		"judge":    {Context: core.BoolPtr(false), System: judgeSystem, Output: "verdict", Model: "echo"},
		"servitor": {Context: core.BoolPtr(false), System: servitorSystem, Output: "tool_calls", Model: "echo"},
		"blind":    {Context: core.BoolPtr(false), Output: "text", Model: "echo"},
	}
}

// Merge overlays config modes on base. A new mode defaults to context on and text output.
func Merge(base, over map[string]core.Mode) map[string]core.Mode {
	out := map[string]core.Mode{}
	for name, env := range base {
		out[name] = env
	}
	for name, env := range over {
		prev, ok := out[name]
		if !ok {
			if env.Context == nil {
				env.Context = core.BoolPtr(true)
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

func mergeMode(base, over core.Mode) core.Mode {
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

// Shape enforces the mode's output: text, a verdict, or servitor tool calls.
func Shape(env core.Mode, text string) (string, error) {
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
	if !DecodeExact(text, &v) || (v.Verdict != "pass" && v.Verdict != "fail" && v.Verdict != "hold") || v.Reason == "" {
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
		return Reject(err.Error())
	}
	return strings.TrimSpace(text)
}

// ValidateServitorEnvelope checks that a servitor input is a servitor.v1 envelope.
func ValidateServitorEnvelope(text string) error {
	var env struct {
		Envelope    string         `json:"envelope"`
		Intent      string         `json:"intent"`
		Payload     map[string]any `json:"payload"`
		Context     map[string]any `json:"context"`
		Constraints map[string]any `json:"constraints"`
	}
	if !DecodeExact(text, &env) {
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
	if !DecodeExact(text, &probe) {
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
		if len(allow) > 0 && !slices.Contains(allow, call.Name) {
			return fmt.Errorf("tool %s is not allowed", call.Name)
		}
	}
	return nil
}

// DecodeExact decodes one JSON value with no unknown fields and nothing after it.
func DecodeExact(text string, dest any) bool {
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

// Reject is the servitor rejection payload.
func Reject(reason string) string {
	raw, _ := json.Marshal(struct {
		Rejected bool   `json:"rejected"`
		Reason   string `json:"reason"`
	}{Rejected: true, Reason: reason})
	return string(raw)
}
