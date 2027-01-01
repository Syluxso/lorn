package lorn

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
)

// ToolDef is one tool description sent to a model.
// The shape is name, description, and a JSON Schema parameters object.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// Tool is one callable the model may request.
// Implementations are registered by name. The loop looks them up; it does not hard-code them.
type Tool interface {
	Name() string
	Description() string
	Call(ctx context.Context, args map[string]any) (string, error)
}

var (
	toolMu sync.Mutex
	tools  = map[string]Tool{}
)

// RegisterTool adds a tool the loop can call by name.
// Call before Open. A later registration replaces an earlier one with the same name.
func RegisterTool(t Tool) {
	if t == nil || strings.TrimSpace(t.Name()) == "" {
		return
	}
	toolMu.Lock()
	defer toolMu.Unlock()
	tools[t.Name()] = t
}

// UnregisterTool removes a tool. Useful in tests or to ignore built-ins.
func UnregisterTool(name string) {
	toolMu.Lock()
	defer toolMu.Unlock()
	delete(tools, name)
}

func lookupTool(name string) (Tool, bool) {
	toolMu.Lock()
	defer toolMu.Unlock()
	t, ok := tools[name]
	return t, ok
}

// visibleTools lists registered tools the envelope allows.
// An empty allow list means every registered tool. Names are sorted.
func visibleTools(allow []string, childrenOn bool, id Identity, levels bool) []ToolDef {
	toolMu.Lock()
	defer toolMu.Unlock()
	names := make([]string, 0, len(tools))
	for name, tool := range tools {
		if name == "lorn.spawn" && !childrenOn {
			continue
		}
		if len(allow) > 0 && !contains(allow, name) {
			continue
		}
		if levels && !reaches(id, toolLevel(tool)) {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]ToolDef, 0, len(names))
	for _, name := range names {
		t := tools[name]
		params := toolParameters(t)
		out = append(out, ToolDef{Name: t.Name(), Description: t.Description(), Parameters: params})
	}
	return out
}

func toolParameters(t Tool) map[string]any {
	type hasParams interface {
		Parameters() map[string]any
	}
	if p, ok := t.(hasParams); ok {
		if params := p.Parameters(); params != nil {
			return params
		}
	}
	return map[string]any{"type": "object", "properties": map[string]any{}}
}

// EchoTool is a minimal built-in. It returns its arguments as JSON.
// Register it only if you want a starter tool; zero tools still works.
type EchoTool struct{}

func (EchoTool) Name() string        { return "echo_args" }
func (EchoTool) Description() string { return "Returns the arguments as JSON." }
func (EchoTool) Parameters() map[string]any {
	return map[string]any{"type": "object", "additionalProperties": true}
}

func (EchoTool) Call(_ context.Context, args map[string]any) (string, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	return string(raw), err
}

// RegisterBasicTools registers the optional starter set.
// Callers who want none simply do not call this.
func RegisterBasicTools() {
	RegisterTool(EchoTool{})
}
