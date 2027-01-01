package lorn

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
)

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

// EchoTool is a minimal built-in. It returns its arguments as JSON.
// Register it only if you want a starter tool; zero tools still works.
type EchoTool struct{}

func (EchoTool) Name() string        { return "echo_args" }
func (EchoTool) Description() string { return "Returns the arguments as JSON." }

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
