// Package tools holds Lorn's optional starter tools.
//
// Lorn works with zero tools. Register your own with lorn.RegisterTool.
package tools

import (
	"context"
	"encoding/json"

	"github.com/Syluxso/lorn/core"
)

// Echo is a minimal tool. It returns its arguments as JSON.
type Echo struct{}

// Name is echo_args.
func (Echo) Name() string { return "echo_args" }

// Description says what the tool does.
func (Echo) Description() string { return "Returns the arguments as JSON." }

// Parameters accepts any object.
func (Echo) Parameters() map[string]any {
	return map[string]any{"type": "object", "additionalProperties": true}
}

// RetrySafe is true: echoing twice has no side effect.
func (Echo) RetrySafe() bool { return true }

// Call returns args as JSON.
func (Echo) Call(_ context.Context, args map[string]any) (string, error) {
	if args == nil {
		args = map[string]any{}
	}
	raw, err := json.Marshal(args)
	return string(raw), err
}

// RegisterBasic registers the starter set. Callers who want none simply do not call it.
func RegisterBasic() {
	core.RegisterTool(Echo{})
}
