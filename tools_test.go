package lorn

import (
	"context"
	"github.com/Syluxso/lorn/core"
	"testing"
)

func TestToolRegistry(t *testing.T) {
	UnregisterTool("echo_args")
	RegisterBasicTools()
	defer UnregisterTool("echo_args")

	tool, ok := core.LookupTool("echo_args")
	if !ok {
		t.Fatal("expected echo tool")
	}
	out, err := tool.Call(context.Background(), map[string]any{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if out == "" {
		t.Fatal("expected non-empty result")
	}
}
