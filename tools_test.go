package lorn

import (
	"context"
	"testing"
)

func TestToolRegistry(t *testing.T) {
	UnregisterTool("echo")
	RegisterBasicTools()
	defer UnregisterTool("echo")

	t, ok := lookupTool("echo")
	if !ok {
		t.Fatal("expected echo tool")
	}
	out, err := t.Call(context.Background(), map[string]any{"x": 1})
	if err != nil {
		t.Fatal(err)
	}
	if out == "" {
		t.Fatal("expected non-empty result")
	}
}
