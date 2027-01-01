package lorn

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func mcpCall(t *testing.T, rt *Runtime, body string) map[string]any {
	t.Helper()
	var out bytes.Buffer
	if err := rt.ServeMCP(context.Background(), strings.NewReader(body), &out); err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	return got
}

// LORN-65 and LORN-66: MCP lists and runs cancel and the conversation tools.
func TestMCPCancelAndConversationTools(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStep(t), &cpLLM{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })

	list := mcpCall(t, rt, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	raw, _ := json.Marshal(list)
	for _, name := range []string{"lorn_invocation", "lorn_cancel", "lorn_conversations", "lorn_conversation_rename", "lorn_conversation_delete"} {
		if !strings.Contains(string(raw), `"`+name+`"`) {
			t.Fatalf("tools/list has no %s: %s", name, raw)
		}
	}

	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	got := mcpCall(t, rt, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"lorn_cancel","arguments":{"id":"`+id+`"}}}`)
	if _, ok := got["result"]; !ok {
		t.Fatalf("cancel %v", got)
	}
	if inv, _ := rt.Get(ctx, Scope{}, id); inv.Status != "cancelled" {
		t.Fatalf("status %s", inv.Status)
	}

	done, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hello", ConversationID: "m1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Await(ctx, Scope{}, done); err != nil {
		t.Fatal(err)
	}
	mcpCall(t, rt, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_conversation_rename","arguments":{"id":"m1","title":"Greeting"}}}`)
	got = mcpCall(t, rt, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"lorn_conversations","arguments":{}}}`)
	raw, _ = json.Marshal(got)
	if !strings.Contains(string(raw), `Greeting`) {
		t.Fatalf("conversations %s", raw)
	}
	mcpCall(t, rt, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"lorn_conversation_delete","arguments":{"id":"m1"}}}`)
	if list, _ := rt.Conversations(ctx, Scope{}); len(list) != 0 {
		t.Fatalf("after delete %+v", list)
	}
	got = mcpCall(t, rt, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"lorn_nope","arguments":{}}}`)
	if _, ok := got["error"]; !ok {
		t.Fatalf("unknown tool %v", got)
	}
}
