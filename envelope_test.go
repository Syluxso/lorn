package lorn

import (
	"context"
	"strings"
	"testing"
)

type captureLLM struct {
	calls []Completion
	text  string
}

func (c *captureLLM) Complete(_ context.Context, req Completion) (CompletionResult, error) {
	c.calls = append(c.calls, req)
	text := c.text
	if text == "" {
		text = req.Messages[len(req.Messages)-1].Content
	}
	return CompletionResult{Text: text, Model: req.Model}, nil
}

func oneStepConfig(t *testing.T) Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	cfg.Steps["reply"] = StepSpec{}
	return cfg
}

func TestContextLoadsPriorTurns(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "one", ConversationID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "two", ConversationID: "local"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got := llm.calls[len(llm.calls)-1].Messages
	if len(got) != 3 || got[0].Content != "one" || got[1].Role != "assistant" || got[2].Content != "two" {
		t.Fatalf("messages %+v", got)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Context != nil {
		t.Fatalf("default context should stay omitted: %+v", turn.Context)
	}
}

func TestBlindAndContextFalseAreOneShot(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "one", Mode: "chat"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "two", Mode: "blind"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got := llm.calls[len(llm.calls)-1].Messages
	if len(got) != 1 || got[0].Content != "two" {
		t.Fatalf("blind messages %+v", got)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Mode != "blind" || turn.Context == nil || *turn.Context {
		t.Fatalf("turn %+v", turn)
	}

	id, err = rt.Enqueue(ctx, EnqueueRequest{Input: "three", Context: boolPtr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got = llm.calls[len(llm.calls)-1].Messages
	if len(got) != 1 || got[0].Content != "three" {
		t.Fatalf("flag messages %+v", got)
	}
}

func TestEnvelopePresetsAndModelOverride(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"chat", "judge", "servitor", "blind"} {
		if _, ok := BuiltinModes()[name]; !ok {
			t.Fatalf("missing %s", name)
		}
	}
	llm := &captureLLM{text: `{"verdict":"pass","reason":"ok"}`}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "ship it", Mode: "judge", Model: "echo-override"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if llm.calls[0].Model != "echo-override" || llm.calls[0].Messages[0].Role != "system" {
		t.Fatalf("call %+v", llm.calls[0])
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Steps[0].Model != "echo-override" || turn.Steps[0].Content != `{"verdict":"pass","reason":"ok"}` {
		t.Fatalf("judge %+v", turn.Steps[0])
	}

	llm.calls = nil
	llm.text = "not json"
	id, err = rt.Enqueue(ctx, EnqueueRequest{Input: "ship it", Mode: "judge"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err = rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Steps[0].Content != `{"verdict":"hold","reason":"model output is not a verdict"}` {
		t.Fatalf("hold %s", turn.Steps[0].Content)
	}
}

func TestServitorDoubleGate(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{text: `{"tool_calls":[{"name":"card.claim","arguments":{"id":"1"}}]}`}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hello", Mode: "servitor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if len(llm.calls) != 0 {
		t.Fatalf("front gate called the model: %+v", llm.calls)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(turn.Steps[0].Content, `"rejected":true`) {
		t.Fatalf("reject %s", turn.Steps[0].Content)
	}

	raw := `{"envelope":"servitor.v1","intent":"card.claim.v1","payload":{"id":"1"}}`
	id, err = rt.Enqueue(ctx, EnqueueRequest{Input: raw, Mode: "servitor", Model: "echo-live"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err = rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Steps[0].Model != "echo-live" || !strings.Contains(turn.Steps[0].Content, `"tool_calls"`) {
		t.Fatalf("pass %+v", turn.Steps[0])
	}

	llm.text = "free text"
	id, err = rt.Enqueue(ctx, EnqueueRequest{Input: raw, Mode: "servitor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err = rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(turn.Steps[0].Content, "model output is not tool calls") {
		t.Fatalf("back gate %s", turn.Steps[0].Content)
	}
}

func TestUnknownEnvelope(t *testing.T) {
	rt, err := Open(context.Background(), testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	_, err = rt.Enqueue(context.Background(), EnqueueRequest{Input: "x", Mode: "nope"})
	if err == nil || !strings.Contains(err.Error(), `unknown mode "nope"`) {
		t.Fatalf("got %v", err)
	}
}
