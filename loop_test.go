package lorn

import (
	"context"
	"strings"
	"testing"
)

type scriptLLM struct {
	texts []string
	i     int
	calls []Completion
}

func (s *scriptLLM) Complete(_ context.Context, req Completion) (CompletionResult, error) {
	s.calls = append(s.calls, req)
	text := "done"
	if s.i < len(s.texts) {
		text = s.texts[s.i]
		s.i++
	}
	return CompletionResult{Text: text, Model: req.Model}, nil
}

type countTool struct {
	name string
	n    int
}

func (c *countTool) Name() string        { return c.name }
func (c *countTool) Description() string { return "counts calls" }
func (c *countTool) Call(context.Context, map[string]any) (string, error) {
	c.n++
	return "2", nil
}

func registerCountTool(t *testing.T, name string) *countTool {
	t.Helper()
	tool := &countTool{name: name}
	RegisterTool(tool)
	t.Cleanup(func() { UnregisterTool(name) })
	return tool
}

func TestToolLoopCallsRegisteredTool(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add","arguments":{"a":1}}]}`, "done"}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "sum", MaxLoops: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.n != 1 {
		t.Fatalf("calls = %d", tool.n)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(turn.Steps) != 3 {
		t.Fatalf("steps = %d", len(turn.Steps))
	}
	if turn.Steps[1].Role != "tool" || turn.Steps[1].Name != "add" || !strings.Contains(turn.Steps[1].Content, `"result":"2"`) {
		t.Fatalf("tool step = %+v", turn.Steps[1])
	}
	if turn.Steps[2].Content != "done" {
		t.Fatalf("final = %q", turn.Steps[2].Content)
	}
	if len(llm.calls) != 2 {
		t.Fatalf("model calls = %d", len(llm.calls))
	}
	sawTool := false
	for _, msg := range llm.calls[1].Messages {
		if msg.Role == "tool" {
			sawTool = true
		}
	}
	if !sawTool {
		t.Fatal("second model call had no tool message")
	}

	next := &captureLLM{text: "later"}
	rt.llm = next
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "again"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	sawTool = false
	for _, msg := range next.calls[0].Messages {
		if msg.Role == "tool" {
			sawTool = true
		}
	}
	if !sawTool {
		t.Fatal("context did not keep the tool message")
	}
}

func TestMaxLoopsOneSkipsTools(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-once")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add-once","arguments":{}}]}`}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "sum", MaxLoops: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.n != 0 {
		t.Fatalf("calls = %d", tool.n)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(turn.Steps) != 1 || len(llm.calls) != 1 {
		t.Fatalf("steps %d calls %d", len(turn.Steps), len(llm.calls))
	}
}

func TestEnvelopeToolAllowList(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-deny")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add-deny","arguments":{}}]}`, "done"}}
	cfg := oneStepConfig(t)
	cfg.MaxLoops = 2
	cfg.Envelopes["chat"] = Envelope{Context: boolPtr(false), Output: "text", Tools: []string{"other"}}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "sum", Envelope: "chat", MaxLoops: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.n != 0 {
		t.Fatalf("calls = %d", tool.n)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(turn.Steps) != 3 || !strings.Contains(turn.Steps[1].Content, "is not allowed") {
		t.Fatalf("steps = %+v", turn.Steps)
	}
}

func TestCustomLoopReplacesDefault(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{"should-not-run"}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	rt.Loop = stopLoop{}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "skip"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if len(llm.calls) != 0 {
		t.Fatalf("model calls = %d", len(llm.calls))
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" || len(turn.Steps) != 0 {
		t.Fatalf("turn = %+v", turn)
	}
}

type stopLoop struct{}

func (stopLoop) Run(ctx context.Context, rt *Runtime, rec RunRecord) error {
	return rt.Finish(ctx, rec.ID, "completed", "")
}
