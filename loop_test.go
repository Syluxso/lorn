package lorn

import (
	"context"
	"strings"
	"sync"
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
	return CompletionResult{Text: text, Model: req.Model, ToolCalls: parseToolCalls(text)}, nil
}

type countTool struct {
	name string
	n    int
	mu   sync.Mutex
}

func (c *countTool) Name() string        { return c.name }
func (c *countTool) Description() string { return "counts calls" }
func (c *countTool) Call(context.Context, map[string]any) (string, error) {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return "2", nil
}

func (c *countTool) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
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
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "auto", MaxLoops: 2, ConversationID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 1 {
		t.Fatalf("calls = %d", tool.calls())
	}
	turn, err := rt.Get(ctx, Scope{}, id)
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
	if len(llm.calls[0].Tools) != 1 || llm.calls[0].Tools[0].Name != "add" || llm.calls[0].Tools[0].Parameters["type"] != "object" {
		t.Fatalf("tools = %+v", llm.calls[0].Tools)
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
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "again", ConversationID: "c"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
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
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", MaxLoops: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 {
		t.Fatalf("calls = %d", tool.calls())
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(turn.Steps) != 1 || len(llm.calls) != 1 || len(llm.calls[0].Tools) != 0 {
		t.Fatalf("steps %d calls %+v", len(turn.Steps), llm.calls)
	}
}

func TestEnvelopeToolAllowList(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-deny")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"nope","arguments":{}}]}`, "done"}}
	cfg := oneStepConfig(t)
	cfg.MaxLoops = 2
	cfg.Modes["chat"] = Mode{Context: boolPtr(false), Output: "text", Tools: []string{"add-deny"}, ToolPolicy: "auto"}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", Mode: "chat", MaxLoops: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 {
		t.Fatalf("calls = %d", tool.calls())
	}
	if len(llm.calls) < 1 || len(llm.calls[0].Tools) != 1 || llm.calls[0].Tools[0].Name != "add-deny" {
		t.Fatalf("offered %+v", llm.calls)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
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
	t.Cleanup(func() { _ = rt.Close() })
	rt.Loop = stopLoop{}
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "skip"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if len(llm.calls) != 0 {
		t.Fatalf("model calls = %d", len(llm.calls))
	}
	turn, err := rt.Get(ctx, Scope{}, id)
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

func TestEnqueueToolPolicyWins(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-mode")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add-mode","arguments":{}}]}`, "done"}}
	cfg := oneStepConfig(t)
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}, ToolPolicy: "none"}
	cfg.Modes["chat"] = Mode{Context: boolPtr(false), Output: "text", ToolPolicy: "auto"}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", Mode: "chat", ToolPolicy: "auto", MaxLoops: 2}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 1 {
		t.Fatalf("submit auto calls = %d", tool.calls())
	}
}

func TestTurnToolPolicyBeatsEnvelope(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-turn")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add-turn","arguments":{}}]}`}}
	cfg := oneStepConfig(t)
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}, ToolPolicy: "none"}
	cfg.Modes["chat"] = Mode{Context: boolPtr(false), Output: "text", ToolPolicy: "auto"}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", Mode: "chat"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 || len(llm.calls[0].Tools) != 0 {
		t.Fatalf("calls %d tools %+v", tool.calls(), llm.calls[0].Tools)
	}
}

func TestUnknownToolPolicy(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), &scriptLLM{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	_, err = rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "sideways"})
	if err == nil || !strings.Contains(err.Error(), `unknown tool policy "sideways"`) {
		t.Fatal(err)
	}
}

func TestRequiredToolPolicy(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-req")
	llm := &scriptLLM{texts: []string{"plain"}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "required"})
	if err != nil {
		t.Fatal(err)
	}
	err = rt.ExecuteUntilEmpty(ctx)
	if err == nil || !strings.Contains(err.Error(), "got no tool call") {
		t.Fatal(err)
	}
	if tool.calls() != 0 {
		t.Fatalf("calls = %d", tool.calls())
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "failed" || len(turn.Steps) != 1 {
		t.Fatalf("turn %+v", turn)
	}

	bare := &scriptLLM{texts: []string{"plain"}}
	rt.llm = bare
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "required"}); err != nil {
		t.Fatal(err)
	}
	UnregisterTool("add-req")
	err = rt.ExecuteUntilEmpty(ctx)
	if err == nil || !strings.Contains(err.Error(), "needs a tool") {
		t.Fatal(err)
	}
	if len(bare.calls) != 0 {
		t.Fatalf("model calls = %d", len(bare.calls))
	}
}

func TestSequentialAndParallelModes(t *testing.T) {
	ctx := context.Background()
	payload := `{"tool_calls":[{"name":"add-many","arguments":{"n":1}},{"name":"add-many","arguments":{"n":2}}]}`
	seqTool := registerCountTool(t, "add-many")
	seqLLM := &scriptLLM{texts: []string{payload, "done"}}
	rt, err := Open(ctx, oneStepConfig(t), seqLLM)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "sequential", MaxLoops: 2, Context: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if seqTool.calls() != 1 {
		t.Fatalf("sequential calls = %d", seqTool.calls())
	}
	toolMsgs := 0
	for _, msg := range seqLLM.calls[1].Messages {
		if msg.Role == "tool" {
			toolMsgs++
		}
	}
	if toolMsgs != 1 {
		t.Fatalf("sequential tool messages = %d", toolMsgs)
	}

	UnregisterTool("add-many")
	parTool := registerCountTool(t, "add-many")
	parLLM := &scriptLLM{texts: []string{payload, "done"}}
	rt.llm = parLLM
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "parallel", MaxLoops: 2, Context: boolPtr(false)}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if parTool.calls() != 2 {
		t.Fatalf("parallel calls = %d", parTool.calls())
	}
	toolMsgs = 0
	for _, msg := range parLLM.calls[1].Messages {
		if msg.Role == "tool" {
			toolMsgs++
		}
	}
	if toolMsgs != 2 {
		t.Fatalf("parallel tool messages = %d", toolMsgs)
	}
}

func TestMaxLoopsCapsToolFollowUp(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "add-cap")
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"add-cap","arguments":{}}]}`}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "sum", ToolPolicy: "auto", MaxLoops: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 || len(llm.calls) != 1 || len(llm.calls[0].Tools) != 1 {
		t.Fatalf("calls %d model %+v", tool.calls(), llm.calls)
	}
}
