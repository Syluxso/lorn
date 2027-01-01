package lorn

import (
	"context"
	"strings"
	"testing"
)

func TestWindowCompressionKeepsTail(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	cfg := oneStepConfig(t)
	cfg.Compression = CompressionConfig{Driver: "window", Limit: 2}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"one", "two", "three", "four"} {
		if _, err := rt.Submit(ctx, SubmitRequest{Input: input}); err != nil {
			t.Fatal(err)
		}
		if err := rt.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	last := llm.calls[len(llm.calls)-1].Messages
	if len(last) != 3 || last[0].Content != "three" || last[2].Content != "four" {
		t.Fatalf("messages %+v", last)
	}
}

func TestCompressionSkipsContextOff(t *testing.T) {
	ctx := context.Background()
	RegisterCompression("fail-if-called", func(int) Compactor { return failCompression{t: t} })
	t.Cleanup(func() { RegisterCompression("fail-if-called", func(int) Compactor { return WindowCompression{} }) })
	cfg := oneStepConfig(t)
	rt, err := Open(ctx, cfg, &captureLLM{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "solo", Context: boolPtr(false), Compression: "fail-if-called", CompressionLimit: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

type failCompression struct{ t *testing.T }

func (f failCompression) Compact(context.Context, []Message) ([]Message, error) {
	f.t.Fatal("compression ran with context off")
	return nil, nil
}

func TestUnknownCompactor(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	rt, err := Open(ctx, cfg, &captureLLM{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "one"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "two", Compression: "nope", CompressionLimit: 1}); err != nil {
		t.Fatal(err)
	}
	err = rt.Drain(ctx)
	if err == nil || !strings.Contains(err.Error(), `unknown compression "nope"`) {
		t.Fatal(err)
	}
}

func TestTenantScopesContext(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "secret", Identity: Identity{TenantID: "t1"}}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	next := &captureLLM{}
	rt.llm = next
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "other", Identity: Identity{TenantID: "t2"}}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	for _, msg := range next.calls[0].Messages {
		if strings.Contains(msg.Content, "secret") {
			t.Fatalf("tenant leak %+v", next.calls[0].Messages)
		}
	}
	back := &captureLLM{}
	rt.llm = back
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "again", Identity: Identity{TenantID: "t1"}}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	saw := false
	for _, msg := range back.calls[0].Messages {
		if msg.Content == "secret" {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("same tenant lost history %+v", back.calls[0].Messages)
	}
}

type usageLLM struct {
	usage Usage
}

func (u usageLLM) Complete(_ context.Context, req Completion) (CompletionResult, error) {
	text := req.Messages[len(req.Messages)-1].Content
	return CompletionResult{Text: text, Model: req.Model, Usage: u.usage}, nil
}

func TestProviderUsageRollsUp(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Usage.Driver = "provider"
	rt, err := Open(ctx, cfg, usageLLM{usage: Usage{Input: 3, Output: 4, Total: 7}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Usage != (Usage{Input: 3, Output: 4, Total: 7}) || turn.Steps[0].Usage != turn.Usage {
		t.Fatalf("usage %+v step %+v", turn.Usage, turn.Steps[0].Usage)
	}
	tr, err := rt.Trace(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if tr.Usage != turn.Usage {
		t.Fatalf("trace %+v", tr.Usage)
	}
}

func TestUsageNoneIgnoresProviderNumbers(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), usageLLM{usage: Usage{Input: 3, Output: 4, Total: 7}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !turn.Usage.empty() || !turn.Steps[0].Usage.empty() {
		t.Fatalf("usage %+v", turn.Usage)
	}
}

func TestUsageEstimateAndCustomCounter(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Usage.Driver = "estimate"
	rt, err := Open(ctx, cfg, usageLLM{})
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Usage.Input != 1 || turn.Usage.Output != 1 || turn.Usage.Total != 2 {
		t.Fatalf("estimate %+v", turn.Usage)
	}

	RegisterUsage("fixed", fixedCounter{})
	t.Cleanup(func() { RegisterUsage("fixed", providerCounter{}) })
	id, err = rt.Submit(ctx, SubmitRequest{Input: "hello", Usage: "fixed"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err = rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Usage != (Usage{Input: 9, Output: 1, Total: 10}) {
		t.Fatalf("custom %+v", turn.Usage)
	}
}

type fixedCounter struct{}

func (fixedCounter) Count(context.Context, Completion, CompletionResult) (Usage, error) {
	return Usage{Input: 9, Output: 1, Total: 10}, nil
}

func TestMissingUsageCanBeEstimated(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Usage.Driver = "provider"
	cfg.Usage.Missing = "estimate"
	rt, err := Open(ctx, cfg, usageLLM{})
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Usage.Total != 2 {
		t.Fatalf("missing estimate %+v", turn.Usage)
	}
}

func TestOwnerRoundTripAndFind(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{
		Input:    "own",
		EntityID: "card-1",
		Owner:    map[string]string{"agent": "a1"},
		Identity: Identity{UserID: "u1", TenantID: "t1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "other", EntityID: "card-2"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.EntityID != "card-1" || turn.UserID != "u1" || turn.Owner["agent"] != "a1" {
		t.Fatalf("turn %+v", turn)
	}
	if turn.Steps[0].EntityID != "card-1" || turn.Steps[0].UserID != "u1" || turn.Steps[0].Owner["agent"] != "a1" {
		t.Fatalf("step %+v", turn.Steps[0])
	}
	found, err := rt.Find(ctx, OwnerQuery{EntityID: "card-1"})
	if err != nil || len(found) != 1 || found[0].ID != id {
		t.Fatalf("find %+v err %v", found, err)
	}
	found, err = rt.Find(ctx, OwnerQuery{Owner: map[string]string{"agent": "a1"}})
	if err != nil || len(found) != 1 {
		t.Fatalf("owner find %+v err %v", found, err)
	}
	found, err = rt.Find(ctx, OwnerQuery{EntityID: "missing"})
	if err != nil || len(found) != 0 {
		t.Fatalf("empty find %+v err %v", found, err)
	}
}
