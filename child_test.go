package lorn

import (
	"context"
	"github.com/Syluxso/lorn/internal/modes"
	"strings"
	"testing"
)

func spawnConfig(t *testing.T) Config {
	t.Helper()
	cfg := oneStepConfig(t)
	cfg.MaxChildDepth = 3
	cfg.MaxChildren = 4
	cfg.Modes["lead"] = Mode{
		Context:    boolPtr(false),
		Output:     "text",
		ToolPolicy: "auto",
		Children: ChildrenConfig{
			Enabled:        true,
			Modes:          []string{"blind", "chat"},
			Models:         []string{"echo"},
			InheritContext: boolPtr(true),
			MaxDepth:       3,
			MaxChildren:    4,
		},
	}
	return cfg
}

func TestChildNeedsMode(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	_, err = rt.Enqueue(ctx, EnqueueRequest{Input: "hi", ParentID: "parent"})
	if err == nil || !strings.Contains(err.Error(), "child invocation needs a mode") {
		t.Fatalf("got %v", err)
	}
}

func TestChildrenTextStartsNothing(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, spawnConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: `{"children":[{"input":"x","mode":"blind"}]}`, Mode: "lead", ToolPolicy: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "completed" {
		t.Fatalf("status %s", got.Status)
	}
	for _, step := range got.Steps {
		if step.Role == "tool" || step.Role == "invocation" {
			t.Fatalf("step %+v", step)
		}
	}
	listed, err := rt.Find(ctx, Scope{}, OwnerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 {
		t.Fatalf("found %d", len(listed))
	}
}

func TestSpawnWaitAndInherit(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"lorn.spawn","arguments":{"invocation":"agent","input":"child-text","mode":"blind","toolPolicy":"none","inheritContext":true,"wait":true,"usage":"estimate","compression":"window","compressionLimit":1}}]}`,
		"child-text",
	}}
	rt, err := Open(ctx, spawnConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{
		Input:      "parent-text",
		Mode:       "lead",
		ToolPolicy: "auto",
		EntityID:   "ent-1",
		Owner:      map[string]string{"team": "core"},
		Usage:      "estimate",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	parent, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if parent.Status != "completed" || parent.ParentID != "" {
		t.Fatalf("parent %+v", parent)
	}
	var saw bool
	for _, step := range parent.Steps {
		if step.Role == "tool" && step.Name == "lorn.spawn" && step.Content == `{"result":"child-text"}` {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("steps %+v", parent.Steps)
	}
	if len(llm.calls) < 2 {
		t.Fatalf("calls %d", len(llm.calls))
	}
	childCall := llm.calls[1]
	seenParent := false
	for _, msg := range childCall.Messages {
		if strings.Contains(msg.Content, "parent-text") || strings.Contains(msg.Content, "inheritContext") {
			seenParent = true
		}
	}
	if !seenParent || childCall.Messages[len(childCall.Messages)-1].Content != "child-text" {
		t.Fatalf("child messages %+v", childCall.Messages)
	}
	listed, err := rt.Find(ctx, Scope{}, OwnerQuery{EntityID: "ent-1", Owner: map[string]string{"team": "core"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 {
		t.Fatalf("found %d", len(listed))
	}
	var childID string
	for _, inv := range listed {
		if inv.ID == id {
			continue
		}
		childID = inv.ID
		if inv.ParentID != id || inv.ParentType != "invocation" || inv.Mode != "blind" || inv.Status != "completed" {
			t.Fatalf("child %+v", inv)
		}
		if inv.EntityID != "ent-1" || inv.Owner["team"] != "core" || inv.Usage.Total == 0 {
			t.Fatalf("owner usage %+v", inv)
		}
		if inv.UserID != parent.UserID || inv.TenantID != parent.TenantID {
			t.Fatalf("identity %+v", inv)
		}
	}
	if childID == "" {
		t.Fatal("missing child")
	}
}

func TestSpawnInheritOffStartsClean(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"lorn.spawn","arguments":{"input":"only-child","mode":"blind","inheritContext":false,"wait":true}}]}`,
		"only-child",
	}}
	rt, err := Open(ctx, spawnConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "parent", Mode: "lead", ToolPolicy: "auto"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	childCall := llm.calls[1]
	if len(childCall.Messages) != 1 || childCall.Messages[0].Content != "only-child" {
		t.Fatalf("messages %+v", childCall.Messages)
	}
}

func TestSpawnWaitFalseStaysQueued(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"lorn.spawn","arguments":{"input":"later","mode":"blind","wait":false}}]}`,
	}}
	rt, err := Open(ctx, spawnConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "parent", Mode: "lead", ToolPolicy: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	parent, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	var childID string
	for _, step := range parent.Steps {
		if step.Role == "tool" && step.Name == "lorn.spawn" {
			var body struct {
				Result string `json:"result"`
			}
			if !modes.DecodeExact(step.Content, &body) || body.Result == "" {
				t.Fatalf("tool step %+v", step)
			}
			childID = body.Result
		}
	}
	if childID == "" {
		t.Fatalf("steps %+v", parent.Steps)
	}
	child, err := rt.Get(ctx, Scope{}, childID)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != "queued" || child.ParentID != id {
		t.Fatalf("child %+v", child)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	child, err = rt.Get(ctx, Scope{}, childID)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != "completed" {
		t.Fatalf("after next %+v", child)
	}
}

func TestSpawnUnknownCompressionIsErrorStep(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"lorn.spawn","arguments":{"input":"x","mode":"chat","wait":true,"compression":"nope","compressionLimit":1,"conversation":"c"}}]}`,
	}}
	rt, err := Open(ctx, spawnConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "seed history", Mode: "chat", ConversationID: "c"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	rt.llm = llm
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "go", Mode: "lead", ToolPolicy: "auto", ConversationID: "parent"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	listed, err := rt.Find(ctx, Scope{}, OwnerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	var parent Invocation
	for _, inv := range listed {
		if inv.Mode == "lead" {
			parent = inv
		}
	}
	var saw bool
	for _, step := range parent.Steps {
		if step.Role == "tool" && strings.Contains(step.Content, "unknown compression") {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("steps %+v", parent.Steps)
	}
}
