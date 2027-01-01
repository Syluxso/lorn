package lorn

import (
	"context"
	"strings"
	"testing"
)

func TestChildNeedsMode(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.Submit(ctx, SubmitRequest{Input: "hi", ParentID: "parent"})
	if err == nil || !strings.Contains(err.Error(), "child invocation needs a mode") {
		t.Fatalf("got %v", err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Input: `{"children":[{"input":"x"}]}`})
	if err != nil {
		t.Fatal(err)
	}
	err = rt.ExecuteOne(ctx)
	if err == nil || !strings.Contains(err.Error(), "child invocation needs a mode") {
		t.Fatalf("got %v", err)
	}
	got, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "failed" || got.ParentID != "" {
		t.Fatalf("root %+v", got)
	}
}

func TestChildWaitAndInherit(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	parentInput := `{"children":[{"invocation":"agent","input":"child-text","mode":"blind","toolPolicy":"none","inheritContext":true,"wait":true,"usage":"estimate","compression":"window","compressionLimit":1}]}`
	id, err := rt.Submit(ctx, SubmitRequest{
		Input:    parentInput,
		EntityID: "ent-1",
		Owner:    map[string]string{"team": "core"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteOne(ctx); err != nil {
		t.Fatal(err)
	}
	parent, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if parent.Status != "completed" || parent.ParentID != "" {
		t.Fatalf("parent %+v", parent)
	}
	var childID string
	var wrote bool
	for _, step := range parent.Steps {
		if step.Role == "invocation" {
			wrote = true
			if step.Content != "child-text" || step.Name != "agent" || step.ParentID != "" {
				t.Fatalf("child step %+v", step)
			}
		}
	}
	if !wrote {
		t.Fatalf("steps %+v", parent.Steps)
	}
	if len(llm.calls) < 2 {
		t.Fatalf("calls %d", len(llm.calls))
	}
	childCall := llm.calls[len(llm.calls)-1]
	seenParent := false
	for _, msg := range childCall.Messages {
		if strings.Contains(msg.Content, "child-text") && strings.Contains(msg.Content, "inheritContext") {
			seenParent = true
		}
	}
	if !seenParent || childCall.Messages[len(childCall.Messages)-1].Content != "child-text" {
		t.Fatalf("child messages %+v", childCall.Messages)
	}
	listed, err := rt.Find(ctx, OwnerQuery{EntityID: "ent-1", Owner: map[string]string{"team": "core"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 {
		t.Fatalf("found %d", len(listed))
	}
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
	}
	if childID == "" {
		t.Fatal("missing child")
	}
}

func TestChildInheritOffStartsClean(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	input := `{"children":[{"input":"only-child","mode":"blind","inheritContext":false,"wait":true}]}`
	if _, err := rt.Submit(ctx, SubmitRequest{Input: input}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteOne(ctx); err != nil {
		t.Fatal(err)
	}
	childCall := llm.calls[len(llm.calls)-1]
	if len(childCall.Messages) != 1 || childCall.Messages[0].Content != "only-child" {
		t.Fatalf("messages %+v", childCall.Messages)
	}
}

func TestChildWaitFalseStaysQueued(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	input := `{"children":[{"input":"later","mode":"blind","wait":false}]}`
	id, err := rt.Submit(ctx, SubmitRequest{Input: input})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteOne(ctx); err != nil {
		t.Fatal(err)
	}
	parent, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var childID string
	for _, step := range parent.Steps {
		if step.Role == "invocation" {
			childID = step.Content
		}
	}
	if childID == "" {
		t.Fatalf("steps %+v", parent.Steps)
	}
	child, err := rt.Get(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != "queued" || child.ParentID != id {
		t.Fatalf("child %+v", child)
	}
	if err := rt.ExecuteOne(ctx); err != nil {
		t.Fatal(err)
	}
	child, err = rt.Get(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	if child.Status != "completed" {
		t.Fatalf("after drain %+v", child)
	}
}

func TestChildUnknownCompression(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, SubmitRequest{Input: "seed history"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	input := `{"children":[{"input":"x","mode":"chat","wait":true,"compression":"nope","compressionLimit":1}]}`
	if _, err := rt.Submit(ctx, SubmitRequest{Input: input}); err != nil {
		t.Fatal(err)
	}
	err = rt.ExecuteOne(ctx)
	if err == nil || !strings.Contains(err.Error(), `unknown compression "nope"`) {
		t.Fatalf("got %v", err)
	}
}
