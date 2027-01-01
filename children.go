package lorn

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

type childSpec struct {
	Invocation       string `json:"invocation"`
	Input            string `json:"input"`
	Mode             string `json:"mode"`
	ToolPolicy       string `json:"toolPolicy"`
	InheritContext   *bool  `json:"inheritContext"`
	Wait             *bool  `json:"wait"`
	Model            string `json:"model"`
	MaxLoops         int    `json:"maxLoops"`
	Compression      string `json:"compression"`
	CompressionLimit int    `json:"compressionLimit"`
	Usage            string `json:"usage"`
}

func parseChildren(text string) []childSpec {
	var probe struct {
		Children []childSpec `json:"children"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(text)), &probe); err != nil {
		return nil
	}
	return probe.Children
}

func encodeMessages(msgs []Message) string {
	if len(msgs) == 0 {
		return ""
	}
	raw, err := json.Marshal(msgs)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeMessages(raw string) []Message {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var msgs []Message
	if err := json.Unmarshal([]byte(raw), &msgs); err != nil {
		return nil
	}
	return msgs
}

func (rt *Runtime) parentSnapshot(ctx context.Context, id string) ([]Message, error) {
	rec, err := rt.async.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	env, err := rt.liveMode(rec.Mode)
	if err != nil {
		return nil, err
	}
	var msgs []Message
	if env.System != "" {
		msgs = append(msgs, Message{Role: "system", Content: env.System})
	}
	if rec.Input != "" {
		msgs = append(msgs, Message{Role: "user", Content: rec.Input})
	}
	steps, err := rt.mem.Steps(ctx, id)
	if err != nil {
		return nil, err
	}
	for _, step := range steps {
		if step.Role == "" || step.Role == "invocation" {
			continue
		}
		msgs = append(msgs, Message{Role: step.Role, Content: step.Content})
	}
	return msgs, nil
}

func (rt *Runtime) spawnChildren(ctx context.Context, rec RunRecord, text string, messages []Message, seq int) (int, error) {
	for _, kid := range parseChildren(text) {
		if strings.TrimSpace(kid.Mode) == "" {
			return seq, fmt.Errorf("lorn: child invocation needs a mode")
		}
		name := kid.Invocation
		if name == "" {
			name = "agent"
		}
		req := SubmitRequest{
			Invocation:       name,
			Input:            kid.Input,
			Mode:             kid.Mode,
			ToolPolicy:       kid.ToolPolicy,
			Model:            kid.Model,
			MaxLoops:         kid.MaxLoops,
			Compression:      kid.Compression,
			CompressionLimit: kid.CompressionLimit,
			Usage:            kid.Usage,
			ParentID:         rec.ID,
			ParentType:       "invocation",
			InheritContext:   kid.InheritContext,
			Wait:             kid.Wait,
			EntityID:         rec.EntityID,
			Owner:            rec.Owner,
			Identity: Identity{
				OrganizationID: rec.OrganizationID,
				TenantID:       rec.TenantID,
				UserID:         rec.UserID,
			},
		}
		if kid.InheritContext != nil && *kid.InheritContext {
			req.ParentMessages = append([]Message(nil), messages...)
		}
		id, err := rt.Submit(ctx, req)
		if err != nil {
			return seq, err
		}
		content := id
		if kid.Wait != nil && *kid.Wait {
			if err := rt.runChild(ctx, id); err != nil {
				return seq, err
			}
			child, err := rt.Get(ctx, id)
			if err != nil {
				return seq, err
			}
			content = childFinalText(child)
		}
		if _, err := rt.recordStep(ctx, rec, StepRecord{
			ID: uuid.NewString(), InvocationID: rec.ID, Seq: seq, Name: name, Role: "invocation", Content: content,
		}, Completion{}, CompletionResult{}, false); err != nil {
			return seq, err
		}
		seq++
	}
	return seq, nil
}

func childFinalText(inv Invocation) string {
	text := ""
	for _, step := range inv.Steps {
		if step.Role == "assistant" {
			text = step.Content
		}
	}
	return text
}

func (rt *Runtime) runChild(ctx context.Context, id string) error {
	type byID interface {
		ClaimID(context.Context, string) (RunRecord, error)
	}
	claimer, ok := rt.async.(byID)
	if !ok {
		return fmt.Errorf("lorn: async driver cannot run a child")
	}
	rec, err := claimer.ClaimID(ctx, id)
	if err != nil {
		return err
	}
	if err := rt.execute(ctx, rec); err != nil {
		_ = rt.async.Complete(ctx, id, "failed", err.Error())
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		got, err := rt.async.Get(ctx, id)
		if err != nil {
			return err
		}
		if got.Status == "completed" {
			return nil
		}
		if got.Status == "failed" {
			if got.Error == "" {
				return fmt.Errorf("lorn: child invocation failed")
			}
			return fmt.Errorf("%s", got.Error)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("lorn: child invocation did not finish")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
