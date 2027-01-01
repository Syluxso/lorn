package lorn

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Syluxso/lorn/core"
)

// progressBuffer is how many events wait for a slow hook before new ones are dropped.
const progressBuffer = 1024

// progress delivers events to the host's hook from one goroutine, in order.
// The run never waits for the hook: when the buffer is full, the event is dropped and logged.
type progress struct {
	mu     sync.Mutex
	seq    int64
	ch     chan Event
	done   chan struct{}
	closed bool
}

func (rt *Runtime) emit(ctx context.Context, ev Event) {
	if rt.Progress == nil {
		return
	}
	p := &rt.progress
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	if p.ch == nil {
		p.ch = make(chan Event, progressBuffer)
		p.done = make(chan struct{})
		go rt.deliver(p.ch, p.done)
	}
	p.seq++
	ev.Seq = p.seq
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}
	select {
	case p.ch <- ev:
	default:
		slog.Warn("lorn: progress hook is behind; event dropped", "invocation", ev.InvocationID, "kind", ev.Kind, "seq", ev.Seq)
	}
	p.mu.Unlock()
}

func (rt *Runtime) deliver(ch <-chan Event, done chan<- struct{}) {
	defer close(done)
	for ev := range ch {
		hook := rt.Progress
		if hook == nil {
			continue
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					slog.Error("lorn: progress hook panicked", "invocation", ev.InvocationID, "panic", fmt.Sprint(r))
				}
			}()
			if err := hook(context.Background(), ev); err != nil {
				slog.Warn("lorn: progress hook failed", "invocation", ev.InvocationID, "kind", ev.Kind, "error", err)
			}
		}()
	}
}

// closeProgress stops taking events and waits up to wait for the hook to catch up.
func (rt *Runtime) closeProgress(wait time.Duration) {
	p := &rt.progress
	p.mu.Lock()
	if p.closed || p.ch == nil {
		p.closed = true
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.ch)
	done := p.done
	p.mu.Unlock()
	select {
	case <-done:
	case <-time.After(wait):
		slog.Warn("lorn: progress hook still busy at close; remaining events dropped")
	}
}

func statusEvent(rec RunRecord, status, errText string) Event {
	return Event{
		Kind:           core.EventStatus,
		InvocationID:   rec.ID,
		ParentID:       rec.ParentID,
		ConversationID: rec.ConversationID,
		Identity:       rec.Identity(),
		Status:         status,
		Error:          errText,
	}
}

func (rt *Runtime) emitStatus(ctx context.Context, rec RunRecord, status, errText string) {
	rt.emit(ctx, statusEvent(rec, status, errText))
}

func (rt *Runtime) emitStep(ctx context.Context, rec RunRecord, s StepRecord) {
	if rt.Progress == nil {
		return
	}
	step := publicStep(rec, s)
	rt.emit(ctx, Event{
		Kind:           core.EventStep,
		InvocationID:   rec.ID,
		ParentID:       rec.ParentID,
		ConversationID: rec.ConversationID,
		Identity:       rec.Identity(),
		Step:           &step,
	})
	if !s.Usage.Empty() {
		rt.emit(ctx, Event{
			Kind:           core.EventUsage,
			InvocationID:   rec.ID,
			ParentID:       rec.ParentID,
			ConversationID: rec.ConversationID,
			Identity:       rec.Identity(),
			Usage:          s.Usage,
		})
	}
}

func publicStep(rec RunRecord, s StepRecord) Step {
	return Step{
		ID: s.ID, Seq: s.Seq, Name: s.Name, Role: s.Role, Content: s.Content, Model: s.Model,
		UserID: s.UserID, EntityID: s.EntityID, Owner: s.Owner, Usage: s.Usage,
		ParentID: rec.ParentID, ParentType: rec.ParentType, ToolCalls: s.ToolCalls, CallID: s.CallID,
		CallerClient: s.CallerClient, CallerKind: s.CallerKind,
	}
}

// complete finishes the run and reports the status change.
func (rt *Runtime) complete(ctx context.Context, rec RunRecord, status, errText string) error {
	if err := rt.async.Complete(ctx, rec.ID, status, errText); err != nil {
		return err
	}
	rt.emitStatus(ctx, rec, status, errText)
	return nil
}
