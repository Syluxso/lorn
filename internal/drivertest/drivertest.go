// Package drivertest is a conformance suite for queue and memory drivers.
// The sqlite and postgres packages run it against themselves, so both behave the same.
// Tests import it; no library code does.
package drivertest

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Syluxso/lorn/core"
)

// Queue is what a full queue driver offers.
type Queue interface {
	core.Async
	core.ClaimByID
	core.Renewer
	core.Guarder
	core.Canceler
}

// Store is what a full memory driver offers.
type Store interface {
	core.Memory
	core.ContextStore
	core.StepFencer
	core.ConversationStore
	core.SummaryStore
}

func queued(id string) core.RunRecord {
	return core.RunRecord{ID: id, Invocation: "agent", Input: "x", MaxAttempts: 3, LeaseSeconds: 30, TreeID: id}
}

// RunQueue checks cancel, the completion fence and scope on one queue.
func RunQueue(t *testing.T, q Queue) {
	t.Helper()
	ctx := context.Background()

	t.Run("cancel queued never claims", func(t *testing.T) {
		id := uuid.NewString()
		if err := q.Enqueue(ctx, queued(id)); err != nil {
			t.Fatal(err)
		}
		ids, err := q.Cancel(ctx, id)
		if err != nil || len(ids) != 1 || ids[0] != id {
			t.Fatalf("cancel %v %v", ids, err)
		}
		if _, err := q.ClaimID(ctx, id); err == nil {
			t.Fatal("claimed a cancelled run")
		}
		rec, _ := q.Get(ctx, core.Scope{}, id)
		if rec.Status != "cancelled" {
			t.Fatalf("status %q", rec.Status)
		}
		if _, err := q.Cancel(ctx, id); !errors.Is(err, core.ErrFinished) {
			t.Fatalf("second cancel %v", err)
		}
	})

	t.Run("cancel cascades to children", func(t *testing.T) {
		parent, child, grandchild := uuid.NewString(), uuid.NewString(), uuid.NewString()
		p := queued(parent)
		c := queued(child)
		c.ParentID = parent
		g := queued(grandchild)
		g.ParentID = child
		for _, r := range []core.RunRecord{p, c, g} {
			if err := q.Enqueue(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		ids, err := q.Cancel(ctx, parent)
		if err != nil {
			t.Fatal(err)
		}
		sort.Strings(ids)
		want := []string{parent, child, grandchild}
		sort.Strings(want)
		if len(ids) != 3 || ids[0] != want[0] || ids[1] != want[1] || ids[2] != want[2] {
			t.Fatalf("cancelled %v, want %v", ids, want)
		}
	})

	t.Run("running worker sees cancel", func(t *testing.T) {
		id := uuid.NewString()
		if err := q.Enqueue(ctx, queued(id)); err != nil {
			t.Fatal(err)
		}
		wctx := core.WithWorker(ctx, "w1")
		rec, err := q.ClaimID(wctx, id)
		if err != nil {
			t.Fatal(err)
		}
		wctx = core.WithAttempt(wctx, rec.Attempt)
		if _, err := q.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := q.Guard(wctx, id); !errors.Is(err, core.ErrCancelled) {
			t.Fatalf("guard %v", err)
		}
		if err := q.Complete(wctx, id, "completed", ""); !errors.Is(err, core.ErrCancelled) {
			t.Fatalf("complete %v", err)
		}
		got, _ := q.Get(ctx, core.Scope{}, id)
		if got.Status != "cancelled" {
			t.Fatalf("status %q: a cancelled run was overwritten", got.Status)
		}
	})

	t.Run("get is scoped", func(t *testing.T) {
		id := uuid.NewString()
		r := queued(id)
		r.OrganizationID, r.TenantID, r.UserID = "org-a", "t1", "u1"
		if err := q.Enqueue(ctx, r); err != nil {
			t.Fatal(err)
		}
		other := core.Scope{OrganizationID: "org-b", TenantID: "t1", UserID: "u1", Limited: true}
		if _, err := q.Get(ctx, other, id); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("other org read %v", err)
		}
		own := core.Scope{OrganizationID: "org-a", TenantID: "t1", UserID: "u1", Limited: true}
		if _, err := q.Get(ctx, own, id); err != nil {
			t.Fatalf("own read %v", err)
		}
	})
}

// RunConcurrentClaims enqueues n runs and has workers claim them at once.
// Every run must be claimed exactly once.
func RunConcurrentClaims(t *testing.T, workers []core.Async, n int) {
	t.Helper()
	ctx := context.Background()
	want := map[string]bool{}
	for i := 0; i < n; i++ {
		id := uuid.NewString()
		want[id] = true
		if err := workers[0].Enqueue(ctx, queued(id)); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	errs := make(chan error, len(workers))
	for i, w := range workers {
		wg.Add(1)
		go func(i int, w core.Async) {
			defer wg.Done()
			wctx := core.WithWorker(ctx, uuid.NewString())
			for {
				rec, err := w.Claim(wctx)
				if errors.Is(err, core.ErrEmpty) {
					return
				}
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				seen[rec.ID]++
				mu.Unlock()
			}
		}(i, w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for id := range want {
		if seen[id] != 1 {
			t.Fatalf("run %s claimed %d times", id, seen[id])
		}
	}
}

// RunStore checks the step fence, conversation records and summaries on one store.
func RunStore(t *testing.T, m Store) {
	t.Helper()
	ctx := context.Background()

	t.Run("fence refuses an older attempt", func(t *testing.T) {
		id := uuid.NewString()
		step := func(seq, attempt int) core.StepRecord {
			return core.StepRecord{ID: uuid.NewString(), InvocationID: id, Seq: seq, Name: "reply", Role: "assistant", Content: "x", Model: "echo", Attempt: attempt}
		}
		if err := m.FenceSteps(ctx, id, 1); err != nil {
			t.Fatal(err)
		}
		if err := m.AppendStep(ctx, step(1, 1)); err != nil {
			t.Fatal(err)
		}
		if err := m.FenceSteps(ctx, id, 2); err != nil {
			t.Fatal(err)
		}
		if err := m.AppendStep(ctx, step(2, 1)); !errors.Is(err, core.ErrLeaseLost) {
			t.Fatalf("stale step saved: %v", err)
		}
		if err := m.AppendStep(ctx, step(2, 2)); err != nil {
			t.Fatal(err)
		}
		if err := m.FenceSteps(ctx, id, 1); err != nil {
			t.Fatal(err)
		}
		if err := m.AppendStep(ctx, step(3, 1)); !errors.Is(err, core.ErrLeaseLost) {
			t.Fatalf("fence went down: %v", err)
		}
		got, err := m.Steps(ctx, core.Scope{}, id)
		if err != nil || len(got) != 2 || got[1].Attempt != 2 {
			t.Fatalf("steps %+v %v", got, err)
		}
	})

	t.Run("conversations are scoped and newest first", func(t *testing.T) {
		org := "org-" + uuid.NewString()
		alice := core.Scope{OrganizationID: org, TenantID: "t1", UserID: "alice"}
		bob := core.Scope{OrganizationID: org, TenantID: "t1", UserID: "bob"}
		for _, c := range []struct {
			owner core.Scope
			id    string
		}{{alice, "a1"}, {bob, "b1"}, {alice, "a2"}} {
			created, err := m.TouchConversation(ctx, c.owner, c.id, uuid.NewString())
			if err != nil || !created {
				t.Fatalf("touch %s %v %v", c.id, created, err)
			}
		}
		if created, err := m.TouchConversation(ctx, alice, "a1", "inv-last"); err != nil || created {
			t.Fatalf("second touch %v %v", created, err)
		}
		limited := alice
		limited.Limited = true
		list, err := m.Conversations(ctx, limited)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 2 || list[0].ID != "a1" || list[1].ID != "a2" || list[0].LastInvocationID != "inv-last" {
			t.Fatalf("alice sees %+v", list)
		}
		if _, err := m.Conversation(ctx, limited, "b1"); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("alice read bob's: %v", err)
		}
		if err := m.RenameConversation(ctx, limited, "b1", "x"); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("alice renamed bob's: %v", err)
		}
		if err := m.RenameConversation(ctx, limited, "a1", "Plans"); err != nil {
			t.Fatal(err)
		}
		c, err := m.Conversation(ctx, limited, "a1")
		if err != nil || c.Title != "Plans" {
			t.Fatalf("title %+v %v", c, err)
		}
	})

	t.Run("delete removes history and summary", func(t *testing.T) {
		owner := core.Scope{OrganizationID: "org-" + uuid.NewString(), UserID: "u"}
		conv := "c-" + uuid.NewString()
		if err := m.Remember(ctx, owner, conv, uuid.NewString(), []core.Message{{Role: "user", Content: "hi"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := m.TouchConversation(ctx, owner, conv, "i1"); err != nil {
			t.Fatal(err)
		}
		if err := m.SaveSummary(ctx, owner, conv, "sum", 1); err != nil {
			t.Fatal(err)
		}
		text, covered, err := m.Summary(ctx, owner, conv)
		if err != nil || text != "sum" || covered != 1 {
			t.Fatalf("summary %q %d %v", text, covered, err)
		}
		if err := m.SaveSummary(ctx, owner, conv, "sum2", 3); err != nil {
			t.Fatal(err)
		}
		if text, covered, _ = m.Summary(ctx, owner, conv); text != "sum2" || covered != 3 {
			t.Fatalf("summary update %q %d", text, covered)
		}
		if err := m.DeleteConversation(ctx, owner, conv); err != nil {
			t.Fatal(err)
		}
		prior, err := m.Prior(ctx, owner, conv, "")
		if err != nil || len(prior) != 0 {
			t.Fatalf("history left %+v %v", prior, err)
		}
		if text, _, _ = m.Summary(ctx, owner, conv); text != "" {
			t.Fatalf("summary left %q", text)
		}
		if _, err := m.Conversation(ctx, owner, conv); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("record left: %v", err)
		}
	})
}
