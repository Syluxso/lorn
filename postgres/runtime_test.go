package postgres_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/internal/pgtest"
	_ "github.com/Syluxso/lorn/postgres"
	_ "github.com/Syluxso/lorn/sqlite"
)

// testConfig is a two-step echo config on SQLite files in a temp dir.
func testConfig(t *testing.T) lorn.Config {
	t.Helper()
	dir := t.TempDir()
	cfg := lorn.DefaultConfig()
	cfg.Async.DSN = filepath.Join(dir, "async.db")
	cfg.Memory.DSN = filepath.Join(dir, "memory.db")
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"draft", "review"}}
	cfg.Steps["draft"] = lorn.StepSpec{Model: "echo-draft"}
	cfg.Steps["review"] = lorn.StepSpec{Model: "echo-review"}
	return cfg
}

// oneStep is a config whose agent invocation makes one model call with context on.
func oneStep(t *testing.T) lorn.Config {
	cfg := testConfig(t)
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "main", Steps: []string{"reply"}}
	cfg.Steps["reply"] = lorn.StepSpec{}
	return cfg
}

// replyLLM answers every call with "reply".
type replyLLM struct{}

func (replyLLM) Complete(_ context.Context, req lorn.Completion) (lorn.CompletionResult, error) {
	return lorn.CompletionResult{Text: "reply", Model: req.Model}, nil
}

func party(org, tenant, user string) lorn.Identity {
	return lorn.Identity{Principal: lorn.Principal{OrganizationID: org, TenantID: tenant, UserID: user}}
}

func limitedScope(org, tenant, user string) lorn.Scope {
	return lorn.Scope{OrganizationID: org, TenantID: tenant, UserID: user, Limited: true}
}

type eventLog struct {
	mu  sync.Mutex
	evs []lorn.Event
}

func (l *eventLog) hook(_ context.Context, ev lorn.Event) error {
	l.mu.Lock()
	l.evs = append(l.evs, ev)
	l.mu.Unlock()
	return nil
}

func (l *eventLog) list() []lorn.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]lorn.Event(nil), l.evs...)
}

func TestConfigSelectsPostgres(t *testing.T) {
	dsn := os.Getenv("LORN_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LORN_POSTGRES_DSN to run the postgres driver")
	}
	cfg := testConfig(t)
	cfg.Memory.Driver = "postgres"
	cfg.Memory.DSN = dsn
	ctx := context.Background()
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "via-config"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" || turn.Steps[0].Content != "via-config" {
		t.Fatalf("turn %+v", turn)
	}
}

// LORN-68 and LORN-63: two hosts share Postgres. One queues, the other runs;
// the worker streams steps, the first host cancels and lists titled conversations.
func TestChatParityAcrossTwoHostsOnPostgres(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx := context.Background()
	open := func() (*lorn.Runtime, *eventLog) {
		cfg := oneStep(t)
		cfg.Async = lorn.DriverConfig{Driver: "postgres", DSN: dsn}
		cfg.Memory = lorn.DriverConfig{Driver: "postgres", DSN: dsn}
		rt, err := lorn.Open(ctx, cfg, replyLLM{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rt.Close() })
		log := &eventLog{}
		rt.Progress = log.hook
		rt.Title = func(_ context.Context, req lorn.TitleRequest) (string, error) {
			return "Chat about " + req.Messages[0].Content, nil
		}
		return rt, log
	}
	front, _ := open()
	worker, workerLog := open()
	alice := party("org-a", "t1", "alice")

	id, err := front.Enqueue(ctx, lorn.EnqueueRequest{Input: "budgets", ConversationID: "c1", Identity: alice})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	inv, err := front.Get(ctx, limitedScope("org-a", "t1", "alice"), id)
	if err != nil || inv.Status != "completed" || len(inv.Steps) != 1 {
		t.Fatalf("front sees %+v %v", inv, err)
	}
	_ = worker.Close()
	steps := 0
	for _, ev := range workerLog.list() {
		if ev.Kind == lorn.EventStep && ev.InvocationID == id && ev.Identity.UserID == "alice" {
			steps++
		}
	}
	if steps != 1 {
		t.Fatalf("worker streamed %d steps", steps)
	}

	cancelled, err := front.Enqueue(ctx, lorn.EnqueueRequest{Input: "stop me", ConversationID: "c1", Identity: alice})
	if err != nil {
		t.Fatal(err)
	}
	if err := front.Cancel(ctx, limitedScope("org-a", "t1", "alice"), cancelled); err != nil {
		t.Fatal(err)
	}
	other, _ := open()
	if err := other.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := front.Get(ctx, lorn.Scope{}, cancelled); got.Status != "cancelled" || len(got.Steps) != 0 {
		t.Fatalf("cancelled run %+v", got)
	}

	list, err := front.Conversations(ctx, limitedScope("org-a", "t1", "alice"))
	if err != nil || len(list) != 1 || list[0].Title != "Chat about budgets" {
		t.Fatalf("conversations %+v %v", list, err)
	}
}
