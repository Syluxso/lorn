package lorn

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/pgtest"
	"github.com/Syluxso/lorn/kafka"
)

// cpLLM records every call and answers with reply.
type cpLLM struct {
	mu    sync.Mutex
	calls []Completion
	reply func(ctx context.Context, req Completion) (string, error)
}

func (l *cpLLM) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	l.mu.Lock()
	l.calls = append(l.calls, req)
	l.mu.Unlock()
	text := "reply"
	if l.reply != nil {
		var err error
		if text, err = l.reply(ctx, req); err != nil {
			return CompletionResult{}, err
		}
	}
	return CompletionResult{Text: text, Model: req.Model}, nil
}

func (l *cpLLM) count(model string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, c := range l.calls {
		if c.Model == model {
			n++
		}
	}
	return n
}

func (l *cpLLM) last(model string) Completion {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(l.calls) - 1; i >= 0; i-- {
		if l.calls[i].Model == model {
			return l.calls[i]
		}
	}
	return Completion{}
}

// oneStep is a config whose agent invocation makes one model call with context on.
func oneStep(t *testing.T) Config {
	cfg := testConfig(t)
	cfg.Invocations["agent"] = InvocationSpec{Model: "main", Steps: []string{"reply"}}
	cfg.Steps["reply"] = StepSpec{}
	return cfg
}

func party(org, tenant, user string) Identity {
	return Identity{Principal: Principal{OrganizationID: org, TenantID: tenant, UserID: user}}
}

func limitedScope(org, tenant, user string) Scope {
	return Scope{OrganizationID: org, TenantID: tenant, UserID: user, Limited: true}
}

type eventLog struct {
	mu  sync.Mutex
	evs []Event
}

func (l *eventLog) hook(_ context.Context, ev Event) error {
	l.mu.Lock()
	l.evs = append(l.evs, ev)
	l.mu.Unlock()
	return nil
}

func (l *eventLog) list() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Event(nil), l.evs...)
}

// LORN-64: the hook sees every status change and step of a run, in order.
func TestProgressHookSeesEveryChangeInOrder(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	var log eventLog
	rt.Progress = log.hook
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	var got []string
	var last int64
	for _, ev := range log.list() {
		if ev.InvocationID != id {
			t.Fatalf("event for %s", ev.InvocationID)
		}
		if ev.Seq <= last {
			t.Fatalf("seq %d after %d", ev.Seq, last)
		}
		last = ev.Seq
		switch ev.Kind {
		case EventStatus:
			got = append(got, "status:"+ev.Status)
		case EventStep:
			got = append(got, "step:"+ev.Step.Name)
		}
	}
	want := "status:queued status:running step:draft step:review status:completed"
	if strings.Join(got, " ") != want {
		t.Fatalf("events %q\nwant   %q", strings.Join(got, " "), want)
	}
}

// LORN-64: a hook that blocks or fails does not slow or fail the run.
func TestProgressHookNeverHoldsUpTheRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook func(release <-chan struct{}) ProgressFunc
	}{
		{"blocks", func(release <-chan struct{}) ProgressFunc {
			return func(context.Context, Event) error { <-release; return nil }
		}},
		{"fails", func(<-chan struct{}) ProgressFunc {
			return func(context.Context, Event) error { return errors.New("hook down") }
		}},
		{"panics", func(<-chan struct{}) ProgressFunc {
			return func(context.Context, Event) error { panic("hook bug") }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rt, err := Open(ctx, testConfig(t), nil)
			if err != nil {
				t.Fatal(err)
			}
			release := make(chan struct{})
			rt.Progress = tc.hook(release)
			start := time.Now()
			var ids []string
			for i := 0; i < 5; i++ {
				id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "x"})
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
			if err := rt.ExecuteUntilEmpty(ctx); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(start); took > 20*time.Second {
				t.Fatalf("runs took %s with a %s hook", took, tc.name)
			}
			for _, id := range ids {
				inv, err := rt.Get(ctx, Scope{}, id)
				if err != nil || inv.Status != "completed" {
					t.Fatalf("run %s: %+v %v", id, inv.Status, err)
				}
			}
			close(release)
			_ = rt.Close()
		})
	}
}

// LORN-65: a cancelled queued invocation never runs.
func TestCancelQueuedNeverRuns(t *testing.T) {
	ctx := context.Background()
	llm := &cpLLM{}
	rt, err := Open(ctx, oneStep(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	var log eventLog
	rt.Progress = log.hook
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "never"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Cancel(ctx, Scope{}, id); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	inv, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if inv.Status != "cancelled" || len(inv.Steps) != 0 || len(llm.calls) != 0 {
		t.Fatalf("status %s, %d steps, %d model calls", inv.Status, len(inv.Steps), len(llm.calls))
	}
	if err := rt.Await(ctx, Scope{}, id); !errors.Is(err, ErrCancelled) {
		t.Fatalf("await %v", err)
	}
	if err := rt.Cancel(ctx, Scope{}, id); !errors.Is(err, ErrFinished) {
		t.Fatalf("second cancel %v", err)
	}
	_ = rt.Close()
	saw := false
	for _, ev := range log.list() {
		if ev.Kind == EventStatus && ev.Status == "cancelled" {
			saw = true
		}
	}
	if !saw {
		t.Fatal("no cancelled event")
	}
}

// LORN-65: a running invocation ends cancelled after its in-flight call, and saves nothing more.
func TestCancelRunningStopsAfterTheCurrentCall(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	llm := &cpLLM{reply: func(context.Context, Completion) (string, error) {
		close(started)
		<-release
		return "too late", nil
	}}
	rt, err := Open(ctx, oneStep(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "long job"})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- rt.ExecuteNext(ctx) }()
	<-started
	if err := rt.Cancel(ctx, Scope{}, id); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("execute %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not stop")
	}
	inv, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if inv.Status != "cancelled" || len(inv.Steps) != 0 {
		t.Fatalf("status %s with %d steps", inv.Status, len(inv.Steps))
	}
}

// LORN-65: another scope cannot cancel, and HTTP maps the errors.
func TestCancelIsScoped(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStep(t), &cpLLM{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "mine", Identity: party("org-a", "t1", "alice")})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Cancel(ctx, limitedScope("org-b", "t1", "alice"), id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other org cancel %v", err)
	}
	if err := rt.Cancel(ctx, limitedScope("org-a", "t1", "bob"), id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other user cancel %v", err)
	}
	inv, _ := rt.Get(ctx, Scope{}, id)
	if inv.Status != "queued" {
		t.Fatalf("status %s", inv.Status)
	}
	srv := httptest.NewServer(rt.HTTPHandler())
	defer srv.Close()
	post := func() int {
		res, err := http.Post(srv.URL+"/v1/invocations/"+id+"/cancel", "application/json", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode
	}
	if code := post(); code != http.StatusOK {
		t.Fatalf("cancel %d", code)
	}
	if code := post(); code != http.StatusConflict {
		t.Fatalf("second cancel %d", code)
	}
	res, err := http.Post(srv.URL+"/v1/invocations/missing/cancel", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("missing %d", res.StatusCode)
	}
}

// LORN-66: a principal lists only its own conversations, newest first,
// and a new conversation gets a title from the hook after its first exchange.
func TestConversationRecords(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStep(t), &cpLLM{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	var titled []string
	rt.Title = func(_ context.Context, req TitleRequest) (string, error) {
		titled = append(titled, req.ConversationID)
		if len(req.Messages) < 2 || req.Messages[0].Role != "user" {
			return "", errors.New("no first exchange")
		}
		return "About " + req.Messages[0].Content, nil
	}
	alice := party("org-a", "t1", "alice")
	bob := party("org-a", "t1", "bob")
	run := func(who Identity, conv, input string) {
		t.Helper()
		id, err := rt.Enqueue(ctx, EnqueueRequest{Input: input, ConversationID: conv, Identity: who})
		if err != nil {
			t.Fatal(err)
		}
		if err := rt.Await(ctx, Scope{}, id); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	run(alice, "a1", "taxes")
	run(bob, "b1", "golf")
	run(alice, "a2", "travel")
	run(alice, "a1", "more taxes")

	list, err := rt.Conversations(ctx, limitedScope("org-a", "t1", "alice"))
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].ID != "a1" || list[1].ID != "a2" {
		t.Fatalf("alice sees %+v", list)
	}
	if list[0].Title != "About taxes" || list[1].Title != "About travel" {
		t.Fatalf("titles %q %q", list[0].Title, list[1].Title)
	}
	if strings.Join(titled, ",") != "a1,b1,a2" {
		t.Fatalf("title hook ran for %v; it runs once per new conversation", titled)
	}
	if _, err := rt.Conversation(ctx, limitedScope("org-a", "t1", "alice"), "b1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("alice read bob's conversation: %v", err)
	}

	if err := rt.RenameConversation(ctx, limitedScope("org-a", "t1", "alice"), "a2", "  Trip\nplans "); err != nil {
		t.Fatal(err)
	}
	c, _ := rt.Conversation(ctx, limitedScope("org-a", "t1", "alice"), "a2")
	if c.Title != "Trip" {
		t.Fatalf("renamed to %q", c.Title)
	}
	if err := rt.DeleteConversation(ctx, limitedScope("org-a", "t1", "bob"), "a1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("bob deleted alice's conversation: %v", err)
	}
	if err := rt.DeleteConversation(ctx, limitedScope("org-a", "t1", "alice"), "a1"); err != nil {
		t.Fatal(err)
	}
	store := rt.mem.(ContextStore)
	prior, err := store.Prior(ctx, Scope{OrganizationID: "org-a", TenantID: "t1", UserID: "alice"}, "a1", "")
	if err != nil || len(prior) != 0 {
		t.Fatalf("history after delete: %+v %v", prior, err)
	}
	list, _ = rt.Conversations(ctx, limitedScope("org-a", "t1", "alice"))
	if len(list) != 1 || list[0].ID != "a2" {
		t.Fatalf("after delete %+v", list)
	}
}

// LORN-66: with no hook, conversations.titleModel asks that model, and HTTP lists the result.
func TestConversationTitleModelAndHTTP(t *testing.T) {
	ctx := context.Background()
	cfg := oneStep(t)
	cfg.Conversations.TitleModel = "titler"
	llm := &cpLLM{reply: func(_ context.Context, req Completion) (string, error) {
		if req.Model == "titler" {
			return "\"Quarterly numbers\"\nextra", nil
		}
		return "reply", nil
	}}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "Q3 report", ConversationID: "q"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Await(ctx, Scope{}, id); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(rt.HTTPHandler())
	defer srv.Close()
	res, err := http.Get(srv.URL + "/v1/conversations")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var body struct {
		Conversations []Conversation `json:"conversations"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Conversations) != 1 || body.Conversations[0].Title != "Quarterly numbers" || body.Conversations[0].LastInvocationID != id {
		t.Fatalf("conversations %+v", body.Conversations)
	}
	if llm.count("titler") != 1 {
		t.Fatalf("title model called %d times", llm.count("titler"))
	}
}

// LORN-67: past the limit the model gets a summary plus recent messages,
// storage keeps the full history, and the summary is reused until the limit passes again.
func TestSummaryCompression(t *testing.T) {
	ctx := context.Background()
	cfg := oneStep(t)
	cfg.Compression = CompressionConfig{Driver: "summary", Limit: 4, Model: "summarizer"}
	llm := &cpLLM{}
	llm.reply = func(_ context.Context, req Completion) (string, error) {
		if req.Model == "summarizer" {
			return "S" + string(rune('0'+llm.count("summarizer"))), nil
		}
		return "reply", nil
	}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	run := func(n int) {
		t.Helper()
		id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "turn " + string(rune('0'+n)), ConversationID: "long"})
		if err != nil {
			t.Fatal(err)
		}
		if err := rt.Await(ctx, Scope{}, id); err != nil {
			t.Fatal(err)
		}
	}
	summaryIn := func(c Completion) (string, int) {
		text, rest := "", 0
		for _, m := range c.Messages {
			if strings.HasPrefix(m.Content, SummaryPrefix) {
				text = strings.TrimPrefix(m.Content, SummaryPrefix)
				continue
			}
			if m.Role == "user" || m.Role == "assistant" {
				rest++
			}
		}
		return text, rest
	}
	// Prior before run k is 2(k-1) messages. Limit 4 keeps 2 recent ones.
	for k := 1; k <= 3; k++ {
		run(k)
	}
	if n := llm.count("summarizer"); n != 0 {
		t.Fatalf("summarised %d times under the limit", n)
	}
	run(4) // prior 6 > 4: summarise the first 4
	if text, rest := summaryIn(llm.last("main")); text != "S1" || rest != 3 {
		t.Fatalf("run 4 sent summary %q and %d messages, want S1 and 2 recent plus the input", text, rest)
	}
	run(5) // prior 8, 4 past the summary: reuse
	if n := llm.count("summarizer"); n != 1 {
		t.Fatalf("summary not reused: %d model calls", n)
	}
	if text, rest := summaryIn(llm.last("main")); text != "S1" || rest != 5 {
		t.Fatalf("run 5 sent summary %q and %d messages", text, rest)
	}
	run(6) // prior 10, 6 past the summary: summarise again, starting from S1
	if n := llm.count("summarizer"); n != 2 {
		t.Fatalf("summarised %d times, want 2", n)
	}
	again := llm.last("summarizer")
	if !strings.Contains(again.Messages[1].Content, "S1") {
		t.Fatalf("second summary did not start from the first: %+v", again.Messages)
	}
	if text, _ := summaryIn(llm.last("main")); text != "S2" {
		t.Fatalf("run 6 sent summary %q", text)
	}
	prior, err := rt.mem.(ContextStore).Prior(ctx, Scope{}, "long", "")
	if err != nil || len(prior) != 12 {
		t.Fatalf("stored history has %d messages, want all 12: %v", len(prior), err)
	}
}

// LORN-69: a step from an attempt that was superseded mid-call is refused,
// even when the queue's own guard has not noticed yet.
func TestStaleAttemptCannotSaveItsStep(t *testing.T) {
	ctx := context.Background()
	var rt *Runtime
	llm := &cpLLM{reply: func(ctx context.Context, req Completion) (string, error) {
		runs, _ := rt.async.(core.Finder).Find(ctx, Scope{}, OwnerQuery{})
		for _, r := range runs {
			// A newer attempt starts elsewhere and raises the fence while this call is in flight.
			if err := rt.mem.(StepFencer).FenceSteps(ctx, r.ID, r.Attempt+1); err != nil {
				return "", err
			}
		}
		return "stale", nil
	}}
	var err error
	rt, err = Open(ctx, oneStep(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("execute %v, want lease lost", err)
	}
	inv, _ := rt.Get(ctx, Scope{}, id)
	if len(inv.Steps) != 0 {
		t.Fatalf("stale step saved: %+v", inv.Steps)
	}
}

// LORN-68 and LORN-63: two hosts share Postgres. One queues, the other runs;
// the worker streams steps, the first host cancels and lists titled conversations.
func TestChatParityAcrossTwoHostsOnPostgres(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx := context.Background()
	open := func() (*Runtime, *eventLog) {
		cfg := oneStep(t)
		cfg.Async = DriverConfig{Driver: "postgres", DSN: dsn}
		cfg.Memory = DriverConfig{Driver: "postgres", DSN: dsn}
		rt, err := Open(ctx, cfg, &cpLLM{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rt.Close() })
		log := &eventLog{}
		rt.Progress = log.hook
		rt.Title = func(_ context.Context, req TitleRequest) (string, error) { return "Chat about " + req.Messages[0].Content, nil }
		return rt, log
	}
	front, _ := open()
	worker, workerLog := open()
	alice := party("org-a", "t1", "alice")

	id, err := front.Enqueue(ctx, EnqueueRequest{Input: "budgets", ConversationID: "c1", Identity: alice})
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
		if ev.Kind == EventStep && ev.InvocationID == id && ev.Identity.UserID == "alice" {
			steps++
		}
	}
	if steps != 1 {
		t.Fatalf("worker streamed %d steps", steps)
	}

	cancelled, err := front.Enqueue(ctx, EnqueueRequest{Input: "stop me", ConversationID: "c1", Identity: alice})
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
	if got, _ := front.Get(ctx, Scope{}, cancelled); got.Status != "cancelled" || len(got.Steps) != 0 {
		t.Fatalf("cancelled run %+v", got)
	}

	list, err := front.Conversations(ctx, limitedScope("org-a", "t1", "alice"))
	if err != nil || len(list) != 1 || list[0].Title != "Chat about budgets" {
		t.Fatalf("conversations %+v %v", list, err)
	}
}

// LORN-68: Kafka with a Postgres store works across two processes with separate working directories.
func TestKafkaWithPostgresStoreAcrossHosts(t *testing.T) {
	dsn := pgtest.DSN(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)
	t.Setenv("LORN_QUEUE_KEY", "test-queue-key")
	ctx := context.Background()
	open := func(dir, group string) *Runtime {
		t.Chdir(dir)
		cfg := DefaultConfig()
		cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}}
		cfg.Steps["reply"] = StepSpec{}
		cfg.Async = DriverConfig{Driver: "kafka", Brokers: strings.Join(cluster.ListenAddrs(), ","), Topic: "lorn.runs", Group: group, DSN: dsn}
		cfg.Memory = DriverConfig{Driver: "postgres", DSN: dsn}
		rt, err := Open(ctx, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rt.Close() })
		return rt
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	front := open(dirA, "front-only")
	worker := open(dirB, "workers")

	id, err := front.Enqueue(ctx, EnqueueRequest{Input: "across hosts"})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	inv, err := front.Get(ctx, Scope{}, id)
	if err != nil || inv.Status != "completed" || len(inv.Steps) != 1 || inv.Steps[0].Content != "across hosts" {
		t.Fatalf("front sees %+v %v", inv, err)
	}
	for _, dir := range []string{dirA, dirB} {
		files, _ := filepath.Glob(filepath.Join(dir, "*.db"))
		if len(files) != 0 {
			t.Fatalf("a SQLite file was made in %s: %v", dir, files)
		}
	}
	if _, err := os.Stat(filepath.Join(dirB, "lorn-async.db")); err == nil {
		t.Fatal("worker used a local run store")
	}
	if kafka.StoreKind(DriverConfig{DSN: dsn}) != "postgres" {
		t.Fatal("a postgres dsn did not pick the postgres store")
	}
}
