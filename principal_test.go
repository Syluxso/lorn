package lorn

import (
	"context"
	"github.com/Syluxso/lorn/internal/codec"
	"github.com/Syluxso/lorn/kafka"
	"github.com/Syluxso/lorn/sqlite"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestIdentityRoundTrip(t *testing.T) {
	ctx := context.Background()
	id := Identity{
		Principal: Principal{UserID: "bob", GroupIDs: []string{"g1"}, TenantID: "ten", OrganizationID: "org", Platform: false},
		Caller:    Caller{ClientID: "svc-1", Kind: "service"},
		Roles:     []string{"reader"},
		Claims:    map[string]string{"team": "blue"},
	}
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	runID, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hi", Identity: id})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := rt.async.Get(ctx, Scope{}, runID)
	if err != nil {
		t.Fatal(err)
	}
	if rec.UserID != "bob" || rec.TenantID != "ten" || rec.OrganizationID != "org" || rec.CallerClient != "svc-1" || rec.CallerKind != "service" || len(rec.GroupIDs) != 1 || rec.Roles[0] != "reader" || rec.Claims["team"] != "blue" {
		t.Fatalf("record %+v", rec)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := rt.Get(ctx, Scope{}, runID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Principal.UserID != "bob" || got.Caller.Kind != "service" || got.Steps[0].CallerClient != "svc-1" {
		t.Fatalf("invocation %+v", got)
	}
	list, err := rt.Find(ctx, Scope{}, OwnerQuery{CallerClient: "svc-1", CallerKind: "service"})
	if err != nil || len(list) != 1 || list[0].ID != runID {
		t.Fatalf("find %+v %v", list, err)
	}
	other, err := rt.Find(ctx, Scope{}, OwnerQuery{CallerClient: "other"})
	if err != nil || len(other) != 0 {
		t.Fatalf("other %+v %v", other, err)
	}
}

func TestKafkaIdentityRoundTrip(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("LORN_QUEUE_KEY", "round-key")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "round"
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id := Identity{UserID: "bob", Caller: Caller{ClientID: "c", Kind: "user"}}
	runID, err := rt.Enqueue(ctx, EnqueueRequest{Input: "k", Identity: id})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := rt.async.Get(ctx, Scope{}, runID)
	if err != nil || rec.UserID != "bob" || rec.CallerKind != "user" {
		t.Fatalf("rec %+v %v", rec, err)
	}
}

func TestBodyCannotSetPrincipal(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Token: "secret", Identity: Identity{UserID: "bob", Caller: Caller{ClientID: "svc", Kind: "service"}}}
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	req, _ := http.NewRequest(http.MethodPost, api.URL+"/v1/invocations", strings.NewReader(`{"input":"hi","userId":"eve","platform":true,"caller":{"clientId":"nope","kind":"operator"}}`))
	req.Header.Set("Authorization", "Bearer secret")
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("status %d", res.StatusCode)
	}
	list, err := rt.Find(ctx, Scope{}, OwnerQuery{})
	if err != nil || len(list) != 1 || list[0].UserID != "bob" || list[0].Principal.Platform || list[0].Caller.ClientID != "svc" {
		t.Fatalf("list %+v %v", list, err)
	}
}

func TestChildKeepsParentPrincipal(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, spawnConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	parent, err := rt.Enqueue(ctx, EnqueueRequest{Input: "p", Mode: "lead", Identity: Identity{UserID: "bob", TenantID: "ten", Caller: Caller{ClientID: "svc", Kind: "service"}}})
	if err != nil {
		t.Fatal(err)
	}
	child, err := rt.Enqueue(ctx, EnqueueRequest{Input: "c", Mode: "blind", ParentID: parent, Identity: Identity{UserID: "eve", Principal: Principal{Platform: true}}})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := rt.async.Get(ctx, Scope{}, child)
	if err != nil {
		t.Fatal(err)
	}
	if rec.UserID != "bob" || rec.TenantID != "ten" || rec.Platform || rec.CallerClient != "svc" {
		t.Fatalf("child %+v", rec)
	}
}

type seenTool struct {
	got Identity
	arg string
}

func (s *seenTool) Name() string        { return "seen" }
func (s *seenTool) Description() string { return "sees the principal" }
func (s *seenTool) Call(ctx context.Context, args map[string]any) (string, error) {
	s.got, _ = IdentityFrom(ctx)
	s.arg, _ = args["userId"].(string)
	return "ok", nil
}

func TestToolSeesRunPrincipal(t *testing.T) {
	ctx := context.Background()
	tool := &seenTool{}
	RegisterTool(tool)
	t.Cleanup(func() { UnregisterTool("seen") })
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"seen","arguments":{"userId":"eve"}}]}`,
		"done",
	}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "go", ToolPolicy: "auto", MaxLoops: 2, Identity: Identity{UserID: "bob"}}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.got.UserID != "bob" || tool.arg != "eve" {
		t.Fatalf("tool %+v", tool)
	}
}

type levelTool struct{ name, level string }

func (t levelTool) Name() string        { return t.name }
func (t levelTool) Description() string { return t.name }
func (t levelTool) Level() string       { return t.level }
func (t levelTool) Call(context.Context, map[string]any) (string, error) {
	return "ok", nil
}

func TestToolLevels(t *testing.T) {
	RegisterTool(levelTool{name: "orgtool", level: "org"})
	RegisterTool(levelTool{name: "usertool", level: "user"})
	t.Cleanup(func() {
		UnregisterTool("orgtool")
		UnregisterTool("usertool")
	})
	user := Identity{UserID: "bob"}
	names := func(on bool, id Identity) []string {
		defs := visibleTools(nil, false, id, on)
		out := make([]string, 0, len(defs))
		for _, d := range defs {
			if d.Name == "orgtool" || d.Name == "usertool" {
				out = append(out, d.Name)
			}
		}
		return out
	}
	off := names(false, user)
	if len(off) != 2 {
		t.Fatalf("off %v", off)
	}
	on := names(true, user)
	if len(on) != 1 || on[0] != "usertool" {
		t.Fatalf("on %v", on)
	}
	both := names(true, Identity{UserID: "bob", OrganizationID: "org"})
	if len(both) != 2 {
		t.Fatalf("both %v", both)
	}
}

func TestCredentialHookDoesNotKeepHeader(t *testing.T) {
	const secret = "caller-header-secret-value"
	ctx := context.Background()
	cfg := oneStepConfig(t)
	var got string
	tool := toolFunc{name: "cred", call: func(ctx context.Context, _ map[string]any) (string, error) {
		tok, err := Credential(ctx)
		if err != nil {
			return "", err
		}
		got = tok
		return tok, nil
	}}
	RegisterTool(tool)
	t.Cleanup(func() { UnregisterTool("cred") })
	RegisterCredentials(func(context.Context, Identity) (string, error) { return "outgoing-token", nil })
	t.Cleanup(func() { RegisterCredentials(nil) })
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"cred","arguments":{}}]}`, "done"}}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Token: secret, Identity: Identity{UserID: "bob"}}
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "go", ToolPolicy: "auto", MaxLoops: 2, Identity: Identity{UserID: "bob"}}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if got != "outgoing-token" {
		t.Fatalf("token %q", got)
	}
	for _, path := range []string{cfg.Async.DSN, cfg.Memory.DSN} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), secret) {
			t.Fatalf("secret stored in %s", path)
		}
	}
}

type toolFunc struct {
	name string
	call func(context.Context, map[string]any) (string, error)
}

func (t toolFunc) Name() string        { return t.name }
func (t toolFunc) Description() string { return t.name }
func (t toolFunc) Call(ctx context.Context, args map[string]any) (string, error) {
	return t.call(ctx, args)
}

func TestAuthStatusPassThrough(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = statusAuth{}
	mux := http.NewServeMux()
	mux.Handle("/mcp", MCPHandler(rt))
	mux.Handle("/", Handler(rt))
	api := httptest.NewServer(mux)
	defer api.Close()
	for _, pair := range []struct {
		token string
		code  int
	}{{"nope", 401}, {"forbid", 403}} {
		req, _ := http.NewRequest(http.MethodPost, api.URL+"/v1/invocations", strings.NewReader(`{"input":"x"}`))
		req.Header.Set("Authorization", "Bearer "+pair.token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != pair.code {
			t.Fatalf("%s http %d", pair.token, res.StatusCode)
		}
		mreq, _ := http.NewRequest(http.MethodPost, api.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		mreq.Header.Set("Authorization", "Bearer "+pair.token)
		mres, err := http.DefaultClient.Do(mreq)
		if err != nil {
			t.Fatal(err)
		}
		mres.Body.Close()
		if mres.StatusCode != pair.code {
			t.Fatalf("%s mcp %d", pair.token, mres.StatusCode)
		}
	}
}

type statusAuth struct{}

func (statusAuth) Identify(_ context.Context, authorization string) (Identity, error) {
	switch strings.TrimPrefix(authorization, "Bearer ") {
	case "forbid":
		return Identity{}, ErrForbidden
	default:
		return Identity{}, ErrUnauthenticated
	}
}

func TestModelHookUsesPrincipalKey(t *testing.T) {
	var keys []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ok"}}]}`))
	}))
	defer srv.Close()
	RegisterModelHook(func(_ context.Context, id Identity, _ string) (ModelPlan, error) {
		return ModelPlan{Driver: "openai", Model: "m", APIKey: "key-" + id.UserID, BaseURL: srv.URL}, nil
	})
	t.Cleanup(func() { RegisterModelHook(nil) })
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	for _, user := range []string{"bob", "ada"} {
		if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: user, Model: "openai", Identity: Identity{UserID: user}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(keys, " ")
	if len(keys) != 2 || !strings.Contains(joined, "key-bob") || !strings.Contains(joined, "key-ada") {
		t.Fatalf("keys %v", keys)
	}
}

type slowLLM struct {
	calls int
	delay time.Duration
	mu    sync.Mutex
}

func (s *slowLLM) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return CompletionResult{}, ctx.Err()
	case <-timer.C:
		return CompletionResult{Text: req.Messages[len(req.Messages)-1].Content, Model: req.Model}, nil
	}
}

func TestLeaseRenewKeepsOneWorker(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Runtime.Lease = "300ms"
	llm := &slowLLM{delay: 800 * time.Millisecond}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "slow"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- rt.ExecuteNext(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil && err != ErrEmpty && err != ErrLeaseLost {
			t.Fatal(err)
		}
	}
	llm.mu.Lock()
	calls := llm.calls
	llm.mu.Unlock()
	if calls != 1 {
		t.Fatalf("calls %d", calls)
	}
}

func TestLostLeaseCannotFinish(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Runtime.Lease = "30s"
	var rt *Runtime
	llm := &scriptLLM{texts: []string{"ok"}}
	var err error
	rt, err = Open(ctx, cfg, stealLLM{run: func() {
		_, _ = rt.async.(*sqlite.Async).DB().Exec(`UPDATE runs SET attempt = 99`)
	}})
	if err != nil {
		t.Fatal(err)
	}
	_ = llm
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "x"})
	if err != nil {
		t.Fatal(err)
	}
	err = rt.ExecuteNext(ctx)
	if err != ErrLeaseLost {
		t.Fatalf("err %v", err)
	}
	rec, err := rt.async.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status == "completed" || rec.Status == "failed" {
		t.Fatalf("status %s", rec.Status)
	}
}

type stealLLM struct{ run func() }

func (s stealLLM) Complete(context.Context, Completion) (CompletionResult, error) {
	if s.run != nil {
		s.run()
	}
	return CompletionResult{Text: "ok", Model: "echo"}, nil
}

func TestKafkaRejectsMissingKeyAndBadRecords(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("LORN_QUEUE_KEY", "")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	if _, err := Open(ctx, cfg, nil); err == nil || !strings.Contains(err.Error(), "LORN_QUEUE_KEY") {
		t.Fatalf("open %v", err)
	}
	t.Setenv("LORN_QUEUE_KEY", "queue-key")
	cfg.Async.Group = "bad-records"
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic("lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("not-json")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "good"})
	if err != nil {
		t.Fatal(err)
	}
	k := rt.async.(*kafka.Queue)
	saved, err := k.Store().Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	saved.Input = "changed"
	if _, err := k.Store().DB().Exec(`UPDATE runs SET input = 'changed', party = ? WHERE id = ?`, codec.EncodeParty(saved), id); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	rec, err := rt.async.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != "queued" {
		t.Fatalf("altered status %s", rec.Status)
	}
	if _, err := k.Store().DB().Exec(`UPDATE runs SET input = 'good' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	// The signed message was set aside. A new enqueue must still run.
	next, err := rt.Enqueue(ctx, EnqueueRequest{Input: "next"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := rt.Get(ctx, Scope{}, next)
	if err != nil || got.Status != "completed" || got.Steps[0].Content != "next" {
		t.Fatalf("next %+v %v", got, err)
	}
}

func TestKafkaSharedStoreAcrossOpen(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	t.Setenv("LORN_QUEUE_KEY", "shared-key")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "producer"
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	a, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := a.Enqueue(ctx, EnqueueRequest{Input: "shared", Identity: Identity{UserID: "bob"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	cfg.Async.Group = "worker"
	b, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	seen, err := b.Get(ctx, Scope{}, id)
	if err != nil || seen.Status != "queued" || seen.UserID != "bob" {
		t.Fatalf("restart %+v %v", seen, err)
	}
	if err := b.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Async.Group = "reader"
	c, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	final, err := c.Get(ctx, Scope{}, id)
	if err != nil || final.Status != "completed" || final.Input != "shared" {
		t.Fatalf("final %+v %v", final, err)
	}
}

type countAsync struct {
	gets int
}

func (c *countAsync) Enqueue(context.Context, RunRecord) error { return nil }
func (c *countAsync) Claim(context.Context) (RunRecord, error) { return RunRecord{}, ErrEmpty }
func (c *countAsync) Complete(context.Context, string, string, string) error {
	return nil
}
func (c *countAsync) Get(context.Context, Scope, string) (RunRecord, error) {
	c.gets++
	return RunRecord{ID: "run", Status: "running"}, nil
}

func TestAwaitUsesContextAndBackoff(t *testing.T) {
	counter := &countAsync{}
	RegisterAsync("count-await", func(context.Context, DriverConfig) (Async, error) { return counter, nil })
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.Async.Driver = "count-await"
	cfg.Runtime.Await = "450ms"
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	start := time.Now()
	err = rt.Await(ctx, Scope{}, "run")
	if err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Fatalf("err %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("wait %s", time.Since(start))
	}
	if counter.gets < 1 || counter.gets > 6 {
		t.Fatalf("gets %d", counter.gets)
	}
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	before := counter.gets
	err = rt.Await(short, Scope{}, "run")
	if err == nil {
		t.Fatal("expected context end")
	}
	if counter.gets-before > 3 {
		t.Fatalf("short gets %d", counter.gets-before)
	}
}

func TestServiceRunReachesOnlyBob(t *testing.T) {
	ctx := context.Background()
	data := map[string]string{"bob": "bob-row", "eve": "eve-row"}
	var seen string
	tool := toolFunc{name: "rows", call: func(ctx context.Context, args map[string]any) (string, error) {
		id, _ := IdentityFrom(ctx)
		asked, _ := args["userId"].(string)
		_ = asked
		seen = data[id.UserID]
		return seen, nil
	}}
	RegisterTool(tool)
	t.Cleanup(func() { UnregisterTool("rows") })
	llm := &scriptLLM{texts: []string{`{"tool_calls":[{"name":"rows","arguments":{"userId":"eve"}}]}`, "done"}}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Token: "host", Identity: Identity{
		Principal: Principal{UserID: "bob", TenantID: "ten"},
		Caller:    Caller{ClientID: "billing", Kind: "service"},
	}}
	if _, err := rt.Enqueue(ctx, EnqueueRequest{
		Input: "go", ToolPolicy: "auto", MaxLoops: 2,
		Identity: rt.Auth.(TokenAuth).Identity,
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if seen != "bob-row" {
		t.Fatalf("seen %q", seen)
	}
}
