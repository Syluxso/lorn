package lorn

import (
	"context"
	"github.com/Syluxso/lorn/sqlite"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fenceLLM struct{ calls int }

func (f *fenceLLM) Complete(_ context.Context, req Completion) (CompletionResult, error) {
	f.calls++
	if f.calls > 1 {
		return CompletionResult{Text: "done", Model: req.Model}, nil
	}
	var fence string
	for _, msg := range req.Messages {
		if i := strings.Index(msg.Content, "<<"); i >= 0 {
			rest := msg.Content[i+2:]
			if j := strings.Index(rest, ">>"); j > 0 {
				fence = rest[:j]
			}
		}
	}
	if fence == "" {
		return CompletionResult{Text: req.Messages[len(req.Messages)-1].Content, Model: req.Model}, nil
	}
	text := "<<" + fence + `>>{"tool_calls":[{"name":"fenced","arguments":{}}]}<</` + fence + ">>"
	return CompletionResult{Text: text, Model: req.Model}, nil
}

func TestTextProtocolFenceRunsTools(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "fenced")
	cfg := oneStepConfig(t)
	echo := cfg.Models["echo"]
	echo.TextProtocol = true
	cfg.Models["echo"] = echo
	rt, err := Open(ctx, cfg, &fenceLLM{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	_, err = rt.Enqueue(ctx, EnqueueRequest{Input: "go", ToolPolicy: "auto", MaxLoops: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 1 {
		t.Fatalf("calls %d", tool.calls())
	}
}

func TestEchoDoesNotRunTextToolCalls(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "from-text")
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	_, err = rt.Enqueue(ctx, EnqueueRequest{
		Input:      `{"tool_calls":[{"name":"from-text","arguments":{"a":1}}]}`,
		ToolPolicy: "auto",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 {
		t.Fatalf("calls %d", tool.calls())
	}
}

func TestConversationSplitsUsers(t *testing.T) {
	ctx := context.Background()
	llm := &captureLLM{}
	rt, err := Open(ctx, oneStepConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	first := EnqueueRequest{Input: "secret", ConversationID: "shared", Identity: Identity{TenantID: "t1", UserID: "u1"}}
	if _, err := rt.Enqueue(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	next := &captureLLM{}
	rt.llm = next
	other := first
	other.Input = "other"
	other.Identity.UserID = "u2"
	if _, err := rt.Enqueue(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	for _, msg := range next.calls[0].Messages {
		if strings.Contains(msg.Content, "secret") {
			t.Fatalf("user leak %+v", next.calls[0].Messages)
		}
	}
	back := &captureLLM{}
	rt.llm = back
	again := first
	again.Input = "again"
	if _, err := rt.Enqueue(ctx, again); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	saw := false
	for _, msg := range back.calls[0].Messages {
		if msg.Content == "secret" {
			saw = true
		}
	}
	if !saw {
		t.Fatalf("same scope lost history %+v", back.calls[0].Messages)
	}
}

func TestTenantCannotReadOrSpend(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Tokens: map[string]Identity{
		"aaa": {TenantID: "a", UserID: "ua"},
		"bbb": {TenantID: "b", UserID: "ub"},
	}}
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "owned", Identity: Identity{TenantID: "a", UserID: "ua"}})
	if err != nil {
		t.Fatal(err)
	}
	scopeB := Scope{TenantID: "b", UserID: "ub", Limited: true}
	if _, err := rt.Get(ctx, scopeB, id); err != ErrNotFound {
		t.Fatalf("get %v", err)
	}
	if _, err := rt.Trace(ctx, scopeB, id); err != ErrNotFound {
		t.Fatalf("trace %v", err)
	}
	listed, err := rt.Find(ctx, scopeB, OwnerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 0 {
		t.Fatalf("find %d", len(listed))
	}
	mux := http.NewServeMux()
	mux.Handle("/mcp", MCPHandler(rt))
	mux.Handle("/", Handler(rt))
	api := httptest.NewServer(mux)
	defer api.Close()
	req, _ := http.NewRequest(http.MethodGet, api.URL+"/v1/invocations/"+id, nil)
	req.Header.Set("Authorization", "Bearer bbb")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("http %d", res.StatusCode)
	}
	req, _ = http.NewRequest(http.MethodGet, api.URL+"/v1/invocations/"+id+"/trace", nil)
	req.Header.Set("Authorization", "Bearer bbb")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("trace http %d", res.StatusCode)
	}
	mcpBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"lorn_invocation","arguments":{"input":"from-b"}}}`
	req, _ = http.NewRequest(http.MethodPost, api.URL+"/mcp", strings.NewReader(mcpBody))
	req.Header.Set("Authorization", "Bearer bbb")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("mcp %d", res.StatusCode)
	}
	owned, err := rt.Get(ctx, Scope{TenantID: "a", UserID: "ua", Limited: true}, id)
	if err != nil {
		t.Fatal(err)
	}
	if owned.Status != "queued" {
		t.Fatalf("spent %s", owned.Status)
	}
}

func TestAwaitDoesNotRunOtherWork(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	first, err := rt.Enqueue(ctx, EnqueueRequest{Input: "queued-first"})
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	res, err := http.Post(api.URL+"/v1/invocations", "application/json", strings.NewReader(`{"input":"second","await":false}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", res.StatusCode)
	}
	raw, _ := io.ReadAll(res.Body)
	if !strings.Contains(string(raw), "id") {
		t.Fatalf("body %s", raw)
	}
	got, err := rt.Get(ctx, Scope{}, first)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "queued" {
		t.Fatalf("first %+v", got)
	}
}

func TestBodyLimitAndHeaderTimeout(t *testing.T) {
	ctx := context.Background()
	cfg := oneStepConfig(t)
	cfg.HTTP.MaxBytes = 32
	cfg.HTTP.HeaderTimeout = "100ms"
	cfg.HTTP.ReadTimeout = "300ms"
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	res, err := http.Post(api.URL+"/v1/invocations", "application/json", strings.NewReader(`{"input":"`+strings.Repeat("a", 80)+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d", res.StatusCode)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := rt.HTTPServer(ln.Addr().String(), nil)
	go srv.Serve(ln)
	defer srv.Close()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 8)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("slow header stayed open")
	}
}

func TestTwoTokensTwoIdentities(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	rt.Auth = TokenAuth{Tokens: map[string]Identity{
		"one": {UserID: "u1"},
		"two": {UserID: "u2"},
	}}
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	for _, pair := range [][2]string{{"one", "u1"}, {"two", "u2"}} {
		req, _ := http.NewRequest(http.MethodPost, api.URL+"/v1/invocations", strings.NewReader(`{"input":"hi"}`))
		req.Header.Set("Authorization", "Bearer "+pair[0])
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != 200 || !strings.Contains(string(body), `"userId":"`+pair[1]+`"`) {
			t.Fatalf("%s status %d body %s", pair[0], res.StatusCode, body)
		}
	}
}

func TestLimitRulesReject(t *testing.T) {
	ctx := context.Background()
	cfg := spawnConfig(t)
	cfg.MaxChildDepth = 2
	cfg.MaxChildren = 1
	cfg.TreeBudget = 2
	cfg.Modes["blind"] = Mode{Context: boolPtr(false), Output: "text", Tools: []string{"echo_args"}}
	cfg.Modes["lead"] = Mode{
		Context: boolPtr(false), Output: "text", ToolPolicy: "auto", Tools: []string{"lorn.spawn", "echo_args"},
		Children: ChildrenConfig{Enabled: true, Modes: []string{"blind", "lead", "strict", "extra"}, Models: []string{"echo"}, InheritContext: boolPtr(false)},
	}
	cfg.Modes["strict"] = Mode{Context: boolPtr(false), Output: "text", Tools: []string{"echo_args"}, ToolPolicy: "required"}
	cfg.Modes["extra"] = Mode{Context: boolPtr(false), Output: "text", Tools: []string{"missing"}}
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "x", MaxChildDepth: 9}); err == nil || !strings.Contains(err.Error(), "ceiling") {
		t.Fatalf("ceiling %v", err)
	}
	parent, err := rt.Enqueue(ctx, EnqueueRequest{Input: "parent", Mode: "lead", ToolPolicy: "auto", Usage: "estimate"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name string
		req  EnqueueRequest
		part string
	}{
		{"mode", EnqueueRequest{Input: "m", Mode: "chat", ParentID: parent}, "not allowed"},
		{"model", EnqueueRequest{Input: "model", Mode: "blind", Model: "openai", ParentID: parent}, "not allowed"},
		{"policy", EnqueueRequest{Input: "pol", Mode: "strict", ParentID: parent}, "tool policy"},
		{"tools", EnqueueRequest{Input: "tools", Mode: "extra", ParentID: parent, ToolPolicy: "none"}, "subset"},
		{"inherit", EnqueueRequest{Input: "inh", Mode: "blind", ParentID: parent, InheritContext: boolPtr(true)}, "inherit"},
		{"loops", EnqueueRequest{Input: "loops", Mode: "blind", ParentID: parent, MaxLoops: 100}, "maxLoops"},
		{"usage", EnqueueRequest{Input: "use", Mode: "blind", ParentID: parent, Usage: "provider"}, "usage"},
		{"budget", EnqueueRequest{Input: "budget", Mode: "blind", ParentID: parent, TreeBudget: 99}, "ceiling"},
	}
	for _, check := range checks {
		_, err := rt.Enqueue(ctx, check.req)
		if err == nil || !strings.Contains(err.Error(), check.part) {
			t.Fatalf("%s got %v", check.name, err)
		}
	}
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "ok", Mode: "blind", ParentID: parent, ToolPolicy: "none"}); err != nil {
		t.Fatal(err)
	}
	_, err = rt.Enqueue(ctx, EnqueueRequest{Input: "over-count", Mode: "blind", ParentID: parent, ToolPolicy: "none"})
	if err == nil || !strings.Contains(err.Error(), "count") {
		t.Fatalf("count %v", err)
	}
	deepParent, err := rt.Enqueue(ctx, EnqueueRequest{Input: "mid", Mode: "lead", ToolPolicy: "none", MaxChildDepth: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	kid, err := rt.Enqueue(ctx, EnqueueRequest{Input: "kid", Mode: "lead", ParentID: deepParent, ToolPolicy: "none"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.Enqueue(ctx, EnqueueRequest{Input: "grand", Mode: "blind", ParentID: kid, ToolPolicy: "none"})
	if err == nil || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("depth %v", err)
	}
}

func TestRejectedChildIsErrorStep(t *testing.T) {
	ctx := context.Background()
	llm := &scriptLLM{texts: []string{
		`{"tool_calls":[{"name":"lorn.spawn","arguments":{"input":"nope","mode":"judge","wait":false}}]}`,
	}}
	rt, err := Open(ctx, spawnConfig(t), llm)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	if _, err := rt.Enqueue(ctx, EnqueueRequest{Input: "go", Mode: "lead", ToolPolicy: "auto"}); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	listed, err := rt.Find(ctx, Scope{}, OwnerQuery{})
	if err != nil {
		t.Fatal(err)
	}
	var saw bool
	for _, inv := range listed {
		for _, step := range inv.Steps {
			if step.Role == "tool" && strings.Contains(step.Content, "error") {
				saw = true
			}
		}
	}
	if !saw {
		t.Fatal("missing error step")
	}
}

func TestTreeBudgetStops(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.TreeBudget = 1
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hello"})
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
	if got.Status != "completed" || len(got.Steps) != 1 {
		t.Fatalf("steps %+v", got.Steps)
	}
}

func TestLeaseResumeAndExpiry(t *testing.T) {
	ctx := context.Background()
	tool := registerCountTool(t, "once")
	rt, err := Open(ctx, oneStepConfig(t), &scriptLLM{texts: []string{"done"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "work", ToolPolicy: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.async.Claim(ctx); err != nil {
		t.Fatal(err)
	}
	callID := "call-1"
	if err := rt.mem.AppendStep(ctx, StepRecord{
		ID: "s1", InvocationID: id, Seq: 1, Name: "reply", Role: "assistant", Content: "call", Model: "echo",
		ToolCalls: []ToolCall{{ID: callID, Name: "once", Arguments: map[string]any{}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.mem.AppendStep(ctx, StepRecord{
		ID: "s2", InvocationID: id, Seq: 2, Name: "once", Role: "tool", Content: `{"result":"2"}`, Model: "echo", CallID: callID,
	}); err != nil {
		t.Fatal(err)
	}
	store := rt.async.(*sqlite.Async)
	if _, err := store.DB().ExecContext(ctx, `UPDATE runs SET lease_until = 1 WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != nil {
		t.Fatal(err)
	}
	if tool.calls() != 0 {
		t.Fatalf("tool ran again %d", tool.calls())
	}
	got, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "completed" {
		t.Fatalf("status %s %s", got.Status, got.Input)
	}

	id, err = rt.Enqueue(ctx, EnqueueRequest{Input: "expire"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.async.Claim(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DB().ExecContext(ctx, `UPDATE runs SET attempt = 3, max_attempts = 3, lease_until = 1, status = 'running' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteNext(ctx); err != ErrEmpty {
		t.Fatalf("claim %v", err)
	}
	failed, err := rt.async.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if failed.Status != "failed" || failed.Error != "lorn: lease expired" {
		t.Fatalf("expired %+v", failed)
	}
}

func TestUnsafeToolFailsResume(t *testing.T) {
	ctx := context.Background()
	_ = registerCountTool(t, "fragile")
	rt, err := Open(ctx, oneStepConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "work", ToolPolicy: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.async.Claim(ctx); err != nil {
		t.Fatal(err)
	}
	if err := rt.mem.AppendStep(ctx, StepRecord{
		ID: "s1", InvocationID: id, Seq: 1, Name: "reply", Role: "assistant", Content: "call", Model: "echo",
		ToolCalls: []ToolCall{{ID: "c", Name: "fragile"}},
	}); err != nil {
		t.Fatal(err)
	}
	store := rt.async.(*sqlite.Async)
	if _, err := store.DB().ExecContext(ctx, `UPDATE runs SET lease_until = 1 WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	err = rt.ExecuteNext(ctx)
	if err == nil || !strings.Contains(err.Error(), "not retry-safe") {
		t.Fatalf("got %v", err)
	}
}
