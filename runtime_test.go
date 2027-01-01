package lorn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Async.DSN = filepath.Join(dir, "async.db")
	cfg.Memory.DSN = filepath.Join(dir, "memory.db")
	cfg.Runs["agent"] = RunSpec{Model: "echo", Turns: []string{"draft", "review"}}
	cfg.Turns["draft"] = TurnSpec{Model: "echo-draft"}
	cfg.Turns["review"] = TurnSpec{Model: "echo-review"}
	return cfg
}

func TestSQLiteRunAndLiveRouting(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	rt, err := Open(ctx, cfg, nil)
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
	rec, turns, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != "completed" {
		t.Fatalf("status %s", rec.Status)
	}
	if rec.OrganizationID != "" || rec.UserID != "" {
		t.Fatalf("identity should be empty: %+v", rec)
	}
	if len(turns) != 2 || turns[0].Model != "echo-draft" || turns[1].Model != "echo-review" {
		t.Fatalf("turns %+v", turns)
	}

	review := rt.Config().Turns["review"]
	review.Model = "echo-live"
	rt.Config().Turns["review"] = review
	id, err = rt.Submit(ctx, SubmitRequest{Input: "again"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	_, turns, err = rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turns[1].Model != "echo-live" {
		t.Fatalf("live route model %s", turns[1].Model)
	}
}

func TestKafkaStubSelectedByConfig(t *testing.T) {
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = "localhost:9092"
	rt, err := Open(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.Submit(context.Background(), SubmitRequest{Input: "x"})
	if err != ErrKafkaStub {
		t.Fatalf("got %v", err)
	}
}

func TestAPIAndMCPShareTheLoop(t *testing.T) {
	ctx := context.Background()
	rt, err := Open(ctx, testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(Handler(rt))
	defer api.Close()
	res, err := http.Post(api.URL+"/v1/runs", "application/json", strings.NewReader(`{"input":"from-api"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("api status %d", res.StatusCode)
	}

	mcp := httptest.NewServer(MCPHandler(rt))
	defer mcp.Close()
	res, err = http.Post(mcp.URL, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"lorn_run","arguments":{"input":"from-mcp"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("mcp status %d", res.StatusCode)
	}
}
