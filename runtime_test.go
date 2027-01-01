package lorn

import (
	"context"
	"encoding/json"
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
	cfg.Turns["agent"] = TurnSpec{Model: "echo", Steps: []string{"draft", "review"}}
	cfg.Steps["draft"] = StepSpec{Model: "echo-draft"}
	cfg.Steps["review"] = StepSpec{Model: "echo-review"}
	return cfg
}

func TestSQLiteTurnAndLiveRouting(t *testing.T) {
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
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" {
		t.Fatalf("status %s", turn.Status)
	}
	if turn.OrganizationID != "" || turn.UserID != "" {
		t.Fatalf("identity should be empty: %+v", turn)
	}
	if len(turn.Steps) != 2 || turn.Steps[0].Model != "echo-draft" || turn.Steps[1].Model != "echo-review" {
		t.Fatalf("steps %+v", turn.Steps)
	}
	trace, err := rt.Trace(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if trace.RunID != id || trace.TurnID != id || trace.Status != "completed" {
		t.Fatalf("trace %+v", trace)
	}

	review := rt.Config().Steps["review"]
	review.Model = "echo-live"
	rt.Config().Steps["review"] = review
	id, err = rt.Submit(ctx, SubmitRequest{Input: "again"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err = rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Steps[1].Model != "echo-live" {
		t.Fatalf("live route model %s", turn.Steps[1].Model)
	}
}

func TestTurnNameChoosesModel(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Turns["reviewer"] = TurnSpec{Model: "echo-reviewer", Steps: []string{"reply"}}
	cfg.Steps["reply"] = StepSpec{}
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := rt.Submit(ctx, SubmitRequest{Turn: "reviewer", Input: "look"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Name != "reviewer" || len(turn.Steps) != 1 || turn.Steps[0].Model != "echo-reviewer" {
		t.Fatalf("turn %+v", turn)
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
	res, err := http.Post(api.URL+"/v1/turns", "application/json", strings.NewReader(`{"input":"from-api"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("api status %d", res.StatusCode)
	}
	var body struct {
		Turn Turn `json:"turn"`
	}
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	traceRes, err := http.Get(api.URL + "/v1/turns/" + body.Turn.ID + "/trace")
	if err != nil {
		t.Fatal(err)
	}
	defer traceRes.Body.Close()
	if traceRes.StatusCode != 200 {
		t.Fatalf("trace status %d", traceRes.StatusCode)
	}

	mcp := httptest.NewServer(MCPHandler(rt))
	defer mcp.Close()
	res, err = http.Post(mcp.URL, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"lorn_turn","arguments":{"input":"from-mcp"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("mcp status %d", res.StatusCode)
	}
}
