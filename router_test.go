package lorn

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLiveModelRoute(t *testing.T) {
	var gotModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotModel = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"from-http"}}]}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	rt, err := Open(ctx, testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	rt.Config().Models["live"] = ModelSpec{Driver: "openai", BaseURL: srv.URL, Model: "upstream"}
	reply := rt.Config().Steps["review"]
	reply.Model = "live"
	rt.Config().Steps["review"] = reply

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
	if turn.Steps[0].Model != "echo-draft" || turn.Steps[1].Content != "from-http" || turn.Steps[1].Model != "live" {
		t.Fatalf("steps %+v", turn.Steps)
	}
	if gotModel != "/chat/completions" {
		t.Fatalf("path %s", gotModel)
	}
}
