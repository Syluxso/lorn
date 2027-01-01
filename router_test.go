package lorn

import (
	"bytes"
	"context"
	"github.com/Syluxso/lorn/core"
	lornllm "github.com/Syluxso/lorn/llm"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
	t.Cleanup(func() { _ = rt.Close() })
	rt.Config().Models["live"] = ModelSpec{Driver: "openai", BaseURL: srv.URL, Model: "upstream"}
	reply := rt.Config().Steps["review"]
	reply.Model = "live"
	rt.Config().Steps["review"] = reply

	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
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

func TestLLMDriversAndEchoFallback(t *testing.T) {
	ctx := context.Background()
	var openaiPath, grokAuth, claudePath, claudeKey, claudeVer, claudeBody string
	openaiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		openaiPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"from-openai"}}]}`))
	}))
	defer openaiSrv.Close()
	grokSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		grokAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"from-grok"}}]}`))
	}))
	defer grokSrv.Close()
	claudeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claudePath = r.URL.Path
		claudeKey = r.Header.Get("x-api-key")
		claudeVer = r.Header.Get("anthropic-version")
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		claudeBody = buf.String()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"content":[{"text":"from-claude"}]}`))
	}))
	defer claudeSrv.Close()

	t.Setenv("OPENAI_API_KEY", "sk-test")
	t.Setenv("XAI_API_KEY", "xai-test")
	t.Setenv("ANTHROPIC_API_KEY", "ant-test")

	cfg := DefaultConfig()
	cfg.Models["openai"] = ModelSpec{Driver: "openai", BaseURL: openaiSrv.URL, APIKeyEnv: "OPENAI_API_KEY", Model: "gpt-4o-mini"}
	cfg.Models["grok"] = ModelSpec{Driver: "grok", BaseURL: grokSrv.URL, APIKeyEnv: "XAI_API_KEY", Model: "grok-4"}
	cfg.Models["claude"] = ModelSpec{Driver: "claude", BaseURL: claudeSrv.URL, APIKeyEnv: "ANTHROPIC_API_KEY", Model: "claude-sonnet-4-5"}
	r := lornllm.NewRouter(&cfg, http.DefaultClient)
	messages := []Message{{Role: "system", Content: "be brief"}, {Role: "user", Content: "hello"}}

	for _, name := range []string{"echo", "openai", "grok", "claude"} {
		if _, ok := core.LookupLLM(name); !ok {
			t.Fatalf("driver %s is not registered", name)
		}
	}

	out, err := r.Complete(ctx, Completion{Model: "openai", Messages: messages})
	if err != nil || out.Text != "from-openai" || openaiPath != "/chat/completions" {
		t.Fatalf("openai out=%+v err=%v path=%s", out, err, openaiPath)
	}
	out, err = r.Complete(ctx, Completion{Model: "grok", Messages: messages})
	if err != nil || out.Text != "from-grok" || grokAuth != "Bearer xai-test" {
		t.Fatalf("grok out=%+v err=%v auth=%s", out, err, grokAuth)
	}
	out, err = r.Complete(ctx, Completion{Model: "claude", Messages: messages})
	if err != nil || out.Text != "from-claude" || claudePath != "/v1/messages" || claudeKey != "ant-test" || claudeVer != "2023-06-01" {
		t.Fatalf("claude out=%+v err=%v path=%s key=%s ver=%s", out, err, claudePath, claudeKey, claudeVer)
	}
	if !strings.Contains(claudeBody, `"system":"be brief"`) || strings.Contains(claudeBody, `"role":"system"`) {
		t.Fatalf("claude body %s", claudeBody)
	}

	out, err = r.Complete(ctx, Completion{Model: "missing", Messages: messages})
	if err != nil || out.Text != "hello" || out.Model != "missing" {
		t.Fatalf("unknown model %+v err=%v", out, err)
	}
	out, err = r.Complete(ctx, Completion{Messages: messages})
	if err != nil || out.Model != "echo" || out.Text != "hello" {
		t.Fatalf("unset model %+v err=%v", out, err)
	}
	cfg.Models["bad"] = ModelSpec{Driver: "not-a-driver", BaseURL: "http://127.0.0.1:1"}
	_, err = r.Complete(ctx, Completion{Model: "bad", Messages: messages})
	if err == nil || !strings.Contains(err.Error(), `unknown model driver "not-a-driver"`) {
		t.Fatalf("unknown driver err=%v", err)
	}
}

func TestModelTimeout(t *testing.T) {
	ctx := context.Background()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"late"}}]}`))
	}))
	defer slow.Close()

	cfg := DefaultConfig()
	cfg.Models["echo"] = ModelSpec{Driver: "echo", Timeout: "1ns"}
	cfg.Models["openai"] = ModelSpec{Driver: "openai", BaseURL: slow.URL, Model: "gpt-4o-mini", Timeout: "40ms"}
	r := lornllm.NewRouter(&cfg, http.DefaultClient)
	messages := []Message{{Role: "user", Content: "hello"}}

	out, err := r.Complete(ctx, Completion{Model: "echo", Messages: messages})
	if err != nil || out.Text != "hello" || out.Model != "echo" {
		t.Fatalf("echo %+v err=%v", out, err)
	}
	if _, err := r.Complete(ctx, Completion{Model: "openai", Messages: messages}); err == nil {
		t.Fatal("expected timeout")
	}
	cfg.Models["openai"] = ModelSpec{Driver: "openai", BaseURL: slow.URL, Model: "gpt-4o-mini", Timeout: "nope"}
	if _, err := r.Complete(ctx, Completion{Model: "openai", Messages: messages}); err == nil || !strings.Contains(err.Error(), "model timeout") {
		t.Fatalf("bad timeout err=%v", err)
	}
}

func TestDriverToolDefinitions(t *testing.T) {
	ctx := context.Background()
	var openaiBody, claudeBody string
	openaiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		openaiBody = buf.String()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"tool_calls":[{"function":{"name":"add","arguments":"{\"a\":1}"}}]}}]}`))
	}))
	defer openaiSrv.Close()
	claudeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		claudeBody = buf.String()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"content":[{"type":"tool_use","name":"add","input":{"a":1}}]}`))
	}))
	defer claudeSrv.Close()

	defs := []ToolDef{{Name: "add", Description: "n", Parameters: map[string]any{"type": "object"}}}
	cfg := DefaultConfig()
	cfg.Models["openai"] = ModelSpec{Driver: "openai", BaseURL: openaiSrv.URL, Model: "gpt-4o-mini"}
	cfg.Models["claude"] = ModelSpec{Driver: "claude", BaseURL: claudeSrv.URL, Model: "claude-sonnet-4-5"}
	r := lornllm.NewRouter(&cfg, http.DefaultClient)
	messages := []Message{{Role: "user", Content: "hello"}}

	out, err := r.Complete(ctx, Completion{Model: "openai", Messages: messages, Tools: defs})
	if err != nil {
		t.Fatal(err)
	}
	if out.Text != `{"tool_calls":[{"name":"add","arguments":{"a":1}}]}` {
		t.Fatalf("openai text %s", out.Text)
	}
	if !strings.Contains(openaiBody, `"tools":[{"function":{"description":"n","name":"add","parameters":{"type":"object"}},"type":"function"}]`) {
		t.Fatalf("openai body %s", openaiBody)
	}
	out, err = r.Complete(ctx, Completion{Model: "claude", Messages: messages, Tools: defs})
	if err != nil {
		t.Fatal(err)
	}
	if out.Text != `{"tool_calls":[{"name":"add","arguments":{"a":1}}]}` {
		t.Fatalf("claude text %s", out.Text)
	}
	if !strings.Contains(claudeBody, `"tools":[{"description":"n","input_schema":{"type":"object"},"name":"add"}]`) {
		t.Fatalf("claude body %s", claudeBody)
	}
}
