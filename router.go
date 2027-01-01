package lorn

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// LLMOpener builds a model client from one config entry.
type LLMOpener func(spec ModelSpec) LLM

var (
	llmMu     sync.Mutex
	llmOpener = map[string]LLMOpener{}
)

// RegisterLLM adds a model driver that config can select by name.
func RegisterLLM(name string, open LLMOpener) {
	llmMu.Lock()
	defer llmMu.Unlock()
	llmOpener[strings.ToLower(name)] = open
}

func lookupLLM(name string) (LLMOpener, bool) {
	llmMu.Lock()
	defer llmMu.Unlock()
	open, ok := llmOpener[strings.ToLower(name)]
	return open, ok
}

func init() {
	RegisterLLM("echo", func(ModelSpec) LLM { return Echo{} })
	RegisterLLM("openai", func(spec ModelSpec) LLM {
		return chatLLM{spec: spec, path: "/chat/completions", auth: "bearer"}
	})
	RegisterLLM("grok", func(spec ModelSpec) LLM {
		if spec.BaseURL == "" {
			spec.BaseURL = "https://api.x.ai/v1"
		}
		return chatLLM{spec: spec, path: "/chat/completions", auth: "bearer"}
	})
	RegisterLLM("claude", func(spec ModelSpec) LLM {
		if spec.BaseURL == "" {
			spec.BaseURL = "https://api.anthropic.com"
		}
		return claudeLLM{spec: spec}
	})
}

// Router sends each completion to the driver named by the live config.
// An unknown or empty model name uses echo.
type Router struct {
	cfg    *Config
	client *http.Client
}

// Complete routes one model call. It reads config at call time.
// A missing or unknown model name uses echo.
// A named driver that is not registered returns an error.
func (r Router) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	name := strings.TrimSpace(req.Model)
	if name == "" {
		req.Model = "echo"
		name = "echo"
	}
	spec, ok := r.cfg.Models[name]
	if !ok || spec.Driver == "" || strings.EqualFold(spec.Driver, "echo") {
		return Echo{}.Complete(ctx, req)
	}
	open, found := lookupLLM(spec.Driver)
	if !found {
		return CompletionResult{}, fmt.Errorf("lorn: unknown model driver %q", spec.Driver)
	}
	return open(spec).Complete(ctx, req)
}

type chatLLM struct {
	spec ModelSpec
	path string
	auth string
}

func (c chatLLM) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	messages := make([]map[string]string, 0, len(req.Messages))
	for _, m := range req.Messages {
		messages = append(messages, map[string]string{"role": m.Role, "content": m.Content})
	}
	model := c.spec.Model
	if model == "" {
		model = req.Model
	}
	raw, err := json.Marshal(map[string]any{"model": model, "messages": messages})
	if err != nil {
		return CompletionResult{}, err
	}
	body, err := doModel(ctx, c.spec, c.path, raw, c.auth)
	if err != nil {
		return CompletionResult{}, err
	}
	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return CompletionResult{}, err
	}
	if len(parsed.Choices) == 0 {
		return CompletionResult{}, fmt.Errorf("lorn: model %s returned no choices", req.Model)
	}
	return CompletionResult{Text: parsed.Choices[0].Message.Content, Model: req.Model}, nil
}

type claudeLLM struct {
	spec ModelSpec
}

func (c claudeLLM) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	var system []string
	var messages []map[string]string
	for _, m := range req.Messages {
		if m.Role == "system" {
			system = append(system, m.Content)
			continue
		}
		role := m.Role
		if role != "assistant" {
			role = "user"
		}
		messages = append(messages, map[string]string{"role": role, "content": m.Content})
	}
	if len(messages) == 0 {
		messages = []map[string]string{{"role": "user", "content": ""}}
	}
	model := c.spec.Model
	if model == "" {
		model = req.Model
	}
	payload := map[string]any{"model": model, "max_tokens": 1024, "messages": messages}
	if len(system) > 0 {
		payload["system"] = strings.Join(system, "\n")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return CompletionResult{}, err
	}
	body, err := doModel(ctx, c.spec, "/v1/messages", raw, "anthropic")
	if err != nil {
		return CompletionResult{}, err
	}
	var parsed struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return CompletionResult{}, err
	}
	if len(parsed.Content) == 0 {
		return CompletionResult{}, fmt.Errorf("lorn: model %s returned no content", req.Model)
	}
	return CompletionResult{Text: parsed.Content[0].Text, Model: req.Model}, nil
}

func doModel(ctx context.Context, spec ModelSpec, path string, raw []byte, auth string) ([]byte, error) {
	timeout, err := modelTimeout(spec)
	if err != nil {
		return nil, err
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	client := http.DefaultClient
	base := strings.TrimRight(spec.BaseURL, "/")
	if base == "" {
		return nil, fmt.Errorf("lorn: model driver %s needs a baseUrl", spec.Driver)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	key := ""
	if spec.APIKeyEnv != "" {
		key = os.Getenv(spec.APIKeyEnv)
	}
	switch auth {
	case "anthropic":
		httpReq.Header.Set("x-api-key", key)
		httpReq.Header.Set("anthropic-version", "2023-06-01")
	default:
		if key != "" {
			httpReq.Header.Set("Authorization", "Bearer "+key)
		}
	}
	res, err := client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("lorn: model %s: %s", spec.Driver, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func modelTimeout(spec ModelSpec) (time.Duration, error) {
	raw := strings.TrimSpace(spec.Timeout)
	if raw == "" {
		return 60 * time.Second, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("lorn: model timeout %q: %w", spec.Timeout, err)
	}
	return d, nil
}
