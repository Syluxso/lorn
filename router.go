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
	if !ok {
		spec = ModelSpec{Driver: "echo"}
	}
	if hook := lookupModelHook(); hook != nil {
		if id, has := IdentityFrom(ctx); has {
			plan, err := hook(ctx, id, name)
			if err != nil {
				return CompletionResult{}, err
			}
			if plan.Driver != "" {
				spec.Driver = plan.Driver
			}
			if plan.Model != "" {
				spec.Model = plan.Model
			}
			if plan.APIKey != "" {
				spec.APIKey = plan.APIKey
			}
			if plan.BaseURL != "" {
				spec.BaseURL = plan.BaseURL
			}
		}
	}
	if spec.Driver == "" || strings.EqualFold(spec.Driver, "echo") {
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
	payload := map[string]any{"model": model, "messages": messages}
	if tools := openAITools(req.Tools); len(tools) > 0 {
		payload["tools"] = tools
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return CompletionResult{}, err
	}
	body, err := doModel(ctx, c.spec, c.path, raw, c.auth)
	if err != nil {
		return CompletionResult{}, err
	}
	var parsed struct {
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string          `json:"name"`
						Arguments json.RawMessage `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return CompletionResult{}, err
	}
	if len(parsed.Choices) == 0 {
		return CompletionResult{}, fmt.Errorf("lorn: model %s returned no choices", req.Model)
	}
	msg := parsed.Choices[0].Message
	usage := Usage{Input: parsed.Usage.PromptTokens, Output: parsed.Usage.CompletionTokens, Total: parsed.Usage.TotalTokens}
	if len(msg.ToolCalls) > 0 {
		calls := make([]ToolCall, 0, len(msg.ToolCalls))
		for _, call := range msg.ToolCalls {
			calls = append(calls, ToolCall{ID: call.ID, Name: call.Function.Name, Arguments: decodeArgs(call.Function.Arguments)})
		}
		return CompletionResult{Text: canonicalToolCalls(calls), Model: req.Model, Usage: usage, ToolCalls: calls}, nil
	}
	return CompletionResult{Text: msg.Content, Model: req.Model, Usage: usage}, nil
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
	if tools := claudeTools(req.Tools); len(tools) > 0 {
		payload["tools"] = tools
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
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
		Content []struct {
			Type  string          `json:"type"`
			Text  string          `json:"text"`
			ID    string          `json:"id"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return CompletionResult{}, err
	}
	if len(parsed.Content) == 0 {
		return CompletionResult{}, fmt.Errorf("lorn: model %s returned no content", req.Model)
	}
	var calls []ToolCall
	for _, block := range parsed.Content {
		if block.Type == "tool_use" {
			calls = append(calls, ToolCall{ID: block.ID, Name: block.Name, Arguments: decodeArgs(block.Input)})
		}
	}
	usage := Usage{Input: parsed.Usage.InputTokens, Output: parsed.Usage.OutputTokens}
	if usage.Input != 0 || usage.Output != 0 {
		usage.Total = usage.Input + usage.Output
	}
	if len(calls) > 0 {
		return CompletionResult{Text: canonicalToolCalls(calls), Model: req.Model, Usage: usage, ToolCalls: calls}, nil
	}
	return CompletionResult{Text: parsed.Content[0].Text, Model: req.Model, Usage: usage}, nil
}

func openAITools(defs []ToolDef) []map[string]any {
	if len(defs) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(defs))
	for _, d := range defs {
		out = append(out, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        d.Name,
				"description": d.Description,
				"parameters":  paramsOrEmpty(d.Parameters),
			},
		})
	}
	return out
}

func claudeTools(defs []ToolDef) []map[string]any {
	if len(defs) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(defs))
	for _, d := range defs {
		out = append(out, map[string]any{
			"name":         d.Name,
			"description":  d.Description,
			"input_schema": paramsOrEmpty(d.Parameters),
		})
	}
	return out
}

func paramsOrEmpty(params map[string]any) map[string]any {
	if params == nil {
		return map[string]any{"type": "object", "properties": map[string]any{}}
	}
	return params
}

func canonicalToolCalls(calls []ToolCall) string {
	raw, err := json.Marshal(struct {
		ToolCalls []ToolCall `json:"tool_calls"`
	}{ToolCalls: calls})
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeArgs(raw json.RawMessage) map[string]any {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return map[string]any{}
		}
		return decodeArgs([]byte(s))
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return map[string]any{}
	}
	if m == nil {
		return map[string]any{}
	}
	return m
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
	key := spec.APIKey
	if key == "" && spec.APIKeyEnv != "" {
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
