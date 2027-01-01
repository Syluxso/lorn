package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
)

func init() {
	core.RegisterLLM("echo", func(core.ModelSpec) core.LLM { return Echo{} })
	core.RegisterLLM("openai", func(spec core.ModelSpec) core.LLM {
		return chatLLM{spec: spec, path: "/chat/completions", auth: "bearer"}
	})
	core.RegisterLLM("grok", func(spec core.ModelSpec) core.LLM {
		if spec.BaseURL == "" {
			spec.BaseURL = "https://api.x.ai/v1"
		}
		return chatLLM{spec: spec, path: "/chat/completions", auth: "bearer"}
	})
	core.RegisterLLM("claude", func(spec core.ModelSpec) core.LLM {
		if spec.BaseURL == "" {
			spec.BaseURL = "https://api.anthropic.com"
		}
		return claudeLLM{spec: spec}
	})
}

// Router sends each completion to the driver named by the live config.
// An unknown or empty model name uses echo.
type Router struct {
	cfg    *core.Config
	client *http.Client
}

// NewRouter returns a router over the live config. A nil client uses http.DefaultClient.
func NewRouter(cfg *core.Config, client *http.Client) Router {
	if client == nil {
		client = http.DefaultClient
	}
	return Router{cfg: cfg, client: client}
}

// Complete routes one model call. It reads config at call time.
// A missing or unknown model name uses echo.
// A named driver that is not registered returns an error.
func (r Router) Complete(ctx context.Context, req core.Completion) (core.CompletionResult, error) {
	name := strings.TrimSpace(req.Model)
	if name == "" {
		req.Model = "echo"
		name = "echo"
	}
	spec, ok := r.cfg.Models[name]
	if !ok {
		spec = core.ModelSpec{Driver: "echo"}
	}
	if hook := core.ModelHook(); hook != nil {
		if id, has := core.IdentityFrom(ctx); has {
			plan, err := hook(ctx, id, name)
			if err != nil {
				return core.CompletionResult{}, err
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
	open, found := core.LookupLLM(spec.Driver)
	if !found {
		return core.CompletionResult{}, fmt.Errorf("lorn: unknown model driver %q", spec.Driver)
	}
	return open(spec).Complete(ctx, req)
}

type chatLLM struct {
	spec core.ModelSpec
	path string
	auth string
}

func (c chatLLM) Complete(ctx context.Context, req core.Completion) (core.CompletionResult, error) {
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
		return core.CompletionResult{}, err
	}
	body, err := doModel(ctx, c.spec, c.path, raw, c.auth)
	if err != nil {
		return core.CompletionResult{}, err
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
		return core.CompletionResult{}, err
	}
	if len(parsed.Choices) == 0 {
		return core.CompletionResult{}, fmt.Errorf("lorn: model %s returned no choices", req.Model)
	}
	msg := parsed.Choices[0].Message
	usage := core.Usage{Input: parsed.Usage.PromptTokens, Output: parsed.Usage.CompletionTokens, Total: parsed.Usage.TotalTokens}
	if len(msg.ToolCalls) > 0 {
		calls := make([]core.ToolCall, 0, len(msg.ToolCalls))
		for _, call := range msg.ToolCalls {
			calls = append(calls, core.ToolCall{ID: call.ID, Name: call.Function.Name, Arguments: decodeArgs(call.Function.Arguments)})
		}
		return core.CompletionResult{Text: codec.CanonicalToolCalls(calls), Model: req.Model, Usage: usage, ToolCalls: calls}, nil
	}
	return core.CompletionResult{Text: msg.Content, Model: req.Model, Usage: usage}, nil
}

type claudeLLM struct {
	spec core.ModelSpec
}

func (c claudeLLM) Complete(ctx context.Context, req core.Completion) (core.CompletionResult, error) {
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
		return core.CompletionResult{}, err
	}
	body, err := doModel(ctx, c.spec, "/v1/messages", raw, "anthropic")
	if err != nil {
		return core.CompletionResult{}, err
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
		return core.CompletionResult{}, err
	}
	if len(parsed.Content) == 0 {
		return core.CompletionResult{}, fmt.Errorf("lorn: model %s returned no content", req.Model)
	}
	var calls []core.ToolCall
	for _, block := range parsed.Content {
		if block.Type == "tool_use" {
			calls = append(calls, core.ToolCall{ID: block.ID, Name: block.Name, Arguments: decodeArgs(block.Input)})
		}
	}
	usage := core.Usage{Input: parsed.Usage.InputTokens, Output: parsed.Usage.OutputTokens}
	if usage.Input != 0 || usage.Output != 0 {
		usage.Total = usage.Input + usage.Output
	}
	if len(calls) > 0 {
		return core.CompletionResult{Text: codec.CanonicalToolCalls(calls), Model: req.Model, Usage: usage, ToolCalls: calls}, nil
	}
	return core.CompletionResult{Text: parsed.Content[0].Text, Model: req.Model, Usage: usage}, nil
}

func openAITools(defs []core.ToolDef) []map[string]any {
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

func claudeTools(defs []core.ToolDef) []map[string]any {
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

func doModel(ctx context.Context, spec core.ModelSpec, path string, raw []byte, auth string) ([]byte, error) {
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

func modelTimeout(spec core.ModelSpec) (time.Duration, error) {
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
