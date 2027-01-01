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
)

// Router sends each completion to the driver named by the live config.
// Unknown model names use the echo driver, so a local turn still runs.
type Router struct {
	cfg    *Config
	client *http.Client
}

// Complete routes one model call. It reads config at call time.
func (r Router) Complete(ctx context.Context, req Completion) (CompletionResult, error) {
	spec, ok := r.cfg.Models[req.Model]
	if !ok || spec.Driver == "" || spec.Driver == "echo" {
		return Echo{}.Complete(ctx, req)
	}
	if spec.Driver == "openai" {
		return completeOpenAI(ctx, r.client, spec, req)
	}
	return CompletionResult{}, fmt.Errorf("lorn: unknown model driver %q", spec.Driver)
}

func completeOpenAI(ctx context.Context, client *http.Client, spec ModelSpec, req Completion) (CompletionResult, error) {
	if client == nil {
		client = http.DefaultClient
	}
	base := strings.TrimRight(spec.BaseURL, "/")
	if base == "" {
		return CompletionResult{}, fmt.Errorf("lorn: openai model %q needs a baseUrl", req.Model)
	}
	messages := make([]map[string]string, 0, len(req.Messages))
	for _, m := range req.Messages {
		messages = append(messages, map[string]string{"role": m.Role, "content": m.Content})
	}
	model := spec.Model
	if model == "" {
		model = req.Model
	}
	raw, err := json.Marshal(map[string]any{"model": model, "messages": messages})
	if err != nil {
		return CompletionResult{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/chat/completions", bytes.NewReader(raw))
	if err != nil {
		return CompletionResult{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if spec.APIKeyEnv != "" {
		httpReq.Header.Set("Authorization", "Bearer "+os.Getenv(spec.APIKeyEnv))
	}
	res, err := client.Do(httpReq)
	if err != nil {
		return CompletionResult{}, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return CompletionResult{}, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return CompletionResult{}, fmt.Errorf("lorn: model %s: %s", req.Model, strings.TrimSpace(string(body)))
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
