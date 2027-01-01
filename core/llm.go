package core

import (
	"context"
	"sync"
)

// Completion is one model call.
type Completion struct {
	Model    string
	Messages []Message
	Tools    []ToolDef
}

// CompletionResult is the model reply.
// Usage is set when the provider reports token counts.
// ToolCalls comes from the provider's structured tool-call field, never from the text.
type CompletionResult struct {
	Text      string
	Model     string
	Usage     Usage
	ToolCalls []ToolCall
}

// LLM is one model client. Routing picks the model name. The client sends it.
type LLM interface {
	Complete(ctx context.Context, req Completion) (CompletionResult, error)
}

// ToolCall is one request from the model, or one tool result.
type ToolCall struct {
	ID        string         `json:"id,omitempty"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// ToolDef is one tool description sent to a model.
// The shape is name, description, and a JSON Schema parameters object.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// ModelSpec assigns one model name to a driver. Change it while the process runs.
type ModelSpec struct {
	Driver       string `yaml:"driver"`
	BaseURL      string `yaml:"baseUrl"`
	APIKeyEnv    string `yaml:"apiKeyEnv"`
	APIKey       string `yaml:"-"`
	Model        string `yaml:"model"`
	Timeout      string `yaml:"timeout"`
	TextProtocol bool   `yaml:"textProtocol"`
}

// ModelPlan is one model call chosen for a principal by the model hook.
// Empty fields keep the config value.
type ModelPlan struct {
	Driver  string
	Model   string
	APIKey  string
	BaseURL string
}

// LLMOpener builds a model client from one config entry.
type LLMOpener func(spec ModelSpec) LLM

var llmDrivers registry[LLMOpener]

// RegisterLLM adds a model driver that config can select by name.
func RegisterLLM(name string, open LLMOpener) { llmDrivers.set(name, open) }

// LookupLLM returns the model driver registered under name.
func LookupLLM(name string) (LLMOpener, bool) { return llmDrivers.get(name) }

// ModelHookFunc chooses a driver, model, and API key for one run.
type ModelHookFunc func(ctx context.Context, id Identity, model string) (ModelPlan, error)

var (
	modelMu   sync.Mutex
	modelHook ModelHookFunc
)

// RegisterModelHook sets the hook that chooses a driver, model, and API key for one run.
// A nil hook keeps the config driver and apiKeyEnv.
func RegisterModelHook(fn func(context.Context, Identity, string) (ModelPlan, error)) {
	modelMu.Lock()
	modelHook = fn
	modelMu.Unlock()
}

// ModelHook returns the registered model hook, or nil.
func ModelHook() ModelHookFunc {
	modelMu.Lock()
	defer modelMu.Unlock()
	return modelHook
}
