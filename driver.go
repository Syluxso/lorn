package lorn

import (
	"context"
	"errors"
)

// ErrEmpty means the async queue has no queued run.
var ErrEmpty = errors.New("lorn: no queued run")

// RunRecord is the internal execution of one invocation.
// In this draft the run id and the invocation id are the same value.
type RunRecord struct {
	ID               string
	Invocation       string
	Status           string
	Input            string
	Model            string
	OrganizationID   string
	TenantID         string
	UserID           string
	Error            string
	Mode             string
	Context          *bool
	MaxLoops         int
	ToolPolicy       string
	EntityID         string
	Owner            map[string]string
	Compression      string
	CompressionLimit int
	UsageDriver      string
	Usage            Usage
	ParentID         string
	ParentType       string
	Inherited        []Message
	ConversationID   string
	Depth            int
	TreeID           string
	TreeCalls        int
	MaxAttempts      int
	LeaseSeconds     int
	LeaseUntil       int64
	WorkerID         string
	Attempt          int
	TextProtocol     bool
	Fence            string
	MaxChildDepth    int
	MaxChildren      int
	TreeBudget       int
	GroupIDs         []string
	Platform         bool
	CallerClient     string
	CallerKind       string
	Roles            []string
	Claims           map[string]string
}

// StepRecord is one stored model call inside an invocation.
type StepRecord struct {
	ID           string
	InvocationID string
	Seq          int
	Name         string
	Role         string
	Content      string
	Model        string
	UserID       string
	EntityID     string
	Owner        map[string]string
	Usage        Usage
	ParentID     string
	ParentType   string
	ToolCalls    []ToolCall
	CallID       string
	CallerClient string
	CallerKind   string
}

// Invocation is the public view of one enqueued invocation and its steps.
type Invocation struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Status         string            `json:"status"`
	Input          string            `json:"input"`
	Model          string            `json:"model,omitempty"`
	Mode           string            `json:"mode,omitempty"`
	Context        *bool             `json:"context,omitempty"`
	OrganizationID string            `json:"organizationId,omitempty"`
	TenantID       string            `json:"tenantId,omitempty"`
	UserID         string            `json:"userId,omitempty"`
	EntityID       string            `json:"entityId,omitempty"`
	Owner          map[string]string `json:"owner,omitempty"`
	Usage          Usage             `json:"usage,omitzero"`
	ParentID       string            `json:"parentId,omitempty"`
	ParentType     string            `json:"parentType,omitempty"`
	Principal      Principal         `json:"principal,omitzero"`
	Caller         Caller            `json:"caller,omitzero"`
	Roles          []string          `json:"roles,omitempty"`
	Claims         map[string]string `json:"claims,omitempty"`
	Steps          []Step            `json:"steps"`
}

// Step is one model call inside an invocation.
type Step struct {
	ID           string            `json:"id"`
	Seq          int               `json:"seq"`
	Name         string            `json:"name"`
	Role         string            `json:"role"`
	Content      string            `json:"content"`
	Model        string            `json:"model"`
	UserID       string            `json:"userId,omitempty"`
	EntityID     string            `json:"entityId,omitempty"`
	Owner        map[string]string `json:"owner,omitempty"`
	Usage        Usage             `json:"usage,omitzero"`
	ParentID     string            `json:"parentId,omitempty"`
	ParentType   string            `json:"parentType,omitempty"`
	ToolCalls    []ToolCall        `json:"toolCalls,omitempty"`
	CallID       string            `json:"callId,omitempty"`
	CallerClient string            `json:"callerClient,omitempty"`
	CallerKind   string            `json:"callerKind,omitempty"`
}

// Trace is the internal run for an invocation. Callers ask for it on purpose.
type Trace struct {
	RunID        string `json:"runId"`
	InvocationID string `json:"invocationId"`
	Status       string `json:"status"`
	Error        string `json:"error,omitempty"`
	Usage        Usage  `json:"usage,omitzero"`
}

// Async moves runs between queued, running, and a terminal status.
type Async interface {
	Enqueue(ctx context.Context, rec RunRecord) error
	Claim(ctx context.Context) (RunRecord, error)
	Complete(ctx context.Context, id, status, errText string) error
	Get(ctx context.Context, scope Scope, id string) (RunRecord, error)
}

// Memory stores steps. It does not decide which model runs.
type Memory interface {
	AppendStep(ctx context.Context, step StepRecord) error
	Steps(ctx context.Context, scope Scope, id string) ([]StepRecord, error)
}

// Message is one chat message sent to a model.
type Message struct {
	Role    string
	Content string
}

// Completion is one model call.
type Completion struct {
	Model    string
	Messages []Message
	Tools    []ToolDef
}

// CompletionResult is the model reply.
// Usage is set when the provider reports token counts.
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

// Echo repeats the last user message. It is the default local model.
type Echo struct{}

// Complete returns the last user message and the requested model name.
func (Echo) Complete(_ context.Context, req Completion) (CompletionResult, error) {
	text := ""
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == "user" {
			text = req.Messages[i].Content
			break
		}
	}
	model := req.Model
	if model == "" {
		model = "echo"
	}
	return CompletionResult{Text: text, Model: model}, nil
}
