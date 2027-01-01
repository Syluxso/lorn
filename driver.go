package lorn

import (
	"context"
	"errors"
)

// ErrEmpty means the async queue has no queued run.
var ErrEmpty = errors.New("lorn: no queued run")

// RunRecord is the internal execution of one turn.
// In this draft the run id and the turn id are the same value.
type RunRecord struct {
	ID             string
	Turn           string
	Status         string
	Input          string
	Model          string
	OrganizationID string
	TenantID       string
	UserID         string
	Error          string
	Envelope       string
	Context        *bool
	MaxLoops       int
	ToolMode       string
}

// StepRecord is one stored model call inside a turn.
type StepRecord struct {
	ID      string
	TurnID  string
	Seq     int
	Name    string
	Role    string
	Content string
	Model   string
}

// Turn is the public view of a submitted turn and its steps.
type Turn struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Status         string `json:"status"`
	Input          string `json:"input"`
	Model          string `json:"model,omitempty"`
	Envelope       string `json:"envelope,omitempty"`
	Context        *bool  `json:"context,omitempty"`
	OrganizationID string `json:"organizationId,omitempty"`
	TenantID       string `json:"tenantId,omitempty"`
	UserID         string `json:"userId,omitempty"`
	Steps          []Step `json:"steps"`
}

// Step is one model call inside a turn.
type Step struct {
	ID      string `json:"id"`
	Seq     int    `json:"seq"`
	Name    string `json:"name"`
	Role    string `json:"role"`
	Content string `json:"content"`
	Model   string `json:"model"`
}

// Trace is the internal run for a turn. Callers ask for it on purpose.
type Trace struct {
	RunID  string `json:"runId"`
	TurnID string `json:"turnId"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// Async moves runs between queued, running, and a terminal status.
type Async interface {
	Enqueue(ctx context.Context, rec RunRecord) error
	Claim(ctx context.Context) (RunRecord, error)
	Complete(ctx context.Context, id, status, errText string) error
	Get(ctx context.Context, id string) (RunRecord, error)
}

// Memory stores steps. It does not decide which model runs.
type Memory interface {
	AppendStep(ctx context.Context, step StepRecord) error
	Steps(ctx context.Context, turnID string) ([]StepRecord, error)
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
type CompletionResult struct {
	Text  string
	Model string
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
