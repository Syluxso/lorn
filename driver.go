package lorn

import (
	"context"
	"errors"
)

// ErrEmpty means the async queue has no queued run.
var ErrEmpty = errors.New("lorn: no queued run")

// ErrKafkaStub means the Kafka driver is selected but not implemented yet.
var ErrKafkaStub = errors.New("lorn: kafka async driver is a stub")

// RunRecord is one queued piece of work.
type RunRecord struct {
	ID             string
	Kind           string
	Status         string
	Input          string
	Model          string
	OrganizationID string
	TenantID       string
	UserID         string
	Error          string
}

// TurnRecord is one stored model call.
type TurnRecord struct {
	ID      string
	RunID   string
	Seq     int
	Name    string
	Role    string
	Content string
	Model   string
}

// Async moves runs between queued, running, and a terminal status.
type Async interface {
	Enqueue(ctx context.Context, rec RunRecord) error
	Claim(ctx context.Context) (RunRecord, error)
	Complete(ctx context.Context, id, status, errText string) error
	Get(ctx context.Context, id string) (RunRecord, error)
}

// Memory stores turns. It does not decide which model runs.
type Memory interface {
	AppendTurn(ctx context.Context, turn TurnRecord) error
	Turns(ctx context.Context, runID string) ([]TurnRecord, error)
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
