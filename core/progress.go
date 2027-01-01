package core

import (
	"context"
	"time"
)

// Event kinds a progress hook receives.
const (
	EventStatus = "status" // the invocation moved to Status
	EventStep   = "step"   // a model reply or tool result was saved
	EventUsage  = "usage"  // a model call was counted
)

// Event is one change to an invocation, in the order it happened.
// Lorn never sends events anywhere itself: the host's progress hook decides
// whether to stream them, publish them to Kafka, or drop them.
//
// A child invocation reports its own events, with ParentID set, so a host can
// show "child started" and "child finished" from the child's status events.
type Event struct {
	Seq            int64     `json:"seq"`
	Kind           string    `json:"kind"`
	InvocationID   string    `json:"invocationId"`
	ParentID       string    `json:"parentId,omitempty"`
	ConversationID string    `json:"conversationId,omitempty"`
	Identity       Identity  `json:"identity,omitzero"`
	Status         string    `json:"status,omitempty"`
	Error          string    `json:"error,omitempty"`
	Step           *Step     `json:"step,omitempty"`
	Usage          Usage     `json:"usage,omitzero"`
	At             time.Time `json:"at"`
}

// ProgressFunc receives events. It is called from one goroutine per runtime,
// in order, and never on the run's own goroutine: a slow hook delays later
// events, not the run. An error is logged and the next event is still delivered.
type ProgressFunc func(ctx context.Context, ev Event) error

// TitleRequest is the first exchange of a new conversation.
type TitleRequest struct {
	ConversationID string
	Identity       Identity
	Messages       []Message
}

// TitleFunc names a new conversation from its first exchange.
// An empty title or an error leaves the conversation untitled.
type TitleFunc func(ctx context.Context, req TitleRequest) (string, error)
