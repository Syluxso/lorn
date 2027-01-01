package core

import (
	"context"
	"time"
)

// Conversation is one thread of invocations with context on.
// It belongs to the principal of the runs that wrote it: its organization, tenant and user.
type Conversation struct {
	ID               string    `json:"id"`
	Title            string    `json:"title"`
	OrganizationID   string    `json:"organizationId,omitempty"`
	TenantID         string    `json:"tenantId,omitempty"`
	UserID           string    `json:"userId,omitempty"`
	LastInvocationID string    `json:"lastInvocationId,omitempty"`
	CreatedAt        time.Time `json:"createdAt"`
	UpdatedAt        time.Time `json:"updatedAt"`
}

// ConversationStore is an optional memory capability: conversation records.
// Without it, Runtime.Conversations and the routes that use it return an error.
//
// Owner is the exact organization, tenant and user of the run. Every other
// method takes the caller's scope and must treat a conversation outside it as
// missing (ErrNotFound), the same as Async.Get.
type ConversationStore interface {
	// TouchConversation creates the record on the first run and moves UpdatedAt and
	// LastInvocationID on every later one. created is true for the first run.
	TouchConversation(ctx context.Context, owner Scope, id, invocationID string) (created bool, err error)
	// Conversations lists the conversations in scope, most recently updated first.
	Conversations(ctx context.Context, scope Scope) ([]Conversation, error)
	// Conversation loads one conversation in scope.
	Conversation(ctx context.Context, scope Scope, id string) (Conversation, error)
	// RenameConversation sets the title.
	RenameConversation(ctx context.Context, scope Scope, id, title string) error
	// DeleteConversation removes the record and its stored history and summary.
	// Steps stay with their invocations.
	DeleteConversation(ctx context.Context, scope Scope, id string) error
}

// SummaryStore is an optional memory capability used by the summary compression.
// Covered is how many of the conversation's earlier messages the summary replaces.
// Without it, the summary is written again on every call.
type SummaryStore interface {
	Summary(ctx context.Context, owner Scope, conversationID string) (text string, covered int, err error)
	SaveSummary(ctx context.Context, owner Scope, conversationID, text string, covered int) error
}

// StepFencer is an optional memory capability that fences step writes.
// The runtime raises the fence to a run's attempt when the attempt starts.
// After that, AppendStep refuses a step from an older attempt with ErrLeaseLost.
type StepFencer interface {
	FenceSteps(ctx context.Context, invocationID string, attempt int) error
}

// Canceler is an optional async capability: cancel a queued or running run and
// every descendant that has not finished. It returns the ids it cancelled.
type Canceler interface {
	Cancel(ctx context.Context, id string) ([]string, error)
}
