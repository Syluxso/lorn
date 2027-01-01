package lorn

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/limits"
)

// Cancel stops an invocation and every descendant that has not finished.
// A queued invocation is never claimed. A running one stops at its next step boundary,
// or when its in-flight model or tool call returns, and ends cancelled.
// The scope works like Get: an invocation outside it is ErrNotFound.
// An invocation that already finished is ErrFinished.
func (rt *Runtime) Cancel(ctx context.Context, scope Scope, id string) error {
	rec, err := rt.async.Get(ctx, scope, id)
	if err != nil {
		return err
	}
	switch rec.Status {
	case "queued", "running":
	default:
		return ErrFinished
	}
	c, ok := rt.async.(core.Canceler)
	if !ok {
		return fmt.Errorf("lorn: async driver cannot cancel")
	}
	ids, err := c.Cancel(ctx, id)
	if err != nil {
		return err
	}
	for _, got := range ids {
		r := rec
		if got != id {
			if r, err = rt.async.Get(ctx, Scope{}, got); err != nil {
				continue
			}
		}
		rt.emitStatus(ctx, r, "cancelled", ErrCancelled.Error())
	}
	return nil
}

func (rt *Runtime) conversations() (core.ConversationStore, error) {
	store, ok := rt.mem.(core.ConversationStore)
	if !ok {
		return nil, fmt.Errorf("lorn: memory driver has no conversation records")
	}
	return store, nil
}

// Conversations lists the conversations in scope, most recently updated first.
// A conversation exists once an invocation with context on has finished in it.
func (rt *Runtime) Conversations(ctx context.Context, scope Scope) ([]Conversation, error) {
	store, err := rt.conversations()
	if err != nil {
		return nil, err
	}
	return store.Conversations(ctx, scope)
}

// Conversation loads one conversation in scope. Outside it is ErrNotFound.
func (rt *Runtime) Conversation(ctx context.Context, scope Scope, id string) (Conversation, error) {
	store, err := rt.conversations()
	if err != nil {
		return Conversation{}, err
	}
	return store.Conversation(ctx, scope, id)
}

// RenameConversation sets a conversation's title.
func (rt *Runtime) RenameConversation(ctx context.Context, scope Scope, id, title string) error {
	store, err := rt.conversations()
	if err != nil {
		return err
	}
	return store.RenameConversation(ctx, scope, id, cleanTitle(title))
}

// DeleteConversation removes a conversation, its stored history and its summary.
// The invocations and their steps stay, so Get still works.
func (rt *Runtime) DeleteConversation(ctx context.Context, scope Scope, id string) error {
	store, err := rt.conversations()
	if err != nil {
		return err
	}
	return store.DeleteConversation(ctx, scope, id)
}

// touchConversation records the run on its conversation, and titles a new one.
// A failure here is logged: it never fails the run.
func (rt *Runtime) touchConversation(ctx context.Context, rec RunRecord, owner Scope, first []Message) {
	store, ok := rt.mem.(core.ConversationStore)
	if !ok {
		return
	}
	created, err := store.TouchConversation(ctx, owner, rec.ConversationID, rec.ID)
	if err != nil {
		slog.Warn("lorn: conversation record failed", "conversation", rec.ConversationID, "error", err)
		return
	}
	if !created {
		return
	}
	title := rt.titleFor(ctx, rec, first)
	if title == "" {
		return
	}
	if err := store.RenameConversation(ctx, owner, rec.ConversationID, title); err != nil {
		slog.Warn("lorn: conversation title failed", "conversation", rec.ConversationID, "error", err)
	}
}

const titlePrompt = "Write a title of at most six words for this conversation. Reply with the title only."

func (rt *Runtime) titleFor(ctx context.Context, rec RunRecord, first []Message) string {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if rt.Title != nil {
		title, err := rt.Title(ctx, core.TitleRequest{ConversationID: rec.ConversationID, Identity: rec.Identity(), Messages: first})
		if err != nil {
			slog.Warn("lorn: title hook failed", "conversation", rec.ConversationID, "error", err)
			return ""
		}
		return cleanTitle(title)
	}
	model := ""
	if rt.cfg != nil {
		model = strings.TrimSpace(rt.cfg.Conversations.TitleModel)
	}
	if model == "" {
		return ""
	}
	msgs := append([]Message{{Role: "system", Content: titlePrompt}}, first...)
	out, err := rt.llm.Complete(ctx, Completion{Model: limits.FirstNonEmpty(model), Messages: msgs})
	if err != nil {
		slog.Warn("lorn: title model failed", "conversation", rec.ConversationID, "error", err)
		return ""
	}
	return cleanTitle(out.Text)
}

func cleanTitle(title string) string {
	title = strings.TrimSpace(title)
	if i := strings.IndexAny(title, "\r\n"); i >= 0 {
		title = strings.TrimSpace(title[:i])
	}
	title = strings.Trim(title, "\"'` ")
	if r := []rune(title); len(r) > 80 {
		title = strings.TrimSpace(string(r[:80]))
	}
	return title
}
