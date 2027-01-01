package lorn

import (
	"context"
	"strings"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/compression"
	"github.com/Syluxso/lorn/internal/limits"
)

const summaryPrompt = "Summarise the conversation so far in a short paragraph. Keep names, numbers, decisions and open questions. Reply with the summary only."

// SummaryPrefix starts the system message that carries a conversation summary.
const SummaryPrefix = "Summary of the earlier conversation:\n"

// compress applies the run's compression to its prior messages.
// The summary strategy needs the model and the store, so the runtime runs it;
// every other strategy is a registered Compactor.
func (rt *Runtime) compress(ctx context.Context, rec RunRecord, owner Scope, model string, prior []Message) ([]Message, error) {
	if !strings.EqualFold(strings.TrimSpace(rec.Compression), "summary") {
		return compression.Apply(ctx, rec, prior)
	}
	limit := rec.CompressionLimit
	if limit <= 0 || len(prior) <= limit {
		return prior, nil
	}
	keep := limit / 2
	if keep < 1 {
		keep = 1
	}
	store, _ := rt.mem.(core.SummaryStore)
	var text string
	covered := 0
	if store != nil {
		var err error
		text, covered, err = store.Summary(ctx, owner, rec.ConversationID)
		if err != nil {
			return nil, err
		}
		if covered > len(prior) {
			text, covered = "", 0
		}
	}
	if text != "" && len(prior)-covered <= limit {
		return summarised(text, prior[covered:]), nil
	}
	fold := len(prior) - keep
	msgs := []Message{{Role: "system", Content: summaryPrompt}}
	if text != "" {
		msgs = append(msgs, Message{Role: "system", Content: SummaryPrefix + text})
	}
	msgs = append(msgs, prior[covered:fold]...)
	out, err := rt.llm.Complete(ctx, Completion{Model: rt.summaryModel(model), Messages: msgs})
	if err != nil {
		return nil, err
	}
	text = strings.TrimSpace(out.Text)
	if store != nil {
		if err := store.SaveSummary(ctx, owner, rec.ConversationID, text, fold); err != nil {
			return nil, err
		}
	}
	return summarised(text, prior[fold:]), nil
}

func summarised(text string, recent []Message) []Message {
	out := make([]Message, 0, len(recent)+1)
	out = append(out, Message{Role: "system", Content: SummaryPrefix + text})
	return append(out, recent...)
}

func (rt *Runtime) summaryModel(runModel string) string {
	if rt.cfg != nil {
		return limits.FirstNonEmpty(rt.cfg.Compression.Model, runModel, "echo")
	}
	return limits.FirstNonEmpty(runModel, "echo")
}
