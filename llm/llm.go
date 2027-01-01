// Package llm is Lorn's model router and its model drivers.
//
// It registers the drivers echo, openai, grok (xAI), and claude (Anthropic) with core,
// and Router sends each call to the driver the live config names.
// It imports only the standard library.
package llm

import (
	"context"

	"github.com/Syluxso/lorn/core"
)

// Echo repeats the last user message. It is the default local model.
type Echo struct{}

// Complete returns the last user message and the requested model name.
func (Echo) Complete(_ context.Context, req core.Completion) (core.CompletionResult, error) {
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
	return core.CompletionResult{Text: text, Model: model}, nil
}
