package core

import (
	"context"
	"sort"
	"strings"
	"sync"
)

// Tool is one callable the model may request.
// Implementations are registered by name. The loop looks them up; it does not hard-code them.
//
// A tool may also implement:
//
//	Parameters() map[string]any  // JSON Schema for the arguments
//	Level() string               // user, group, tenant, org, or platform; used when security.toolLevels is on
//	RetrySafe() bool             // true lets a resumed run call it again
//
// The run's principal is on ctx: read it with IdentityFrom.
type Tool interface {
	Name() string
	Description() string
	Call(ctx context.Context, args map[string]any) (string, error)
}

var (
	toolMu sync.Mutex
	tools  = map[string]Tool{}
)

// RegisterTool adds a tool the loop can call by name.
// A later registration replaces an earlier one with the same name.
func RegisterTool(t Tool) {
	if t == nil || strings.TrimSpace(t.Name()) == "" {
		return
	}
	toolMu.Lock()
	defer toolMu.Unlock()
	tools[t.Name()] = t
}

// UnregisterTool removes a tool. Useful in tests or to drop a built-in.
func UnregisterTool(name string) {
	toolMu.Lock()
	defer toolMu.Unlock()
	delete(tools, name)
}

// LookupTool returns the tool registered under name.
func LookupTool(name string) (Tool, bool) {
	toolMu.Lock()
	defer toolMu.Unlock()
	t, ok := tools[name]
	return t, ok
}

// Tools returns every registered tool, sorted by name.
func Tools() []Tool {
	toolMu.Lock()
	defer toolMu.Unlock()
	out := make([]Tool, 0, len(tools))
	for _, t := range tools {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name() < out[j].Name() })
	return out
}

// Compactor shrinks context messages before a model call.
// It runs only when context is on and the message count is above the limit.
type Compactor interface {
	Compact(ctx context.Context, msgs []Message) ([]Message, error)
}

// CompressionOpener builds a compactor for one message limit.
type CompressionOpener func(limit int) Compactor

var compressions registry[CompressionOpener]

// RegisterCompression adds a compression strategy that config can select by name.
// A later registration replaces the same name.
func RegisterCompression(name string, open CompressionOpener) {
	if strings.TrimSpace(name) == "" || open == nil {
		return
	}
	compressions.set(name, open)
}

// LookupCompression returns the strategy registered under name.
func LookupCompression(name string) (CompressionOpener, bool) { return compressions.get(name) }

// UsageCounter computes token counts for one model call.
type UsageCounter interface {
	Count(ctx context.Context, req Completion, res CompletionResult) (Usage, error)
}

var usageCounters registry[UsageCounter]

// RegisterUsage adds a usage counter that config can select by name.
func RegisterUsage(name string, counter UsageCounter) {
	if strings.TrimSpace(name) == "" || counter == nil {
		return
	}
	usageCounters.set(name, counter)
}

// LookupUsage returns the counter registered under name.
func LookupUsage(name string) (UsageCounter, bool) { return usageCounters.get(name) }

// Processor keeps the queue moving until ctx is canceled.
// The built-in poller is registered as "poll". A host can register its own.
type Processor interface {
	Run(ctx context.Context) error
}

// Exec claims and executes one queued run. Runtime.ExecuteNext matches it.
type Exec func(ctx context.Context) error

// ProcessorOpener builds a processor from config.
type ProcessorOpener func(cfg Config, exec Exec) (Processor, error)

var processors registry[ProcessorOpener]

// RegisterProcessor adds a processor that runtime.driver can select by name.
func RegisterProcessor(name string, open ProcessorOpener) { processors.set(name, open) }

// LookupProcessor returns the processor registered under name.
func LookupProcessor(name string) (ProcessorOpener, bool) { return processors.get(name) }
