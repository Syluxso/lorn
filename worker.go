package lorn

import (
	"context"

	"github.com/Syluxso/lorn/internal/worker"
)

// Work runs the processor config names (runtime.driver) on this runtime until ctx ends.
// Driver none returns at once. "poll" is the built-in; RegisterProcessor adds others.
// A host that embeds Lorn calls this in its own goroutine to execute queued invocations.
func (rt *Runtime) Work(ctx context.Context) error {
	proc, err := worker.Open(*rt.cfg, rt.ExecuteNext)
	if err != nil {
		return err
	}
	return proc.Run(ctx)
}

// StartWorker opens a runtime from cfg and returns the configured processor.
// The runtime closes when the processor's Run returns.
// Driver none returns a processor that does nothing and opens no queue.
func StartWorker(ctx context.Context, cfg Config, llm LLM) (Processor, error) {
	if worker.Off(cfg) {
		return worker.Idle{}, nil
	}
	rt, err := Open(ctx, cfg, llm)
	if err != nil {
		return nil, err
	}
	proc, err := worker.Open(cfg, rt.ExecuteNext)
	if err != nil {
		_ = rt.Close()
		return nil, err
	}
	return owned{Processor: proc, close: rt.Close}, nil
}

type owned struct {
	Processor
	close func() error
}

func (o owned) Run(ctx context.Context) error {
	defer o.close()
	return o.Processor.Run(ctx)
}

// Close closes the runtime without running.
func (o owned) Close() error { return o.close() }
