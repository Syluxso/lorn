// Package runtime is the optional long-running queue runtime.
// Import it only when a process should keep claiming and executing runs.
// The core lorn package does not import this package and does not start it.
package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Syluxso/lorn"
)

// Runtime keeps the queue moving until ctx is canceled.
// A user type can implement this and replace the built-in poller.
type Runtime interface {
	Run(ctx context.Context) error
}

// Exec claims and executes one queued run. lorn.Runtime.ExecuteNext matches it.
type Exec func(ctx context.Context) error

// Opener builds a processor from config. The built-in poller is registered as "poll".
type Opener func(cfg lorn.Config, exec Exec) (Runtime, error)

var (
	mu      sync.Mutex
	openers = map[string]Opener{}
)

func init() {
	Register("poll", func(cfg lorn.Config, exec Exec) (Runtime, error) {
		every, err := time.ParseDuration(cfg.Runtime.Interval)
		if err != nil {
			return nil, fmt.Errorf("lorn: runtime interval: %w", err)
		}
		if every <= 0 {
			every = 250 * time.Millisecond
		}
		return &Poller{Exec: exec, Async: cfg.Async.Driver, Interval: every}, nil
	})
}

// Register adds a processor that config can select by name.
// The built-in poller stays unused when config names this processor.
func Register(name string, open Opener) {
	mu.Lock()
	defer mu.Unlock()
	openers[strings.ToLower(name)] = open
}

func lookup(name string) (Opener, bool) {
	mu.Lock()
	defer mu.Unlock()
	open, ok := openers[strings.ToLower(name)]
	return open, ok
}

// Off reports that config leaves the processor disabled.
func Off(cfg lorn.Config) bool {
	switch strings.ToLower(strings.TrimSpace(cfg.Runtime.Driver)) {
	case "", "none":
		return true
	default:
		return false
	}
}

// Start builds the configured processor.
// Driver "none" returns a runtime whose Run returns immediately and does not open a queue.
// Driver "poll" uses the built-in poller. Kafka claim is the consumer. A database claim is the poll.
// Any other registered name replaces the built-in.
func Start(ctx context.Context, cfg lorn.Config, llm lorn.LLM) (Runtime, error) {
	if Off(cfg) {
		return idle{}, nil
	}
	name := strings.ToLower(strings.TrimSpace(cfg.Runtime.Driver))
	open, ok := lookup(name)
	if !ok {
		return nil, fmt.Errorf("lorn: unknown runtime %q", cfg.Runtime.Driver)
	}
	core, err := lorn.Open(ctx, cfg, llm)
	if err != nil {
		return nil, err
	}
	inner, err := open(cfg, core.ExecuteNext)
	if err != nil {
		_ = core.Close()
		return nil, err
	}
	return owned{Runtime: inner, close: core.Close}, nil
}

type owned struct {
	Runtime
	close func() error
}

func (o owned) Run(ctx context.Context) error {
	defer o.close()
	return o.Runtime.Run(ctx)
}

func (o owned) Close() error {
	if o.close == nil {
		return nil
	}
	return o.close()
}

type idle struct{}

func (idle) Run(context.Context) error { return nil }

// Poller is the built-in processor.
// A Kafka async driver blocks inside claim, so the loop is a consumer.
// Any other async driver claims, and sleeps for Interval when the queue is empty.
type Poller struct {
	Exec     Exec
	Async    string
	Interval time.Duration
}

// Run claims and executes until ctx is canceled.
func (p *Poller) Run(ctx context.Context) error {
	if p.Exec == nil {
		return fmt.Errorf("lorn: runtime has no exec")
	}
	wait := p.Interval
	if wait <= 0 {
		wait = 250 * time.Millisecond
	}
	if strings.EqualFold(strings.TrimSpace(p.Async), "kafka") {
		wait = 20 * time.Millisecond
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := p.Exec(ctx)
		if err == nil {
			continue
		}
		if err != lorn.ErrEmpty {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
