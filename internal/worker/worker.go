// Package worker is Lorn's built-in queue processor.
//
// It registers "poll" with core. The lorn facade starts it through StartWorker and Runtime.Work.
package worker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Syluxso/lorn/core"
)

func init() {
	core.RegisterProcessor("poll", func(cfg core.Config, exec core.Exec) (core.Processor, error) {
		every := 250 * time.Millisecond
		if raw := strings.TrimSpace(cfg.Runtime.Interval); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil {
				return nil, fmt.Errorf("lorn: runtime interval: %w", err)
			}
			if d > 0 {
				every = d
			}
		}
		return &Poller{Exec: exec, Async: cfg.Async.Driver, Interval: every}, nil
	})
}

// Off reports that config leaves the processor disabled.
func Off(cfg core.Config) bool {
	switch strings.ToLower(strings.TrimSpace(cfg.Runtime.Driver)) {
	case "", "none":
		return true
	default:
		return false
	}
}

// Open builds the processor config names. Driver none returns one whose Run returns at once.
func Open(cfg core.Config, exec core.Exec) (core.Processor, error) {
	if Off(cfg) {
		return Idle{}, nil
	}
	open, ok := core.LookupProcessor(cfg.Runtime.Driver)
	if !ok {
		return nil, fmt.Errorf("lorn: unknown runtime %q", cfg.Runtime.Driver)
	}
	return open(cfg, exec)
}

// Idle is the processor for runtime.driver none.
type Idle struct{}

// Run returns immediately.
func (Idle) Run(context.Context) error { return nil }

// Poller is the built-in processor.
// A Kafka async driver blocks inside claim, so the loop is a consumer.
// Any other async driver claims, and sleeps for Interval when the queue is empty.
type Poller struct {
	Exec     core.Exec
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
		if err != core.ErrEmpty {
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
