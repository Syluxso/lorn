package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Syluxso/lorn"
)

func TestProcessorOffByDefault(t *testing.T) {
	cfg := lorn.DefaultConfig()
	if cfg.Runtime.Driver != "none" || !Off(cfg) {
		t.Fatalf("processor %+v", cfg.Runtime)
	}
	rt, err := Start(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := rt.(idle); !ok {
		t.Fatalf("default runtime %T", rt)
	}
	if err := rt.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPollerExecutesOneThenStops(t *testing.T) {
	ctx := context.Background()
	cfg := lorn.DefaultConfig()
	cfg.Async.DSN = t.TempDir() + "/async.db"
	cfg.Memory.DSN = t.TempDir() + "/memory.db"
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	core, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Close() })
	id, err := core.Enqueue(ctx, lorn.EnqueueRequest{Input: "queued"})
	if err != nil {
		t.Fatal(err)
	}
	turn, err := core.Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status == "completed" {
		t.Fatal("enqueue executed the run")
	}
	p := &Poller{Exec: core.ExecuteNext, Async: "sqlite", Interval: 10 * time.Millisecond}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.Run(runCtx) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		turn, err = core.Get(ctx, lorn.Scope{}, id)
		if err == nil && turn.Status == "completed" && len(turn.Steps) == 1 && turn.Steps[0].Content == "queued" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stop %v", err)
	}
	if turn.Status != "completed" {
		t.Fatalf("turn %+v", turn)
	}
}

func TestCustomProcessorReplacesBuiltIn(t *testing.T) {
	var ran bool
	Register("mine", func(lorn.Config, Exec) (Runtime, error) {
		return runner(func(context.Context) error {
			ran = true
			return nil
		}), nil
	})
	cfg := lorn.DefaultConfig()
	cfg.Runtime.Driver = "mine"
	cfg.Async.DSN = t.TempDir() + "/async.db"
	cfg.Memory.DSN = t.TempDir() + "/memory.db"
	rt, err := Start(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if c, ok := rt.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	})
	if _, ok := rt.(*Poller); ok {
		t.Fatal("built-in poller was selected")
	}
	if err := rt.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !ran {
		t.Fatal("custom runtime did not run")
	}
}

func TestKafkaPollerIsConsumer(t *testing.T) {
	p := &Poller{Exec: func(context.Context) error { return lorn.ErrEmpty }, Async: "kafka", Interval: time.Second}
	if p.Async != "kafka" {
		t.Fatal(p.Async)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

type runner func(context.Context) error

func (r runner) Run(ctx context.Context) error { return r(ctx) }
