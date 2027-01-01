package worker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/internal/worker"
	_ "github.com/Syluxso/lorn/sqlite"
)

func testConfig(t *testing.T) lorn.Config {
	t.Helper()
	cfg := lorn.DefaultConfig()
	cfg.Async.DSN = t.TempDir() + "/async.db"
	cfg.Memory.DSN = t.TempDir() + "/memory.db"
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	return cfg
}

func TestProcessorOffByDefault(t *testing.T) {
	cfg := lorn.DefaultConfig()
	if cfg.Runtime.Driver != "none" || !worker.Off(cfg) {
		t.Fatalf("processor %+v", cfg.Runtime)
	}
	proc, err := lorn.StartWorker(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPollerExecutesOneThenStops(t *testing.T) {
	ctx := context.Background()
	rt, err := lorn.Open(ctx, testConfig(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "queued"})
	if err != nil {
		t.Fatal(err)
	}
	inv, err := rt.Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if inv.Status == "completed" {
		t.Fatal("enqueue executed the run")
	}
	p := &worker.Poller{Exec: rt.ExecuteNext, Async: "sqlite", Interval: 10 * time.Millisecond}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.Run(runCtx) }()
	deadline := time.Now().Add(15 * time.Second) // the loop stops at success; CI's Windows disks are slow
	for time.Now().Before(deadline) {
		inv, err = rt.Get(ctx, lorn.Scope{}, id)
		if err == nil && inv.Status == "completed" && len(inv.Steps) == 1 && inv.Steps[0].Content == "queued" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stop %v", err)
	}
	if inv.Status != "completed" {
		t.Fatalf("invocation %+v", inv)
	}
}

func TestRuntimeWorkUsesThisRuntime(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Runtime.Driver = "poll"
	cfg.Runtime.Interval = "10ms"
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "host worker"})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- rt.Work(runCtx) }()
	var inv lorn.Invocation
	deadline := time.Now().Add(15 * time.Second) // the loop stops at success; CI's Windows disks are slow
	for time.Now().Before(deadline) {
		inv, err = rt.Get(ctx, lorn.Scope{}, id)
		if err == nil && inv.Status == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done
	if inv.Status != "completed" {
		t.Fatalf("invocation %+v", inv)
	}
}

func TestCustomProcessorReplacesBuiltIn(t *testing.T) {
	var ran bool
	lorn.RegisterProcessor("mine", func(lorn.Config, lorn.Exec) (lorn.Processor, error) {
		return runner(func(context.Context) error {
			ran = true
			return nil
		}), nil
	})
	cfg := testConfig(t)
	cfg.Runtime.Driver = "mine"
	proc, err := lorn.StartWorker(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := proc.(*worker.Poller); ok {
		t.Fatal("built-in poller was selected")
	}
	if err := proc.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !ran {
		t.Fatal("custom processor did not run")
	}
}

func TestKafkaPollerIsConsumer(t *testing.T) {
	p := &worker.Poller{Exec: func(context.Context) error { return lorn.ErrEmpty }, Async: "kafka", Interval: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

type runner func(context.Context) error

func (r runner) Run(ctx context.Context) error { return r(ctx) }
