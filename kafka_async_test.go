package lorn

import (
	"context"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestKafkaTurn(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	ctx := context.Background()
	t.Setenv("LORN_QUEUE_KEY", "test-queue-key")
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "lorn-test"
	cfg.Invocations["agent"] = InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	cfg.Steps["reply"] = StepSpec{}
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	defer rt.async.(interface{ Close() error }).Close()

	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "via-kafka"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" || len(turn.Steps) != 1 || turn.Steps[0].Content != "via-kafka" {
		t.Fatalf("turn %+v", turn)
	}
	trace, err := rt.Trace(ctx, Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if trace.RunID != id || trace.Status != "completed" {
		t.Fatalf("trace %+v", trace)
	}
}
