package kafka_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/internal/codec"
	"github.com/Syluxso/lorn/kafka"
	_ "github.com/Syluxso/lorn/sqlite"
)

// testConfig is a two-step echo config on SQLite files in a temp dir.
func testConfig(t *testing.T) lorn.Config {
	t.Helper()
	dir := t.TempDir()
	cfg := lorn.DefaultConfig()
	cfg.Async.DSN = filepath.Join(dir, "async.db")
	cfg.Memory.DSN = filepath.Join(dir, "memory.db")
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"draft", "review"}}
	cfg.Steps["draft"] = lorn.StepSpec{Model: "echo-draft"}
	cfg.Steps["review"] = lorn.StepSpec{Model: "echo-review"}
	return cfg
}

func TestKafkaTurn(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)

	ctx := context.Background()
	t.Setenv("LORN_QUEUE_KEY", "test-queue-key")
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "lorn-test"
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	cfg.Steps["reply"] = lorn.StepSpec{}
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })

	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "via-kafka"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" || len(turn.Steps) != 1 || turn.Steps[0].Content != "via-kafka" {
		t.Fatalf("turn %+v", turn)
	}
	trace, err := rt.Trace(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if trace.RunID != id || trace.Status != "completed" {
		t.Fatalf("trace %+v", trace)
	}
}

func TestKafkaIdentityRoundTrip(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)
	t.Setenv("LORN_QUEUE_KEY", "round-key")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "round"
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id := lorn.Identity{UserID: "bob", Caller: lorn.Caller{ClientID: "c", Kind: "user"}}
	runID, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "k", Identity: id})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := rt.Async().Get(ctx, lorn.Scope{}, runID)
	if err != nil || rec.UserID != "bob" || rec.CallerKind != "user" {
		t.Fatalf("rec %+v %v", rec, err)
	}
}

func TestKafkaRejectsMissingKeyAndBadRecords(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)
	t.Setenv("LORN_QUEUE_KEY", "")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	if _, err := lorn.Open(ctx, cfg, nil); err == nil || !strings.Contains(err.Error(), "LORN_QUEUE_KEY") {
		t.Fatalf("open %v", err)
	}
	t.Setenv("LORN_QUEUE_KEY", "queue-key")
	cfg.Async.Group = "bad-records"
	rt, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic("lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("not-json")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	id, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "good"})
	if err != nil {
		t.Fatal(err)
	}
	k := rt.Async().(*kafka.Queue)
	saved, err := k.Store().Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	saved.Input = "changed"
	if _, err := k.Store().DB().Exec(`UPDATE runs SET input = 'changed', party = ? WHERE id = ?`, codec.EncodeParty(saved), id); err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	rec, err := rt.Async().Get(ctx, lorn.Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Status != "queued" {
		t.Fatalf("altered status %s", rec.Status)
	}
	if _, err := k.Store().DB().Exec(`UPDATE runs SET input = 'good' WHERE id = ?`, id); err != nil {
		t.Fatal(err)
	}
	// The signed message was set aside. A new enqueue must still run.
	next, err := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "next"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := rt.Get(ctx, lorn.Scope{}, next)
	if err != nil || got.Status != "completed" || got.Steps[0].Content != "next" {
		t.Fatalf("next %+v %v", got, err)
	}
}

func TestKafkaSharedStoreAcrossOpen(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)
	t.Setenv("LORN_QUEUE_KEY", "shared-key")
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = strings.Join(cluster.ListenAddrs(), ",")
	cfg.Async.Topic = "lorn.runs"
	cfg.Async.Group = "producer"
	cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
	a, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := a.Enqueue(ctx, lorn.EnqueueRequest{Input: "shared", Identity: lorn.Identity{UserID: "bob"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	cfg.Async.Group = "worker"
	b, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	seen, err := b.Get(ctx, lorn.Scope{}, id)
	if err != nil || seen.Status != "queued" || seen.UserID != "bob" {
		t.Fatalf("restart %+v %v", seen, err)
	}
	if err := b.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Async.Group = "reader"
	c, err := lorn.Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	final, err := c.Get(ctx, lorn.Scope{}, id)
	if err != nil || final.Status != "completed" || final.Input != "shared" {
		t.Fatalf("final %+v %v", final, err)
	}
}

func TestKafkaNeedsBrokers(t *testing.T) {
	cfg := testConfig(t)
	cfg.Async.Driver = "kafka"
	cfg.Async.Brokers = " "
	_, err := lorn.Open(context.Background(), cfg, nil)
	if err == nil || !strings.Contains(err.Error(), "needs brokers") {
		t.Fatalf("got %v", err)
	}
}
