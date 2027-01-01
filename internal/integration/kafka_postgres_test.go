package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/internal/pgtest"
	"github.com/Syluxso/lorn/kafka"
	_ "github.com/Syluxso/lorn/postgres"
)

// LORN-68: Kafka with a Postgres store works across two processes with separate working directories.
func TestKafkaWithPostgresStoreAcrossHosts(t *testing.T) {
	dsn := pgtest.DSN(t)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "lorn.runs"))
	if err != nil {
		t.Fatal(err)
	}
	// Cleanups run last-in first-out, so the runtimes close before the cluster does.
	t.Cleanup(cluster.Close)
	t.Setenv("LORN_QUEUE_KEY", "test-queue-key")
	ctx := context.Background()
	open := func(dir, group string) *lorn.Runtime {
		t.Chdir(dir)
		cfg := lorn.DefaultConfig()
		cfg.Invocations["agent"] = lorn.InvocationSpec{Model: "echo", Steps: []string{"reply"}}
		cfg.Steps["reply"] = lorn.StepSpec{}
		cfg.Async = lorn.DriverConfig{Driver: "kafka", Brokers: strings.Join(cluster.ListenAddrs(), ","), Topic: "lorn.runs", Group: group, DSN: dsn}
		cfg.Memory = lorn.DriverConfig{Driver: "postgres", DSN: dsn}
		rt, err := lorn.Open(ctx, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rt.Close() })
		return rt
	}
	dirA, dirB := t.TempDir(), t.TempDir()
	front := open(dirA, "front-only")
	worker := open(dirB, "workers")

	id, err := front.Enqueue(ctx, lorn.EnqueueRequest{Input: "across hosts"})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ExecuteUntilEmpty(ctx); err != nil {
		t.Fatal(err)
	}
	inv, err := front.Get(ctx, lorn.Scope{}, id)
	if err != nil || inv.Status != "completed" || len(inv.Steps) != 1 || inv.Steps[0].Content != "across hosts" {
		t.Fatalf("front sees %+v %v", inv, err)
	}
	for _, dir := range []string{dirA, dirB} {
		files, _ := filepath.Glob(filepath.Join(dir, "*.db"))
		if len(files) != 0 {
			t.Fatalf("a SQLite file was made in %s: %v", dir, files)
		}
	}
	if _, err := os.Stat(filepath.Join(dirB, "lorn-async.db")); err == nil {
		t.Fatal("worker used a local run store")
	}
	if kafka.StoreKind(lorn.DriverConfig{DSN: dsn}) != "postgres" {
		t.Fatal("a postgres dsn did not pick the postgres store")
	}
}
