package lorn

import (
	"context"
	"os"
	"testing"

	_ "github.com/Syluxso/lorn/postgres"
)

func TestConfigSelectsPostgres(t *testing.T) {
	dsn := os.Getenv("LORN_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LORN_POSTGRES_DSN to run the postgres driver")
	}
	cfg := testConfig(t)
	cfg.Memory.Driver = "postgres"
	cfg.Memory.DSN = dsn
	ctx := context.Background()
	rt, err := Open(ctx, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(ctx, EnqueueRequest{Input: "via-config"})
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
	if turn.Status != "completed" || turn.Steps[0].Content != "via-config" {
		t.Fatalf("turn %+v", turn)
	}
}
