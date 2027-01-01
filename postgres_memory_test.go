package lorn

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
)

func TestPostgresMemoryDriver(t *testing.T) {
	dsn := os.Getenv("LORN_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set LORN_POSTGRES_DSN to run the postgres driver")
	}
	ctx := context.Background()
	mem, err := OpenPostgresMemory(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	turnID := uuid.NewString()
	step := StepRecord{
		ID: uuid.NewString(), TurnID: turnID, Seq: 1, Name: "reply",
		Role: "assistant", Content: "stored", Model: "echo",
	}
	if err := mem.AppendStep(ctx, step); err != nil {
		t.Fatal(err)
	}
	got, err := mem.Steps(ctx, turnID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Content != "stored" {
		t.Fatalf("steps %+v", got)
	}
}
