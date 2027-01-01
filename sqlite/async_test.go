package sqlite

import (
	"context"
	"database/sql"
	"github.com/Syluxso/lorn/core"
	"path/filepath"
	"testing"
)

func TestRenamesOldRunColumn(t *testing.T) {
	ctx := context.Background()
	dsn := filepath.Join(t.TempDir(), "async.db")
	db, err := sql.Open("sqlite", sqliteDSN(dsn))
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE runs (
		id TEXT PRIMARY KEY,
		kind TEXT NOT NULL,
		status TEXT NOT NULL,
		input TEXT NOT NULL,
		model TEXT NOT NULL DEFAULT '',
		organization_id TEXT NULL,
		tenant_id TEXT NULL,
		user_id TEXT NULL,
		error TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL DEFAULT (datetime('now'))
	)`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO runs (id, kind, status, input) VALUES ('old', 'agent', 'queued', 'hi')`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	s, err := OpenAsync(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rec, err := s.Get(ctx, core.Scope{}, "old")
	if err != nil {
		t.Fatal(err)
	}
	if rec.Invocation != "agent" {
		t.Fatalf("turn %q", rec.Invocation)
	}
}
