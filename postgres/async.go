package postgres

import (
	"context"
	"database/sql"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Syluxso/lorn/internal/runsql"
)

// Async is the Postgres queue. Workers on any host claim with FOR UPDATE SKIP LOCKED,
// so two workers never take the same run. Every queue method comes from the shared
// run store, so leases, attempt fencing, scope, children and cancel behave like SQLite.
type Async struct {
	*runsql.Store
	db *sql.DB
}

// OpenAsync opens a Postgres queue and creates the lorn_runs table.
func OpenAsync(ctx context.Context, dsn string) (*Async, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	a := &Async{Store: runsql.New(db, runsql.Dialect{Table: "lorn_runs", Dollar: true, Lock: true}), db: db}
	if err := a.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return a, nil
}

func (a *Async) migrate(ctx context.Context) error {
	_, err := a.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS lorn_runs (
    id TEXT PRIMARY KEY,
    invocation TEXT NOT NULL,
    status TEXT NOT NULL,
    input TEXT NOT NULL,
    model TEXT NOT NULL DEFAULT '',
    organization_id TEXT NULL,
    tenant_id TEXT NULL,
    user_id TEXT NULL,
    error TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL DEFAULT '',
    context TEXT NOT NULL DEFAULT '',
    max_loops INT NOT NULL DEFAULT 0,
    tool_policy TEXT NOT NULL DEFAULT '',
    entity_id TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    compression TEXT NOT NULL DEFAULT '',
    compression_limit INT NOT NULL DEFAULT 0,
    usage_driver TEXT NOT NULL DEFAULT '',
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    total_tokens INT NOT NULL DEFAULT 0,
    parent_id TEXT NOT NULL DEFAULT '',
    parent_type TEXT NOT NULL DEFAULT '',
    inherited TEXT NOT NULL DEFAULT '',
    conversation_id TEXT NOT NULL DEFAULT '',
    depth INT NOT NULL DEFAULT 0,
    tree_id TEXT NOT NULL DEFAULT '',
    tree_calls INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    lease_seconds INT NOT NULL DEFAULT 30,
    lease_until BIGINT NOT NULL DEFAULT 0,
    worker_id TEXT NOT NULL DEFAULT '',
    attempt INT NOT NULL DEFAULT 0,
    text_protocol INT NOT NULL DEFAULT 0,
    fence TEXT NOT NULL DEFAULT '',
    max_child_depth INT NOT NULL DEFAULT 0,
    max_children INT NOT NULL DEFAULT 0,
    tree_budget INT NOT NULL DEFAULT 0,
    caller_client TEXT NOT NULL DEFAULT '',
    caller_kind TEXT NOT NULL DEFAULT '',
    party TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS lorn_runs_claim ON lorn_runs (status, created_at, id);
CREATE INDEX IF NOT EXISTS lorn_runs_parent ON lorn_runs (parent_id);
`)
	return err
}
