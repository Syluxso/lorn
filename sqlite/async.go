package sqlite

import (
	"context"
	"database/sql"

	_ "modernc.org/sqlite"

	"github.com/Syluxso/lorn/internal/runsql"
)

type sqliteColumn struct {
	name string
	decl string
}

func addSQLiteColumns(ctx context.Context, db *sql.DB, table string, cols []sqliteColumn) error {
	for _, col := range cols {
		var found string
		err := db.QueryRowContext(ctx, `SELECT name FROM pragma_table_info('`+table+`') WHERE name = ?`, col.name).Scan(&found)
		if err == nil {
			continue
		}
		if err != sql.ErrNoRows {
			return err
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE `+table+` ADD COLUMN `+col.name+` `+col.decl); err != nil {
			return err
		}
	}
	return nil
}

// Async is the SQLite queue. It is the default async driver.
// Every queue method comes from the shared run store, so it behaves like the Postgres queue.
type Async struct {
	*runsql.Store
	db *sql.DB
}

// OpenAsync opens or creates a SQLite queue.
func OpenAsync(ctx context.Context, dsn string) (*Async, error) {
	db, err := sql.Open("sqlite", sqliteDSN(dsn))
	if err != nil {
		return nil, err
	}
	s := &Async{Store: runsql.New(db, runsql.Dialect{Table: "runs"}), db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Async) hasColumn(ctx context.Context, name string) (bool, error) {
	var found string
	err := s.db.QueryRowContext(ctx, `SELECT name FROM pragma_table_info('runs') WHERE name = ?`, name).Scan(&found)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Async) renameColumn(ctx context.Context, oldName, newName string) error {
	hasOld, err := s.hasColumn(ctx, oldName)
	if err != nil || !hasOld {
		return err
	}
	hasNew, err := s.hasColumn(ctx, newName)
	if err != nil || hasNew {
		return err
	}
	_, err = s.db.ExecContext(ctx, `ALTER TABLE runs RENAME COLUMN `+oldName+` TO `+newName)
	return err
}

func (s *Async) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS runs (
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
    max_loops INTEGER NOT NULL DEFAULT 0,
    tool_policy TEXT NOT NULL DEFAULT '',
    entity_id TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    compression TEXT NOT NULL DEFAULT '',
    compression_limit INTEGER NOT NULL DEFAULT 0,
    usage_driver TEXT NOT NULL DEFAULT '',
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    parent_id TEXT NOT NULL DEFAULT '',
    parent_type TEXT NOT NULL DEFAULT '',
    inherited TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
)`)
	if err != nil {
		return err
	}
	for _, pair := range [][2]string{
		{"kind", "invocation"},
		{"turn", "invocation"},
		{"envelope", "mode"},
		{"tool_mode", "tool_policy"},
		{"compaction", "compression"},
		{"compaction_limit", "compression_limit"},
	} {
		if err := s.renameColumn(ctx, pair[0], pair[1]); err != nil {
			return err
		}
	}
	return s.addRunColumns(ctx)
}

func (s *Async) addRunColumns(ctx context.Context) error {
	for _, col := range []struct{ name, decl string }{
		{"mode", "TEXT NOT NULL DEFAULT ''"},
		{"context", "TEXT NOT NULL DEFAULT ''"},
		{"max_loops", "INTEGER NOT NULL DEFAULT 0"},
		{"tool_policy", "TEXT NOT NULL DEFAULT ''"},
		{"entity_id", "TEXT NOT NULL DEFAULT ''"},
		{"owner", "TEXT NOT NULL DEFAULT ''"},
		{"compression", "TEXT NOT NULL DEFAULT ''"},
		{"compression_limit", "INTEGER NOT NULL DEFAULT 0"},
		{"usage_driver", "TEXT NOT NULL DEFAULT ''"},
		{"input_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"output_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"total_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"parent_id", "TEXT NOT NULL DEFAULT ''"},
		{"parent_type", "TEXT NOT NULL DEFAULT ''"},
		{"inherited", "TEXT NOT NULL DEFAULT ''"},
		{"conversation_id", "TEXT NOT NULL DEFAULT ''"},
		{"depth", "INTEGER NOT NULL DEFAULT 0"},
		{"tree_id", "TEXT NOT NULL DEFAULT ''"},
		{"tree_calls", "INTEGER NOT NULL DEFAULT 0"},
		{"max_attempts", "INTEGER NOT NULL DEFAULT 3"},
		{"lease_seconds", "INTEGER NOT NULL DEFAULT 30"},
		{"lease_until", "INTEGER NOT NULL DEFAULT 0"},
		{"worker_id", "TEXT NOT NULL DEFAULT ''"},
		{"attempt", "INTEGER NOT NULL DEFAULT 0"},
		{"text_protocol", "INTEGER NOT NULL DEFAULT 0"},
		{"fence", "TEXT NOT NULL DEFAULT ''"},
		{"max_child_depth", "INTEGER NOT NULL DEFAULT 0"},
		{"max_children", "INTEGER NOT NULL DEFAULT 0"},
		{"tree_budget", "INTEGER NOT NULL DEFAULT 0"},
		{"caller_client", "TEXT NOT NULL DEFAULT ''"},
		{"caller_kind", "TEXT NOT NULL DEFAULT ''"},
		{"party", "TEXT NOT NULL DEFAULT ''"},
	} {
		var found string
		err := s.db.QueryRowContext(ctx, `SELECT name FROM pragma_table_info('runs') WHERE name = ?`, col.name).Scan(&found)
		if err == nil {
			continue
		}
		if err != sql.ErrNoRows {
			return err
		}
		if _, err := s.db.ExecContext(ctx, `ALTER TABLE runs ADD COLUMN `+col.name+` `+col.decl); err != nil {
			return err
		}
	}
	return nil
}

func sqliteDSN(dsn string) string {
	if dsn == "" {
		dsn = "lorn.db"
	}
	return "file:" + dsn + "?_pragma=busy_timeout(5000)"
}
