package sqlite

import (
	"context"
	"database/sql"

	_ "modernc.org/sqlite"

	"github.com/Syluxso/lorn/internal/memsql"
)

// Memory is the SQLite step and conversation store. It is the default memory driver.
// Every method comes from the shared memory store, so it behaves like the Postgres store.
type Memory struct {
	*memsql.Store
	db *sql.DB
}

// OpenMemory opens or creates a SQLite step store.
func OpenMemory(ctx context.Context, dsn string) (*Memory, error) {
	db, err := sql.Open("sqlite", sqliteDSN(dsn))
	if err != nil {
		return nil, err
	}
	m := &Memory{Store: memsql.New(db, memsql.Dialect{Greatest: "MAX"}), db: db}
	for _, step := range []func(context.Context) error{m.migrate, m.migrateContext, m.migrateConversations} {
		if err := step(ctx); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return m, nil
}

func (m *Memory) migrate(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS steps (
    id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    model TEXT NOT NULL,
    user_id TEXT NOT NULL DEFAULT '',
    entity_id TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    UNIQUE (turn_id, seq)
)`)
	if err != nil {
		return err
	}
	return addSQLiteColumns(ctx, m.db, "steps", []sqliteColumn{
		{"user_id", "TEXT NOT NULL DEFAULT ''"},
		{"entity_id", "TEXT NOT NULL DEFAULT ''"},
		{"owner", "TEXT NOT NULL DEFAULT ''"},
		{"input_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"output_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"total_tokens", "INTEGER NOT NULL DEFAULT 0"},
		{"tool_calls", "TEXT NOT NULL DEFAULT ''"},
		{"call_id", "TEXT NOT NULL DEFAULT ''"},
		{"caller_client", "TEXT NOT NULL DEFAULT ''"},
		{"caller_kind", "TEXT NOT NULL DEFAULT ''"},
		{"attempt", "INTEGER NOT NULL DEFAULT 0"},
	})
}

func (m *Memory) migrateContext(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS context_msgs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id TEXT NOT NULL,
    turn_name TEXT NOT NULL,
    seq INTEGER NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    tenant TEXT NOT NULL DEFAULT ''
)`)
	if err != nil {
		return err
	}
	return addSQLiteColumns(ctx, m.db, "context_msgs", []sqliteColumn{
		{"tenant", "TEXT NOT NULL DEFAULT ''"},
		{"conversation_id", "TEXT NOT NULL DEFAULT ''"},
		{"organization_id", "TEXT NOT NULL DEFAULT ''"},
		{"user_id", "TEXT NOT NULL DEFAULT ''"},
	})
}

func (m *Memory) migrateConversations(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS step_fences (
    turn_id TEXT PRIMARY KEY,
    attempt INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS conversations (
    id TEXT NOT NULL,
    organization_id TEXT NOT NULL DEFAULT '',
    tenant_id TEXT NOT NULL DEFAULT '',
    user_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    last_invocation_id TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (id, organization_id, tenant_id, user_id)
);
CREATE TABLE IF NOT EXISTS conversation_summaries (
    conversation_id TEXT NOT NULL,
    organization_id TEXT NOT NULL DEFAULT '',
    tenant_id TEXT NOT NULL DEFAULT '',
    user_id TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL,
    covered INTEGER NOT NULL,
    PRIMARY KEY (conversation_id, organization_id, tenant_id, user_id)
)`)
	return err
}
