package postgres

import (
	"context"
	"database/sql"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Syluxso/lorn/internal/memsql"
)

// Memory stores steps, conversation history, conversation records and summaries in Postgres.
// Every method comes from the shared memory store, so it behaves like the SQLite store.
type Memory struct {
	*memsql.Store
	db *sql.DB
}

// OpenMemory opens a Postgres step store and creates the tables.
func OpenMemory(ctx context.Context, dsn string) (*Memory, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	m := &Memory{Store: memsql.New(db, memsql.Dialect{Prefix: "lorn_", Dollar: true, Greatest: "GREATEST", Share: true}), db: db}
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
CREATE TABLE IF NOT EXISTS lorn_steps (
    id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL,
    seq INT NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    model TEXT NOT NULL,
    user_id TEXT NOT NULL DEFAULT '',
    entity_id TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    total_tokens INT NOT NULL DEFAULT 0,
    UNIQUE (turn_id, seq)
)`)
	if err != nil {
		return err
	}
	_, err = m.db.ExecContext(ctx, `
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS user_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS entity_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS owner TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS input_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS output_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS total_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS tool_calls TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS call_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS caller_client TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS caller_kind TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_steps ADD COLUMN IF NOT EXISTS attempt INT NOT NULL DEFAULT 0;
`)
	return err
}

func (m *Memory) migrateContext(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS lorn_context_msgs (
    id BIGSERIAL PRIMARY KEY,
    turn_id TEXT NOT NULL,
    turn_name TEXT NOT NULL,
    seq INT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    tenant TEXT NOT NULL DEFAULT ''
)`)
	if err != nil {
		return err
	}
	_, err = m.db.ExecContext(ctx, `
ALTER TABLE lorn_context_msgs ADD COLUMN IF NOT EXISTS tenant TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_context_msgs ADD COLUMN IF NOT EXISTS conversation_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_context_msgs ADD COLUMN IF NOT EXISTS organization_id TEXT NOT NULL DEFAULT '';
ALTER TABLE lorn_context_msgs ADD COLUMN IF NOT EXISTS user_id TEXT NOT NULL DEFAULT '';
`)
	return err
}

func (m *Memory) migrateConversations(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS lorn_step_fences (
    turn_id TEXT PRIMARY KEY,
    attempt INT NOT NULL
);
CREATE TABLE IF NOT EXISTS lorn_conversations (
    id TEXT NOT NULL,
    organization_id TEXT NOT NULL DEFAULT '',
    tenant_id TEXT NOT NULL DEFAULT '',
    user_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    last_invocation_id TEXT NOT NULL DEFAULT '',
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (id, organization_id, tenant_id, user_id)
);
CREATE TABLE IF NOT EXISTS lorn_conversation_summaries (
    conversation_id TEXT NOT NULL,
    organization_id TEXT NOT NULL DEFAULT '',
    tenant_id TEXT NOT NULL DEFAULT '',
    user_id TEXT NOT NULL DEFAULT '',
    text TEXT NOT NULL,
    covered INT NOT NULL,
    PRIMARY KEY (conversation_id, organization_id, tenant_id, user_id)
);
`)
	return err
}
