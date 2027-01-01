package postgres

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
)

// Memory stores steps in Postgres.
type Memory struct {
	db *sql.DB
}

// OpenMemory opens a Postgres step store and creates the table.
func OpenMemory(ctx context.Context, dsn string) (*Memory, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	m := &Memory{db: db}
	if err := m.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := m.migrateContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return m, nil
}

// Close closes the database.
func (m *Memory) Close() error { return m.db.Close() }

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
`)
	return err
}

// AppendStep stores one step.
func (m *Memory) AppendStep(ctx context.Context, step core.StepRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO lorn_steps (id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)`,
		step.ID, step.InvocationID, step.Seq, step.Name, step.Role, step.Content, step.Model, step.UserID, step.EntityID, codec.EncodeOwner(step.Owner), step.Usage.Input, step.Usage.Output, step.Usage.Total, codec.EncodeCalls(step.ToolCalls), step.CallID, step.CallerClient, step.CallerKind)
	if err != nil {
		return fmt.Errorf("lorn: postgres step: %w", err)
	}
	return nil
}

// Steps lists steps for one turn in order.
func (m *Memory) Steps(ctx context.Context, scope core.Scope, turnID string) ([]core.StepRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind
FROM lorn_steps WHERE turn_id = $1 ORDER BY seq`, turnID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.StepRecord
	for rows.Next() {
		var s core.StepRecord
		var owner, calls string
		if err := rows.Scan(&s.ID, &s.InvocationID, &s.Seq, &s.Name, &s.Role, &s.Content, &s.Model, &s.UserID, &s.EntityID, &owner, &s.Usage.Input, &s.Usage.Output, &s.Usage.Total, &calls, &s.CallID, &s.CallerClient, &s.CallerKind); err != nil {
			return nil, err
		}
		s.Owner = codec.DecodeOwner(owner)
		s.ToolCalls = codec.DecodeCalls(calls)
		if scope.Limited && !scope.Operator && s.UserID != "" && s.UserID != scope.UserID {
			continue
		}
		out = append(out, s)
	}
	return out, rows.Err()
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

// Prior returns earlier messages for the same conversation and scope.
func (m *Memory) Prior(ctx context.Context, scope core.Scope, conversationID, exceptInvocationID string) ([]core.Message, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT role, content FROM lorn_context_msgs
WHERE conversation_id = $1 AND organization_id = $2 AND tenant = $3 AND user_id = $4 AND turn_id <> $5
ORDER BY id`, conversationID, scope.OrganizationID, scope.TenantID, scope.UserID, exceptInvocationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Message
	for rows.Next() {
		var msg core.Message
		if err := rows.Scan(&msg.Role, &msg.Content); err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

// Remember stores messages for a later turn with context on.
func (m *Memory) Remember(ctx context.Context, scope core.Scope, conversationID, turnID string, msgs []core.Message) error {
	for i, msg := range msgs {
		if _, err := m.db.ExecContext(ctx, `
INSERT INTO lorn_context_msgs (turn_id, turn_name, seq, role, content, tenant, conversation_id, organization_id, user_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, turnID, conversationID, i, msg.Role, msg.Content, scope.TenantID, conversationID, scope.OrganizationID, scope.UserID); err != nil {
			return fmt.Errorf("lorn: postgres context: %w", err)
		}
	}
	return nil
}
