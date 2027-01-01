package lorn

import (
	"context"
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

// SQLiteMemory is the default memory driver.
type SQLiteMemory struct {
	db *sql.DB
}

// OpenSQLiteMemory opens or creates a SQLite step store.
func OpenSQLiteMemory(ctx context.Context, dsn string) (*SQLiteMemory, error) {
	db, err := sql.Open("sqlite", sqliteDSN(dsn))
	if err != nil {
		return nil, err
	}
	m := &SQLiteMemory{db: db}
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
func (m *SQLiteMemory) Close() error { return m.db.Close() }

func (m *SQLiteMemory) migrate(ctx context.Context) error {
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
	})
}

// AppendStep stores one step.
func (m *SQLiteMemory) AppendStep(ctx context.Context, step StepRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO steps (id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		step.ID, step.InvocationID, step.Seq, step.Name, step.Role, step.Content, step.Model, step.UserID, step.EntityID, encodeOwner(step.Owner), step.Usage.Input, step.Usage.Output, step.Usage.Total, encodeCalls(step.ToolCalls), step.CallID, step.CallerClient, step.CallerKind)
	if err != nil {
		return fmt.Errorf("lorn: sqlite step: %w", err)
	}
	return nil
}

// Steps lists steps for one turn in order.
func (m *SQLiteMemory) Steps(ctx context.Context, scope Scope, turnID string) ([]StepRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind
FROM steps WHERE turn_id = ? ORDER BY seq`, turnID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StepRecord
	for rows.Next() {
		var s StepRecord
		var owner, calls string
		if err := rows.Scan(&s.ID, &s.InvocationID, &s.Seq, &s.Name, &s.Role, &s.Content, &s.Model, &s.UserID, &s.EntityID, &owner, &s.Usage.Input, &s.Usage.Output, &s.Usage.Total, &calls, &s.CallID, &s.CallerClient, &s.CallerKind); err != nil {
			return nil, err
		}
		s.Owner = decodeOwner(owner)
		s.ToolCalls = decodeCalls(calls)
		if scope.Limited && !scope.Operator && s.UserID != "" && s.UserID != scope.UserID {
			continue
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (m *SQLiteMemory) migrateContext(ctx context.Context) error {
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

// Prior returns earlier messages for the same conversation and scope.
func (m *SQLiteMemory) Prior(ctx context.Context, scope Scope, conversationID, exceptInvocationID string) ([]Message, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT role, content FROM context_msgs
WHERE conversation_id = ? AND organization_id = ? AND tenant = ? AND user_id = ? AND turn_id != ?
ORDER BY id`, conversationID, scope.OrganizationID, scope.TenantID, scope.UserID, exceptInvocationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		var msg Message
		if err := rows.Scan(&msg.Role, &msg.Content); err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, rows.Err()
}

// Remember stores messages for a later turn with context on.
func (m *SQLiteMemory) Remember(ctx context.Context, scope Scope, conversationID, turnID string, msgs []Message) error {
	for i, msg := range msgs {
		if _, err := m.db.ExecContext(ctx, `
INSERT INTO context_msgs (turn_id, turn_name, seq, role, content, tenant, conversation_id, organization_id, user_id)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, turnID, conversationID, i, msg.Role, msg.Content, scope.TenantID, conversationID, scope.OrganizationID, scope.UserID); err != nil {
			return fmt.Errorf("lorn: sqlite context: %w", err)
		}
	}
	return nil
}
