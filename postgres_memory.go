package lorn

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgresMemory stores steps in Postgres.
type PostgresMemory struct {
	db *sql.DB
}

// OpenPostgresMemory opens a Postgres step store and creates the table.
func OpenPostgresMemory(ctx context.Context, dsn string) (*PostgresMemory, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	m := &PostgresMemory{db: db}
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
func (m *PostgresMemory) Close() error { return m.db.Close() }

func (m *PostgresMemory) migrate(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS lorn_steps (
    id TEXT PRIMARY KEY,
    turn_id TEXT NOT NULL,
    seq INT NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    model TEXT NOT NULL,
    UNIQUE (turn_id, seq)
)`)
	return err
}

// AppendStep stores one step.
func (m *PostgresMemory) AppendStep(ctx context.Context, step StepRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO lorn_steps (id, turn_id, seq, name, role, content, model)
VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		step.ID, step.TurnID, step.Seq, step.Name, step.Role, step.Content, step.Model)
	if err != nil {
		return fmt.Errorf("lorn: postgres step: %w", err)
	}
	return nil
}

// Steps lists steps for one turn in order.
func (m *PostgresMemory) Steps(ctx context.Context, turnID string) ([]StepRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, turn_id, seq, name, role, content, model
FROM lorn_steps WHERE turn_id = $1 ORDER BY seq`, turnID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StepRecord
	for rows.Next() {
		var s StepRecord
		if err := rows.Scan(&s.ID, &s.TurnID, &s.Seq, &s.Name, &s.Role, &s.Content, &s.Model); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (m *PostgresMemory) migrateContext(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS lorn_context_msgs (
    id BIGSERIAL PRIMARY KEY,
    turn_id TEXT NOT NULL,
    turn_name TEXT NOT NULL,
    seq INT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL
)`)
	return err
}

// Prior returns earlier messages for the same turn name.
func (m *PostgresMemory) Prior(ctx context.Context, turnName, exceptTurnID string) ([]Message, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT role, content FROM lorn_context_msgs
WHERE turn_name = $1 AND turn_id <> $2
ORDER BY id`, turnName, exceptTurnID)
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
func (m *PostgresMemory) Remember(ctx context.Context, turnName, turnID string, msgs []Message) error {
	for i, msg := range msgs {
		if _, err := m.db.ExecContext(ctx, `
INSERT INTO lorn_context_msgs (turn_id, turn_name, seq, role, content)
VALUES ($1, $2, $3, $4, $5)`, turnID, turnName, i, msg.Role, msg.Content); err != nil {
			return fmt.Errorf("lorn: postgres context: %w", err)
		}
	}
	return nil
}
