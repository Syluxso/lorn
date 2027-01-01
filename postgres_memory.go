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
