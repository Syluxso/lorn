package lorn

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// PostgresMemory stores turns in Postgres.
type PostgresMemory struct {
	db *sql.DB
}

// OpenPostgresMemory opens a Postgres turn store and creates the table.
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
CREATE TABLE IF NOT EXISTS lorn_turns (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    seq INT NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    model TEXT NOT NULL,
    UNIQUE (run_id, seq)
)`)
	return err
}

// AppendTurn stores one turn.
func (m *PostgresMemory) AppendTurn(ctx context.Context, turn TurnRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO lorn_turns (id, run_id, seq, name, role, content, model)
VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		turn.ID, turn.RunID, turn.Seq, turn.Name, turn.Role, turn.Content, turn.Model)
	if err != nil {
		return fmt.Errorf("lorn: postgres turn: %w", err)
	}
	return nil
}

// Turns lists turns for one run in order.
func (m *PostgresMemory) Turns(ctx context.Context, runID string) ([]TurnRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, run_id, seq, name, role, content, model
FROM lorn_turns WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TurnRecord
	for rows.Next() {
		var t TurnRecord
		if err := rows.Scan(&t.ID, &t.RunID, &t.Seq, &t.Name, &t.Role, &t.Content, &t.Model); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
