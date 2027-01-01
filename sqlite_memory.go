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

// OpenSQLiteMemory opens or creates a SQLite turn store.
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
	return m, nil
}

// Close closes the database.
func (m *SQLiteMemory) Close() error { return m.db.Close() }

func (m *SQLiteMemory) migrate(ctx context.Context) error {
	_, err := m.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS turns (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    name TEXT NOT NULL,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    model TEXT NOT NULL,
    UNIQUE (run_id, seq)
)`)
	return err
}

// AppendTurn stores one turn.
func (m *SQLiteMemory) AppendTurn(ctx context.Context, turn TurnRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO turns (id, run_id, seq, name, role, content, model)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		turn.ID, turn.RunID, turn.Seq, turn.Name, turn.Role, turn.Content, turn.Model)
	if err != nil {
		return fmt.Errorf("lorn: sqlite turn: %w", err)
	}
	return nil
}

// Turns lists turns for one run in order.
func (m *SQLiteMemory) Turns(ctx context.Context, runID string) ([]TurnRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, run_id, seq, name, role, content, model
FROM turns WHERE run_id = ? ORDER BY seq`, runID)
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
