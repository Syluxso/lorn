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
    UNIQUE (turn_id, seq)
)`)
	return err
}

// AppendStep stores one step.
func (m *SQLiteMemory) AppendStep(ctx context.Context, step StepRecord) error {
	_, err := m.db.ExecContext(ctx, `
INSERT INTO steps (id, turn_id, seq, name, role, content, model)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		step.ID, step.TurnID, step.Seq, step.Name, step.Role, step.Content, step.Model)
	if err != nil {
		return fmt.Errorf("lorn: sqlite step: %w", err)
	}
	return nil
}

// Steps lists steps for one turn in order.
func (m *SQLiteMemory) Steps(ctx context.Context, turnID string) ([]StepRecord, error) {
	rows, err := m.db.QueryContext(ctx, `
SELECT id, turn_id, seq, name, role, content, model
FROM steps WHERE turn_id = ? ORDER BY seq`, turnID)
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
