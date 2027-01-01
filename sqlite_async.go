package lorn

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	_ "modernc.org/sqlite"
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

func encodeOwner(owner map[string]string) string {
	if len(owner) == 0 {
		return ""
	}
	raw, err := json.Marshal(owner)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeOwner(raw string) map[string]string {
	if raw == "" {
		return nil
	}
	var owner map[string]string
	if err := json.Unmarshal([]byte(raw), &owner); err != nil {
		return nil
	}
	return owner
}

// SQLiteAsync is the default async driver.
type SQLiteAsync struct {
	db *sql.DB
}

// OpenSQLiteAsync opens or creates a SQLite queue.
func OpenSQLiteAsync(ctx context.Context, dsn string) (*SQLiteAsync, error) {
	db, err := sql.Open("sqlite", sqliteDSN(dsn))
	if err != nil {
		return nil, err
	}
	s := &SQLiteAsync{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *SQLiteAsync) Close() error { return s.db.Close() }

func (s *SQLiteAsync) hasColumn(ctx context.Context, name string) (bool, error) {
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

func (s *SQLiteAsync) renameColumn(ctx context.Context, oldName, newName string) error {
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

func (s *SQLiteAsync) migrate(ctx context.Context) error {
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

func (s *SQLiteAsync) addRunColumns(ctx context.Context) error {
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

// Enqueue inserts a queued run.
func (s *SQLiteAsync) Enqueue(ctx context.Context, rec RunRecord) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO runs (id, invocation, status, input, model, organization_id, tenant_id, user_id, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, parent_id, parent_type, inherited)
VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.ID, rec.Invocation, rec.Input, rec.Model, nullIfEmpty(rec.OrganizationID), nullIfEmpty(rec.TenantID), nullIfEmpty(rec.UserID), rec.Mode, contextString(rec.Context), rec.MaxLoops, rec.ToolPolicy, rec.EntityID, encodeOwner(rec.Owner), rec.Compression, rec.CompressionLimit, rec.UsageDriver, rec.ParentID, rec.ParentType, encodeMessages(rec.Inherited))
	if err != nil {
		return fmt.Errorf("lorn: sqlite enqueue: %w", err)
	}
	return nil
}

// Claim takes the oldest queued run.
func (s *SQLiteAsync) Claim(ctx context.Context) (RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	err = tx.QueryRowContext(ctx, `
SELECT id FROM runs WHERE status = 'queued' ORDER BY created_at, id LIMIT 1`).Scan(&id)
	if err == sql.ErrNoRows {
		return RunRecord{}, ErrEmpty
	}
	if err != nil {
		return RunRecord{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET status = 'running' WHERE id = ? AND status = 'queued'`, id); err != nil {
		return RunRecord{}, err
	}
	rec, err := getRun(ctx, tx, id)
	if err != nil {
		return RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return RunRecord{}, err
	}
	return rec, nil
}

// ClaimID marks one queued run running. It does not take a different row.
func (s *SQLiteAsync) ClaimID(ctx context.Context, id string) (RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `UPDATE runs SET status = 'running' WHERE id = ? AND status = 'queued'`, id)
	if err != nil {
		return RunRecord{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return RunRecord{}, err
	}
	if n == 0 {
		return RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	rec, err := getRun(ctx, tx, id)
	if err != nil {
		return RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return RunRecord{}, err
	}
	return rec, nil
}

// Complete marks a run completed or failed.
func (s *SQLiteAsync) Complete(ctx context.Context, id, status, errText string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET status = ?, error = ? WHERE id = ?`, status, errText, id)
	return err
}

// Get loads one run.
func (s *SQLiteAsync) Get(ctx context.Context, id string) (RunRecord, error) {
	return getRun(ctx, s.db, id)
}

type rowQuery interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func getRun(ctx context.Context, q rowQuery, id string) (RunRecord, error) {
	var rec RunRecord
	var org, tenant, user sql.NullString
	var context, owner, inherited string
	err := q.QueryRowContext(ctx, `
SELECT id, invocation, status, input, model, organization_id, tenant_id, user_id, error, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, input_tokens, output_tokens, total_tokens, parent_id, parent_type, inherited
FROM runs WHERE id = ?`, id).Scan(&rec.ID, &rec.Invocation, &rec.Status, &rec.Input, &rec.Model, &org, &tenant, &user, &rec.Error, &rec.Mode, &context, &rec.MaxLoops, &rec.ToolPolicy, &rec.EntityID, &owner, &rec.Compression, &rec.CompressionLimit, &rec.UsageDriver, &rec.Usage.Input, &rec.Usage.Output, &rec.Usage.Total, &rec.ParentID, &rec.ParentType, &inherited)
	if err != nil {
		return RunRecord{}, err
	}
	rec.OrganizationID = org.String
	rec.TenantID = tenant.String
	rec.UserID = user.String
	rec.Context = parseContext(context)
	rec.Owner = decodeOwner(owner)
	rec.Inherited = decodeMessages(inherited)
	return rec, nil
}

// SaveUsage stores the roll-up token count on the run.
func (s *SQLiteAsync) SaveUsage(ctx context.Context, id string, usage Usage) error {
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET input_tokens = ?, output_tokens = ?, total_tokens = ? WHERE id = ?`, usage.Input, usage.Output, usage.Total, id)
	return err
}

// Find lists runs that match the owner query. Empty fields do not filter.
func (s *SQLiteAsync) Find(ctx context.Context, q OwnerQuery) ([]RunRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id FROM runs
WHERE (? = '' OR tenant_id = ?)
  AND (? = '' OR user_id = ?)
  AND (? = '' OR entity_id = ?)
ORDER BY created_at, id`, q.TenantID, q.TenantID, q.UserID, q.UserID, q.EntityID, q.EntityID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RunRecord
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		rec, err := getRun(ctx, s.db, id)
		if err != nil {
			return nil, err
		}
		if !ownerMatch(rec.Owner, q.Owner) {
			continue
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func ownerMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func sqliteDSN(dsn string) string {
	if dsn == "" {
		dsn = "lorn.db"
	}
	return "file:" + dsn + "?_pragma=busy_timeout(5000)"
}
