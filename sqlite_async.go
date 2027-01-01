package lorn

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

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
		{"conversation_id", "TEXT NOT NULL DEFAULT ''"},
		{"depth", "INTEGER NOT NULL DEFAULT 0"},
		{"tree_id", "TEXT NOT NULL DEFAULT ''"},
		{"tree_calls", "INTEGER NOT NULL DEFAULT 0"},
		{"max_attempts", "INTEGER NOT NULL DEFAULT 3"},
		{"lease_seconds", "INTEGER NOT NULL DEFAULT 30"},
		{"lease_until", "INTEGER NOT NULL DEFAULT 0"},
		{"worker_id", "TEXT NOT NULL DEFAULT ''"},
		{"attempt", "INTEGER NOT NULL DEFAULT 0"},
		{"text_protocol", "INTEGER NOT NULL DEFAULT 0"},
		{"fence", "TEXT NOT NULL DEFAULT ''"},
		{"max_child_depth", "INTEGER NOT NULL DEFAULT 0"},
		{"max_children", "INTEGER NOT NULL DEFAULT 0"},
		{"tree_budget", "INTEGER NOT NULL DEFAULT 0"},
		{"caller_client", "TEXT NOT NULL DEFAULT ''"},
		{"caller_kind", "TEXT NOT NULL DEFAULT ''"},
		{"party", "TEXT NOT NULL DEFAULT ''"},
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
INSERT INTO runs (id, invocation, status, input, model, organization_id, tenant_id, user_id, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, parent_id, parent_type, inherited, conversation_id, depth, tree_id, tree_calls, max_attempts, lease_seconds, lease_until, worker_id, attempt, text_protocol, fence, max_child_depth, max_children, tree_budget, caller_client, caller_kind, party)
VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.ID, rec.Invocation, rec.Input, rec.Model, nullIfEmpty(rec.OrganizationID), nullIfEmpty(rec.TenantID), nullIfEmpty(rec.UserID), rec.Mode, contextString(rec.Context), rec.MaxLoops, rec.ToolPolicy, rec.EntityID, encodeOwner(rec.Owner), rec.Compression, rec.CompressionLimit, rec.UsageDriver, rec.ParentID, rec.ParentType, encodeMessages(rec.Inherited), rec.ConversationID, rec.Depth, rec.TreeID, rec.TreeCalls, rec.MaxAttempts, rec.LeaseSeconds, rec.LeaseUntil, rec.WorkerID, rec.Attempt, boolInt(rec.TextProtocol), rec.Fence, rec.MaxChildDepth, rec.MaxChildren, rec.TreeBudget, rec.CallerClient, rec.CallerKind, encodeParty(rec))
	if err != nil {
		return fmt.Errorf("lorn: sqlite enqueue: %w", err)
	}
	return nil
}

func workerFrom(ctx context.Context) string {
	id, _ := ctx.Value(workerKey{}).(string)
	if id == "" {
		return "worker"
	}
	return id
}

// Claim takes the oldest queued run, or a running run whose lease expired.
// A row past maxAttempts is failed with "lorn: lease expired".
func (s *SQLiteAsync) Claim(ctx context.Context) (RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, `
UPDATE runs SET status = 'failed', error = 'lorn: lease expired'
WHERE status = 'running' AND lease_until > 0 AND lease_until < ? AND attempt >= max_attempts`, now); err != nil {
		return RunRecord{}, err
	}
	var id string
	err = tx.QueryRowContext(ctx, `
SELECT id FROM runs
WHERE status = 'queued'
   OR (status = 'running' AND lease_until > 0 AND lease_until < ? AND attempt < max_attempts)
ORDER BY created_at, id LIMIT 1`, now).Scan(&id)
	if err == sql.ErrNoRows {
		if err := tx.Commit(); err != nil {
			return RunRecord{}, err
		}
		return RunRecord{}, ErrEmpty
	}
	if err != nil {
		return RunRecord{}, err
	}
	if err := markRunning(ctx, tx, id, workerFrom(ctx), now); err != nil {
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

func markRunning(ctx context.Context, tx *sql.Tx, id, worker string, now int64) error {
	var lease int
	if err := tx.QueryRowContext(ctx, `SELECT lease_seconds FROM runs WHERE id = ?`, id).Scan(&lease); err != nil {
		return err
	}
	if lease <= 0 {
		lease = 30
	}
	until := now + int64(lease)
	res, err := tx.ExecContext(ctx, `
UPDATE runs SET status = 'running', lease_until = ?, worker_id = ?, attempt = attempt + 1
WHERE id = ? AND (status = 'queued' OR status = 'running')`, until, worker, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("lorn: child invocation is not queued")
	}
	return nil
}

// ClaimID marks one queued run running. It does not take a different row.
func (s *SQLiteAsync) ClaimID(ctx context.Context, id string) (RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE id = ?`, id).Scan(&status)
	if err == sql.ErrNoRows {
		return RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if err != nil {
		return RunRecord{}, err
	}
	if status != "queued" {
		return RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if err := markRunning(ctx, tx, id, workerFrom(ctx), time.Now().Unix()); err != nil {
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

// claimReady claims id when it is queued, or running with an expired lease.
func (s *SQLiteAsync) claimReady(ctx context.Context, id string) (RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	rec, err := getRun(ctx, tx, id)
	if err != nil {
		return RunRecord{}, err
	}
	now := time.Now().Unix()
	expired := rec.Status == "running" && rec.LeaseUntil > 0 && rec.LeaseUntil < now
	if expired && rec.Attempt >= rec.MaxAttempts {
		if _, err := tx.ExecContext(ctx, `UPDATE runs SET status = 'failed', error = 'lorn: lease expired' WHERE id = ?`, id); err != nil {
			return RunRecord{}, err
		}
		if err := tx.Commit(); err != nil {
			return RunRecord{}, err
		}
		return RunRecord{}, fmt.Errorf("lorn: lease expired")
	}
	if rec.Status != "queued" && !expired {
		return RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if expired && rec.Attempt >= rec.MaxAttempts {
		return RunRecord{}, fmt.Errorf("lorn: lease expired")
	}
	if err := markRunning(ctx, tx, id, workerFrom(ctx), now); err != nil {
		return RunRecord{}, err
	}
	out, err := getRun(ctx, tx, id)
	if err != nil {
		return RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return RunRecord{}, err
	}
	return out, nil
}

// Renew extends the lease for one running invocation.
func (s *SQLiteAsync) Renew(ctx context.Context, id string, until int64) error {
	attempt := attemptFrom(ctx)
	worker := workerFrom(ctx)
	var res sql.Result
	var err error
	if attempt > 0 {
		res, err = s.db.ExecContext(ctx, `UPDATE runs SET lease_until = ? WHERE id = ? AND attempt = ? AND worker_id = ?`, until, id, attempt, worker)
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE runs SET lease_until = ? WHERE id = ?`, until, id)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Guard reports whether this worker still owns the run.
func (s *SQLiteAsync) Guard(ctx context.Context, id string) error {
	attempt := attemptFrom(ctx)
	if attempt <= 0 {
		return nil
	}
	var got int
	var worker, status string
	err := s.db.QueryRowContext(ctx, `SELECT attempt, worker_id, status FROM runs WHERE id = ?`, id).Scan(&got, &worker, &status)
	if err == sql.ErrNoRows {
		return ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if status != "running" || got != attempt || worker != workerFrom(ctx) {
		return ErrLeaseLost
	}
	return nil
}

// ChargeTree adds one model call on the tree root and returns the new count.
func (s *SQLiteAsync) ChargeTree(ctx context.Context, treeID string) (int, error) {
	if _, err := s.db.ExecContext(ctx, `UPDATE runs SET tree_calls = tree_calls + 1 WHERE id = ?`, treeID); err != nil {
		return 0, err
	}
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT tree_calls FROM runs WHERE id = ?`, treeID).Scan(&n)
	return n, err
}

// SaveFence stores the text-protocol marker for one run.
func (s *SQLiteAsync) SaveFence(ctx context.Context, id, fence string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET text_protocol = 1, fence = ? WHERE id = ?`, fence, id)
	return err
}

// CountChildren counts invocations whose parent is id.
func (s *SQLiteAsync) CountChildren(ctx context.Context, id string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM runs WHERE parent_id = ?`, id).Scan(&n)
	return n, err
}

// Complete marks a run completed or failed.
func (s *SQLiteAsync) Complete(ctx context.Context, id, status, errText string) error {
	attempt := attemptFrom(ctx)
	worker := workerFrom(ctx)
	var res sql.Result
	var err error
	if attempt > 0 {
		res, err = s.db.ExecContext(ctx, `UPDATE runs SET status = ?, error = ? WHERE id = ? AND attempt = ? AND worker_id = ?`, status, errText, id, attempt, worker)
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE runs SET status = ?, error = ? WHERE id = ?`, status, errText, id)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if attempt > 0 && n == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Get loads one run.
func (s *SQLiteAsync) Get(ctx context.Context, scope Scope, id string) (RunRecord, error) {
	rec, err := getRun(ctx, s.db, id)
	if err == sql.ErrNoRows {
		return RunRecord{}, ErrNotFound
	}
	if err != nil {
		return RunRecord{}, err
	}
	if !scopeAllows(scope, rec.OrganizationID, rec.TenantID, rec.UserID) {
		return RunRecord{}, ErrNotFound
	}
	return rec, nil
}

type rowQuery interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func getRun(ctx context.Context, q rowQuery, id string) (RunRecord, error) {
	var rec RunRecord
	var org, tenant, user sql.NullString
	var context, owner, inherited, party string
	var textProtocol int
	err := q.QueryRowContext(ctx, `
SELECT id, invocation, status, input, model, organization_id, tenant_id, user_id, error, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, input_tokens, output_tokens, total_tokens, parent_id, parent_type, inherited, conversation_id, depth, tree_id, tree_calls, max_attempts, lease_seconds, lease_until, worker_id, attempt, text_protocol, fence, max_child_depth, max_children, tree_budget, caller_client, caller_kind, party
FROM runs WHERE id = ?`, id).Scan(
		&rec.ID, &rec.Invocation, &rec.Status, &rec.Input, &rec.Model, &org, &tenant, &user, &rec.Error, &rec.Mode, &context, &rec.MaxLoops, &rec.ToolPolicy, &rec.EntityID, &owner, &rec.Compression, &rec.CompressionLimit, &rec.UsageDriver, &rec.Usage.Input, &rec.Usage.Output, &rec.Usage.Total, &rec.ParentID, &rec.ParentType, &inherited,
		&rec.ConversationID, &rec.Depth, &rec.TreeID, &rec.TreeCalls, &rec.MaxAttempts, &rec.LeaseSeconds, &rec.LeaseUntil, &rec.WorkerID, &rec.Attempt, &textProtocol, &rec.Fence, &rec.MaxChildDepth, &rec.MaxChildren, &rec.TreeBudget, &rec.CallerClient, &rec.CallerKind, &party)
	if err != nil {
		return RunRecord{}, err
	}
	rec.OrganizationID = org.String
	rec.TenantID = tenant.String
	rec.UserID = user.String
	rec.Context = parseContext(context)
	rec.Owner = decodeOwner(owner)
	rec.Inherited = decodeMessages(inherited)
	rec.TextProtocol = textProtocol != 0
	decodeParty(party, &rec)
	return rec, nil
}

// SaveUsage stores the roll-up token count on the run.
func (s *SQLiteAsync) SaveUsage(ctx context.Context, id string, usage Usage) error {
	_, err := s.db.ExecContext(ctx, `UPDATE runs SET input_tokens = ?, output_tokens = ?, total_tokens = ? WHERE id = ?`, usage.Input, usage.Output, usage.Total, id)
	return err
}

// Find lists runs that match the owner query. Empty fields do not filter.
func (s *SQLiteAsync) Find(ctx context.Context, scope Scope, q OwnerQuery) ([]RunRecord, error) {
	if scope.Limited && !scope.Operator {
		if q.TenantID != "" && q.TenantID != scope.TenantID {
			return nil, nil
		}
		if q.UserID != "" && q.UserID != scope.UserID {
			return nil, nil
		}
		q.TenantID = scope.TenantID
		q.UserID = scope.UserID
	}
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
		if q.CallerClient != "" && rec.CallerClient != q.CallerClient {
			continue
		}
		if q.CallerKind != "" && rec.CallerKind != q.CallerKind {
			continue
		}
		if !ownerMatch(rec.Owner, q.Owner) {
			continue
		}
		if !scopeAllows(scope, rec.OrganizationID, rec.TenantID, rec.UserID) {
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

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func encodeCalls(calls []ToolCall) string {
	if len(calls) == 0 {
		return ""
	}
	raw, err := json.Marshal(calls)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeCalls(raw string) []ToolCall {
	if raw == "" {
		return nil
	}
	var calls []ToolCall
	if err := json.Unmarshal([]byte(raw), &calls); err != nil {
		return nil
	}
	return calls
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
