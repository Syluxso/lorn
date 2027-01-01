// Package runsql is the run queue over database/sql, shared by the sqlite and postgres drivers.
//
// Both drivers create the same columns. This package holds every query, so leases,
// attempt fencing, scope and child counting behave the same on both databases.
// Queries name the table {runs} and use ? placeholders; the dialect rewrites both.
package runsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
)

// Dialect is what differs between databases.
type Dialect struct {
	// Table is the runs table name.
	Table string
	// Dollar rewrites ? placeholders to $1, $2, ...
	Dollar bool
	// Lock adds FOR UPDATE SKIP LOCKED to the claim query and FOR UPDATE to single-row claims.
	Lock bool
}

// Store is the run queue.
type Store struct {
	db *sql.DB
	d  Dialect
}

// New wraps an open database. The caller creates the table first.
func New(db *sql.DB, d Dialect) *Store { return &Store{db: db, d: d} }

// DB returns the database handle.
func (s *Store) DB() *sql.DB { return s.db }

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) q(query string) string {
	query = strings.ReplaceAll(query, "{runs}", s.d.Table)
	if !s.d.Dollar {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func (s *Store) skipLocked() string {
	if s.d.Lock {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}

func (s *Store) forUpdate() string {
	if s.d.Lock {
		return " FOR UPDATE"
	}
	return ""
}

// Enqueue inserts a queued run.
func (s *Store) Enqueue(ctx context.Context, rec core.RunRecord) error {
	_, err := s.db.ExecContext(ctx, s.q(`
INSERT INTO {runs} (id, invocation, status, input, model, organization_id, tenant_id, user_id, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, parent_id, parent_type, inherited, conversation_id, depth, tree_id, tree_calls, max_attempts, lease_seconds, lease_until, worker_id, attempt, text_protocol, fence, max_child_depth, max_children, tree_budget, caller_client, caller_kind, party)
VALUES (?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
		rec.ID, rec.Invocation, rec.Input, rec.Model, codec.NullIfEmpty(rec.OrganizationID), codec.NullIfEmpty(rec.TenantID), codec.NullIfEmpty(rec.UserID), rec.Mode, codec.ContextString(rec.Context), rec.MaxLoops, rec.ToolPolicy, rec.EntityID, codec.EncodeOwner(rec.Owner), rec.Compression, rec.CompressionLimit, rec.UsageDriver, rec.ParentID, rec.ParentType, codec.EncodeMessages(rec.Inherited), rec.ConversationID, rec.Depth, rec.TreeID, rec.TreeCalls, rec.MaxAttempts, rec.LeaseSeconds, rec.LeaseUntil, rec.WorkerID, rec.Attempt, codec.BoolInt(rec.TextProtocol), rec.Fence, rec.MaxChildDepth, rec.MaxChildren, rec.TreeBudget, rec.CallerClient, rec.CallerKind, codec.EncodeParty(rec))
	if err != nil {
		return fmt.Errorf("lorn: enqueue: %w", err)
	}
	return nil
}

// claimTx does the work of Claim inside one transaction.
func (s *Store) claimTx(ctx context.Context) (core.RunRecord, error) {
	// The transaction itself is never cancelled: a cancelled statement returns the
	// context error and the deferred Rollback runs here, not on database/sql's own goroutine.
	tx, err := s.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return core.RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().Unix()
	if _, err := tx.ExecContext(ctx, s.q(`
UPDATE {runs} SET status = 'failed', error = 'lorn: lease expired'
WHERE status = 'running' AND lease_until > 0 AND lease_until < ? AND attempt >= max_attempts`), now); err != nil {
		return core.RunRecord{}, err
	}
	var id string
	err = tx.QueryRowContext(ctx, s.q(`
SELECT id FROM {runs}
WHERE status = 'queued'
   OR (status = 'running' AND lease_until > 0 AND lease_until < ? AND attempt < max_attempts)
ORDER BY created_at, id LIMIT 1`+s.skipLocked()), now).Scan(&id)
	if err == sql.ErrNoRows {
		if err := tx.Commit(); err != nil {
			return core.RunRecord{}, err
		}
		return core.RunRecord{}, core.ErrEmpty
	}
	if err != nil {
		return core.RunRecord{}, err
	}
	if err := s.markRunning(ctx, tx, id, core.WorkerFrom(ctx), now); err != nil {
		return core.RunRecord{}, err
	}
	rec, err := s.getRun(ctx, tx, id)
	if err != nil {
		return core.RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return core.RunRecord{}, err
	}
	return rec, nil
}

// Claim takes the oldest queued run, or a running run whose lease expired.
// A row past maxAttempts is failed with "lorn: lease expired".
// With Lock, two workers never take the same row.
func (s *Store) Claim(ctx context.Context) (core.RunRecord, error) {
	rec, err := s.claimTx(ctx)
	return rec, txErr(ctx, err)
}

func (s *Store) markRunning(ctx context.Context, tx *sql.Tx, id, worker string, now int64) error {
	var lease int
	if err := tx.QueryRowContext(ctx, s.q(`SELECT lease_seconds FROM {runs} WHERE id = ?`), id).Scan(&lease); err != nil {
		return err
	}
	if lease <= 0 {
		lease = 30
	}
	until := now + int64(lease)
	res, err := tx.ExecContext(ctx, s.q(`
UPDATE {runs} SET status = 'running', lease_until = ?, worker_id = ?, attempt = attempt + 1
WHERE id = ? AND (status = 'queued' OR status = 'running')`), until, worker, id)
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

// claimIDTx does the work of ClaimID inside one transaction.
func (s *Store) claimIDTx(ctx context.Context, id string) (core.RunRecord, error) {
	// The transaction itself is never cancelled: a cancelled statement returns the
	// context error and the deferred Rollback runs here, not on database/sql's own goroutine.
	tx, err := s.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return core.RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var status string
	err = tx.QueryRowContext(ctx, s.q(`SELECT status FROM {runs} WHERE id = ?`+s.forUpdate()), id).Scan(&status)
	if err == sql.ErrNoRows {
		return core.RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if err != nil {
		return core.RunRecord{}, err
	}
	if status != "queued" {
		return core.RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if err := s.markRunning(ctx, tx, id, core.WorkerFrom(ctx), time.Now().Unix()); err != nil {
		return core.RunRecord{}, err
	}
	rec, err := s.getRun(ctx, tx, id)
	if err != nil {
		return core.RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return core.RunRecord{}, err
	}
	return rec, nil
}

// ClaimID marks one queued run running. It does not take a different row.
func (s *Store) ClaimID(ctx context.Context, id string) (core.RunRecord, error) {
	rec, err := s.claimIDTx(ctx, id)
	return rec, txErr(ctx, err)
}

// claimReadyTx does the work of ClaimReady inside one transaction.
func (s *Store) claimReadyTx(ctx context.Context, id string) (core.RunRecord, error) {
	// The transaction itself is never cancelled: a cancelled statement returns the
	// context error and the deferred Rollback runs here, not on database/sql's own goroutine.
	tx, err := s.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return core.RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if s.d.Lock {
		var locked string
		if err := tx.QueryRowContext(ctx, s.q(`SELECT id FROM {runs} WHERE id = ? FOR UPDATE`), id).Scan(&locked); err != nil {
			return core.RunRecord{}, err
		}
	}
	rec, err := s.getRun(ctx, tx, id)
	if err != nil {
		return core.RunRecord{}, err
	}
	now := time.Now().Unix()
	expired := rec.Status == "running" && rec.LeaseUntil > 0 && rec.LeaseUntil < now
	if expired && rec.Attempt >= rec.MaxAttempts {
		if _, err := tx.ExecContext(ctx, s.q(`UPDATE {runs} SET status = 'failed', error = 'lorn: lease expired' WHERE id = ?`), id); err != nil {
			return core.RunRecord{}, err
		}
		if err := tx.Commit(); err != nil {
			return core.RunRecord{}, err
		}
		return core.RunRecord{}, fmt.Errorf("lorn: lease expired")
	}
	if rec.Status != "queued" && !expired {
		return core.RunRecord{}, fmt.Errorf("lorn: child invocation is not queued")
	}
	if err := s.markRunning(ctx, tx, id, core.WorkerFrom(ctx), now); err != nil {
		return core.RunRecord{}, err
	}
	out, err := s.getRun(ctx, tx, id)
	if err != nil {
		return core.RunRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return core.RunRecord{}, err
	}
	return out, nil
}

// ClaimReady claims id when it is queued, or running with an expired lease.
// The Kafka driver uses it for the id a message names.
func (s *Store) ClaimReady(ctx context.Context, id string) (core.RunRecord, error) {
	rec, err := s.claimReadyTx(ctx, id)
	return rec, txErr(ctx, err)
}

// Renew extends the lease for one running invocation.
func (s *Store) Renew(ctx context.Context, id string, until int64) error {
	attempt := core.AttemptFrom(ctx)
	worker := core.WorkerFrom(ctx)
	var res sql.Result
	var err error
	if attempt > 0 {
		res, err = s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET lease_until = ? WHERE id = ? AND attempt = ? AND worker_id = ? AND status = 'running'`), until, id, attempt, worker)
	} else {
		res, err = s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET lease_until = ? WHERE id = ? AND status = 'running'`), until, id)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return s.lostOrCancelled(ctx, id)
	}
	return nil
}

// Guard reports ErrLeaseLost when this worker no longer owns the run,
// and ErrCancelled when the run was cancelled.
func (s *Store) Guard(ctx context.Context, id string) error {
	attempt := core.AttemptFrom(ctx)
	if attempt <= 0 {
		return nil
	}
	var got int
	var worker, status string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT attempt, worker_id, status FROM {runs} WHERE id = ?`), id).Scan(&got, &worker, &status)
	if err == sql.ErrNoRows {
		return core.ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if status == "cancelled" {
		return core.ErrCancelled
	}
	if status != "running" || got != attempt || worker != core.WorkerFrom(ctx) {
		return core.ErrLeaseLost
	}
	return nil
}

func (s *Store) lostOrCancelled(ctx context.Context, id string) error {
	var status string
	if err := s.db.QueryRowContext(ctx, s.q(`SELECT status FROM {runs} WHERE id = ?`), id).Scan(&status); err == nil && status == "cancelled" {
		return core.ErrCancelled
	}
	return core.ErrLeaseLost
}

// ChargeTree adds one model call on the tree root and returns the new count.
func (s *Store) ChargeTree(ctx context.Context, treeID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`UPDATE {runs} SET tree_calls = tree_calls + 1 WHERE id = ? RETURNING tree_calls`), treeID).Scan(&n)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return n, err
}

// SaveFence stores the text-protocol marker for one run.
func (s *Store) SaveFence(ctx context.Context, id, fence string) error {
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET text_protocol = 1, fence = ? WHERE id = ?`), fence, id)
	return err
}

// CountChildren counts invocations whose parent is id.
func (s *Store) CountChildren(ctx context.Context, id string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM {runs} WHERE parent_id = ?`), id).Scan(&n)
	return n, err
}

// Complete marks a run completed or failed.
// With an attempt on ctx it only finishes a running run that this worker owns:
// otherwise it returns ErrCancelled for a cancelled run and ErrLeaseLost for the rest.
// It never overwrites a cancelled run.
func (s *Store) Complete(ctx context.Context, id, status, errText string) error {
	attempt := core.AttemptFrom(ctx)
	worker := core.WorkerFrom(ctx)
	var res sql.Result
	var err error
	if attempt > 0 {
		res, err = s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET status = ?, error = ? WHERE id = ? AND attempt = ? AND worker_id = ? AND status = 'running'`), status, errText, id, attempt, worker)
	} else {
		res, err = s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET status = ?, error = ? WHERE id = ? AND status <> 'cancelled'`), status, errText, id)
	}
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		lost := s.lostOrCancelled(ctx, id)
		if errors.Is(lost, core.ErrCancelled) || attempt > 0 {
			return lost
		}
	}
	return nil
}

// Cancel marks a queued or running run cancelled, with every descendant that has not finished.
// It returns the ids it changed. A run that already finished returns core.ErrFinished.
func (s *Store) Cancel(ctx context.Context, id string) ([]string, error) {
	var status string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT status FROM {runs} WHERE id = ?`), id).Scan(&status)
	if err == sql.ErrNoRows {
		return nil, core.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status != "queued" && status != "running" {
		return nil, core.ErrFinished
	}
	rows, err := s.db.QueryContext(ctx, s.q(`
WITH RECURSIVE tree(id) AS (
    SELECT id FROM {runs} WHERE id = ?
    UNION ALL
    SELECT r.id FROM {runs} r JOIN tree t ON r.parent_id = t.id
)
UPDATE {runs} SET status = 'cancelled', error = 'lorn: invocation cancelled'
WHERE id IN (SELECT id FROM tree) AND status IN ('queued', 'running')
RETURNING id`), id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var got string
		if err := rows.Scan(&got); err != nil {
			return nil, err
		}
		out = append(out, got)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, core.ErrFinished
	}
	return out, nil
}

// Get loads one run. A run outside scope is ErrNotFound.
func (s *Store) Get(ctx context.Context, scope core.Scope, id string) (core.RunRecord, error) {
	rec, err := s.getRun(ctx, s.db, id)
	if err == sql.ErrNoRows {
		return core.RunRecord{}, core.ErrNotFound
	}
	if err != nil {
		return core.RunRecord{}, err
	}
	if !scope.Allows(rec.OrganizationID, rec.TenantID, rec.UserID) {
		return core.RunRecord{}, core.ErrNotFound
	}
	return rec, nil
}

type rowQuery interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (s *Store) getRun(ctx context.Context, q rowQuery, id string) (core.RunRecord, error) {
	var rec core.RunRecord
	var org, tenant, user sql.NullString
	var context, owner, inherited, party string
	var textProtocol int
	err := q.QueryRowContext(ctx, s.q(`
SELECT id, invocation, status, input, model, organization_id, tenant_id, user_id, error, mode, context, max_loops, tool_policy, entity_id, owner, compression, compression_limit, usage_driver, input_tokens, output_tokens, total_tokens, parent_id, parent_type, inherited, conversation_id, depth, tree_id, tree_calls, max_attempts, lease_seconds, lease_until, worker_id, attempt, text_protocol, fence, max_child_depth, max_children, tree_budget, caller_client, caller_kind, party
FROM {runs} WHERE id = ?`), id).Scan(
		&rec.ID, &rec.Invocation, &rec.Status, &rec.Input, &rec.Model, &org, &tenant, &user, &rec.Error, &rec.Mode, &context, &rec.MaxLoops, &rec.ToolPolicy, &rec.EntityID, &owner, &rec.Compression, &rec.CompressionLimit, &rec.UsageDriver, &rec.Usage.Input, &rec.Usage.Output, &rec.Usage.Total, &rec.ParentID, &rec.ParentType, &inherited,
		&rec.ConversationID, &rec.Depth, &rec.TreeID, &rec.TreeCalls, &rec.MaxAttempts, &rec.LeaseSeconds, &rec.LeaseUntil, &rec.WorkerID, &rec.Attempt, &textProtocol, &rec.Fence, &rec.MaxChildDepth, &rec.MaxChildren, &rec.TreeBudget, &rec.CallerClient, &rec.CallerKind, &party)
	if err != nil {
		return core.RunRecord{}, err
	}
	rec.OrganizationID = org.String
	rec.TenantID = tenant.String
	rec.UserID = user.String
	rec.Context = codec.ParseContext(context)
	rec.Owner = codec.DecodeOwner(owner)
	rec.Inherited = codec.DecodeMessages(inherited)
	rec.TextProtocol = textProtocol != 0
	codec.DecodeParty(party, &rec)
	return rec, nil
}

// SaveUsage stores the roll-up token count on the run.
func (s *Store) SaveUsage(ctx context.Context, id string, usage core.Usage) error {
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE {runs} SET input_tokens = ?, output_tokens = ?, total_tokens = ? WHERE id = ?`), usage.Input, usage.Output, usage.Total, id)
	return err
}

// HasQueued reports whether any run is queued.
func (s *Store) HasQueued(ctx context.Context) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT COUNT(*) FROM {runs} WHERE status = 'queued'`)).Scan(&n)
	return n > 0, err
}

// Find lists runs that match the owner query. Empty fields do not filter.
func (s *Store) Find(ctx context.Context, scope core.Scope, q core.OwnerQuery) ([]core.RunRecord, error) {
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
	rows, err := s.db.QueryContext(ctx, s.q(`
SELECT id FROM {runs}
WHERE (? = '' OR tenant_id = ?)
  AND (? = '' OR user_id = ?)
  AND (? = '' OR entity_id = ?)
ORDER BY created_at, id`), q.TenantID, q.TenantID, q.UserID, q.UserID, q.EntityID, q.EntityID)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	var out []core.RunRecord
	for _, id := range ids {
		rec, err := s.getRun(ctx, s.db, id)
		if err != nil {
			return nil, err
		}
		if q.CallerClient != "" && rec.CallerClient != q.CallerClient {
			continue
		}
		if q.CallerKind != "" && rec.CallerKind != q.CallerKind {
			continue
		}
		if !codec.OwnerMatch(rec.Owner, q.Owner) {
			continue
		}
		if !scope.Allows(rec.OrganizationID, rec.TenantID, rec.UserID) {
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}

// Opener opens a shared run store from a dsn.
type Opener func(ctx context.Context, dsn string) (*Store, error)

var (
	openersMu sync.RWMutex
	openers   = map[string]Opener{}
)

// RegisterStore makes a run store available by name, so the Kafka driver can use it
// without importing that driver's module. The sqlite and postgres drivers register
// themselves when imported.
func RegisterStore(name string, open Opener) {
	openersMu.Lock()
	defer openersMu.Unlock()
	openers[name] = open
}

// OpenStore opens the run store registered under name.
func OpenStore(ctx context.Context, name, dsn string) (*Store, error) {
	openersMu.RLock()
	open := openers[name]
	openersMu.RUnlock()
	if open == nil {
		return nil, fmt.Errorf("lorn: run store %q is not registered: import _ \"github.com/Syluxso/lorn/%s\"", name, name)
	}
	return open(ctx, dsn)
}

// txErr reports a cancelled context instead of sql.ErrTxDone. database/sql rolls a
// transaction back by itself when its context ends, so the next statement in it
// fails with ErrTxDone; callers such as the worker must see the cancellation.
func txErr(ctx context.Context, err error) error {
	if errors.Is(err, sql.ErrTxDone) && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
