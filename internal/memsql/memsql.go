// Package memsql is the step and conversation store over database/sql,
// shared by the sqlite and postgres memory drivers.
//
// The drivers create the tables. Queries name tables {steps}, {context}, {fences},
// {conversations} and {summaries}, and use ? placeholders; the dialect rewrites both.
package memsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
)

// Dialect is what differs between databases.
type Dialect struct {
	// Prefix goes in front of every table name, for example "lorn_".
	Prefix string
	// Dollar rewrites ? placeholders to $1, $2, ...
	Dollar bool
	// Greatest is the two-argument maximum: MAX in SQLite, GREATEST in Postgres.
	Greatest string
	// Share locks the fence row while a step is written. SQLite needs none:
	// it runs one writer at a time, so its fenced insert is a single statement.
	Share bool
}

// Store is the memory driver.
type Store struct {
	db *sql.DB
	d  Dialect
}

// New wraps an open database. The caller creates the tables first.
func New(db *sql.DB, d Dialect) *Store {
	if d.Greatest == "" {
		d.Greatest = "MAX"
	}
	return &Store{db: db, d: d}
}

// DB returns the database handle.
func (m *Store) DB() *sql.DB { return m.db }

// Close closes the database.
func (m *Store) Close() error { return m.db.Close() }

func (m *Store) q(query string) string {
	for _, t := range []string{"steps", "context", "fences", "conversations", "summaries"} {
		name := t
		switch t {
		case "context":
			name = "context_msgs"
		case "fences":
			name = "step_fences"
		case "summaries":
			name = "conversation_summaries"
		}
		query = strings.ReplaceAll(query, "{"+t+"}", m.d.Prefix+name)
	}
	query = strings.ReplaceAll(query, "GREATEST(", m.d.Greatest+"(")
	if !m.d.Dollar {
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

const stepInsert = `
INSERT INTO {steps} (id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind, attempt)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (SELECT 1 FROM {fences} WHERE turn_id = ? AND attempt > ?)`

// AppendStep stores one step. A step whose attempt is older than the fence is refused with ErrLeaseLost.
func (m *Store) AppendStep(ctx context.Context, step core.StepRecord) error {
	args := []any{step.ID, step.InvocationID, step.Seq, step.Name, step.Role, step.Content, step.Model, step.UserID, step.EntityID, codec.EncodeOwner(step.Owner), step.Usage.Input, step.Usage.Output, step.Usage.Total, codec.EncodeCalls(step.ToolCalls), step.CallID, step.CallerClient, step.CallerKind, step.Attempt, step.InvocationID, step.Attempt}
	if step.Attempt <= 0 {
		// No attempt: a caller outside the queue. Nothing to fence against.
		args[len(args)-1] = 1 << 30
	}
	var res sql.Result
	var err error
	if m.d.Share && step.Attempt > 0 {
		res, err = m.appendShared(ctx, step, args)
		if errors.Is(err, sql.ErrTxDone) && ctx.Err() != nil {
			err = ctx.Err()
		}
	} else {
		res, err = m.db.ExecContext(ctx, m.q(stepInsert), args...)
	}
	if err != nil {
		return fmt.Errorf("lorn: step: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return core.ErrLeaseLost
	}
	return nil
}

// appendShared holds a share lock on the fence row, so FenceSteps waits for
// this write to commit and a raised fence can never let an older step in.
func (m *Store) appendShared(ctx context.Context, step core.StepRecord, args []any) (sql.Result, error) {
	// Never cancelled itself, so a cancelled statement rolls back here, in step.
	tx, err := m.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	var fence int
	err = tx.QueryRowContext(ctx, m.q(`SELECT attempt FROM {fences} WHERE turn_id = ? FOR SHARE`), step.InvocationID).Scan(&fence)
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	res, err := tx.ExecContext(ctx, m.q(stepInsert), args...)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

// FenceSteps raises the step fence for one invocation to attempt. It never lowers it.
func (m *Store) FenceSteps(ctx context.Context, invocationID string, attempt int) error {
	if attempt <= 0 {
		return nil
	}
	_, err := m.db.ExecContext(ctx, m.q(`
INSERT INTO {fences} (turn_id, attempt) VALUES (?, ?)
ON CONFLICT (turn_id) DO UPDATE SET attempt = GREATEST({fences}.attempt, excluded.attempt)`), invocationID, attempt)
	return err
}

// Steps lists steps for one invocation in order.
func (m *Store) Steps(ctx context.Context, scope core.Scope, turnID string) ([]core.StepRecord, error) {
	rows, err := m.db.QueryContext(ctx, m.q(`
SELECT id, turn_id, seq, name, role, content, model, user_id, entity_id, owner, input_tokens, output_tokens, total_tokens, tool_calls, call_id, caller_client, caller_kind, attempt
FROM {steps} WHERE turn_id = ? ORDER BY seq`), turnID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.StepRecord
	for rows.Next() {
		var s core.StepRecord
		var owner, calls string
		if err := rows.Scan(&s.ID, &s.InvocationID, &s.Seq, &s.Name, &s.Role, &s.Content, &s.Model, &s.UserID, &s.EntityID, &owner, &s.Usage.Input, &s.Usage.Output, &s.Usage.Total, &calls, &s.CallID, &s.CallerClient, &s.CallerKind, &s.Attempt); err != nil {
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

// Prior returns earlier messages for the same conversation and owner.
func (m *Store) Prior(ctx context.Context, scope core.Scope, conversationID, exceptInvocationID string) ([]core.Message, error) {
	rows, err := m.db.QueryContext(ctx, m.q(`
SELECT role, content FROM {context}
WHERE conversation_id = ? AND organization_id = ? AND tenant = ? AND user_id = ? AND turn_id <> ?
ORDER BY id`), conversationID, scope.OrganizationID, scope.TenantID, scope.UserID, exceptInvocationID)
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

// Remember stores messages for a later invocation with context on.
func (m *Store) Remember(ctx context.Context, scope core.Scope, conversationID, turnID string, msgs []core.Message) error {
	for i, msg := range msgs {
		if _, err := m.db.ExecContext(ctx, m.q(`
INSERT INTO {context} (turn_id, turn_name, seq, role, content, tenant, conversation_id, organization_id, user_id)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`), turnID, conversationID, i, msg.Role, msg.Content, scope.TenantID, conversationID, scope.OrganizationID, scope.UserID); err != nil {
			return fmt.Errorf("lorn: context: %w", err)
		}
	}
	return nil
}

func millis(t time.Time) int64 { return t.UnixMilli() }

// TouchConversation creates or updates the conversation record for one owner.
func (m *Store) TouchConversation(ctx context.Context, owner core.Scope, id, invocationID string) (bool, error) {
	now := millis(time.Now())
	res, err := m.db.ExecContext(ctx, m.q(`
UPDATE {conversations} SET updated_at = ?, last_invocation_id = ?
WHERE id = ? AND organization_id = ? AND tenant_id = ? AND user_id = ?`), now, invocationID, id, owner.OrganizationID, owner.TenantID, owner.UserID)
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil {
		return false, err
	} else if n > 0 {
		return false, nil
	}
	res, err = m.db.ExecContext(ctx, m.q(`
INSERT INTO {conversations} (id, organization_id, tenant_id, user_id, title, last_invocation_id, created_at, updated_at)
VALUES (?, ?, ?, ?, '', ?, ?, ?)
ON CONFLICT (id, organization_id, tenant_id, user_id) DO NOTHING`), id, owner.OrganizationID, owner.TenantID, owner.UserID, invocationID, now, now)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

const conversationCols = `id, organization_id, tenant_id, user_id, title, last_invocation_id, created_at, updated_at`

func scanConversation(rows interface{ Scan(...any) error }) (core.Conversation, error) {
	var c core.Conversation
	var created, updated int64
	if err := rows.Scan(&c.ID, &c.OrganizationID, &c.TenantID, &c.UserID, &c.Title, &c.LastInvocationID, &created, &updated); err != nil {
		return core.Conversation{}, err
	}
	c.CreatedAt = time.UnixMilli(created).UTC()
	c.UpdatedAt = time.UnixMilli(updated).UTC()
	return c, nil
}

func (m *Store) list(ctx context.Context, scope core.Scope, id string) ([]core.Conversation, error) {
	query := `SELECT ` + conversationCols + ` FROM {conversations}`
	var args []any
	if id != "" {
		query += ` WHERE id = ?`
		args = append(args, id)
	} else if scope.Limited && !scope.Operator {
		query += ` WHERE organization_id = ? AND tenant_id = ? AND user_id = ?`
		args = append(args, scope.OrganizationID, scope.TenantID, scope.UserID)
	}
	query += ` ORDER BY updated_at DESC, id`
	rows, err := m.db.QueryContext(ctx, m.q(query), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []core.Conversation
	for rows.Next() {
		c, err := scanConversation(rows)
		if err != nil {
			return nil, err
		}
		if !scope.Allows(c.OrganizationID, c.TenantID, c.UserID) {
			continue
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Conversations lists the conversations in scope, most recently updated first.
func (m *Store) Conversations(ctx context.Context, scope core.Scope) ([]core.Conversation, error) {
	return m.list(ctx, scope, "")
}

// Conversation loads one conversation in scope.
func (m *Store) Conversation(ctx context.Context, scope core.Scope, id string) (core.Conversation, error) {
	list, err := m.list(ctx, scope, id)
	if err != nil {
		return core.Conversation{}, err
	}
	if len(list) == 0 {
		return core.Conversation{}, core.ErrNotFound
	}
	return list[0], nil
}

// RenameConversation sets the title of every record with id in scope.
func (m *Store) RenameConversation(ctx context.Context, scope core.Scope, id, title string) error {
	list, err := m.list(ctx, scope, id)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return core.ErrNotFound
	}
	for _, c := range list {
		if _, err := m.db.ExecContext(ctx, m.q(`
UPDATE {conversations} SET title = ? WHERE id = ? AND organization_id = ? AND tenant_id = ? AND user_id = ?`), title, c.ID, c.OrganizationID, c.TenantID, c.UserID); err != nil {
			return err
		}
	}
	return nil
}

// DeleteConversation removes the records with id in scope, their history and their summaries.
func (m *Store) DeleteConversation(ctx context.Context, scope core.Scope, id string) error {
	list, err := m.list(ctx, scope, id)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return core.ErrNotFound
	}
	for _, c := range list {
		for _, query := range []string{
			`DELETE FROM {context} WHERE conversation_id = ? AND organization_id = ? AND tenant = ? AND user_id = ?`,
			`DELETE FROM {summaries} WHERE conversation_id = ? AND organization_id = ? AND tenant_id = ? AND user_id = ?`,
			`DELETE FROM {conversations} WHERE id = ? AND organization_id = ? AND tenant_id = ? AND user_id = ?`,
		} {
			if _, err := m.db.ExecContext(ctx, m.q(query), c.ID, c.OrganizationID, c.TenantID, c.UserID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Summary returns the saved summary for one owner's conversation.
func (m *Store) Summary(ctx context.Context, owner core.Scope, conversationID string) (string, int, error) {
	var text string
	var covered int
	err := m.db.QueryRowContext(ctx, m.q(`
SELECT text, covered FROM {summaries}
WHERE conversation_id = ? AND organization_id = ? AND tenant_id = ? AND user_id = ?`), conversationID, owner.OrganizationID, owner.TenantID, owner.UserID).Scan(&text, &covered)
	if err == sql.ErrNoRows {
		return "", 0, nil
	}
	return text, covered, err
}

// SaveSummary stores the summary for one owner's conversation.
func (m *Store) SaveSummary(ctx context.Context, owner core.Scope, conversationID, text string, covered int) error {
	_, err := m.db.ExecContext(ctx, m.q(`
INSERT INTO {summaries} (conversation_id, organization_id, tenant_id, user_id, text, covered)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (conversation_id, organization_id, tenant_id, user_id) DO UPDATE SET text = excluded.text, covered = excluded.covered`),
		conversationID, owner.OrganizationID, owner.TenantID, owner.UserID, text, covered)
	return err
}
