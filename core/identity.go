package core

import (
	"context"
	"crypto/subtle"
	"fmt"
	"strings"
	"sync"
)

// Identity is the host's account of one caller.
// Principal is the party the agent acts as. Caller is who started the run.
// Roles and Claims are facts from the host. Lorn stores them and does not interpret them.
// OrganizationID, TenantID, UserID, and Operator mirror the principal so older callers keep working.
// Operator true is the platform flag.
type Identity struct {
	OrganizationID string
	TenantID       string
	UserID         string
	Operator       bool
	Principal      Principal
	Caller         Caller
	Roles          []string
	Claims         map[string]string
}

// Empty reports that no identity was supplied.
func (id Identity) Empty() bool {
	return id.OrganizationID == "" && id.TenantID == "" && id.UserID == ""
}

// Normalized fills the principal from the mirror fields, and the mirror fields from the principal.
func (id Identity) Normalized() Identity {
	if id.Principal.UserID == "" {
		id.Principal.UserID = id.UserID
	}
	if id.Principal.TenantID == "" {
		id.Principal.TenantID = id.TenantID
	}
	if id.Principal.OrganizationID == "" {
		id.Principal.OrganizationID = id.OrganizationID
	}
	if id.Operator {
		id.Principal.Platform = true
	}
	id.UserID = id.Principal.UserID
	id.TenantID = id.Principal.TenantID
	id.OrganizationID = id.Principal.OrganizationID
	id.Operator = id.Principal.Platform
	return id
}

// Reaches reports whether the identity has the named level.
// Levels are any, user, group, tenant, org, and platform. An unknown level is false.
func (id Identity) Reaches(level string) bool {
	id = id.Normalized()
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "any":
		return true
	case "user":
		return id.UserID != ""
	case "group":
		return len(id.Principal.GroupIDs) > 0
	case "tenant":
		return id.TenantID != ""
	case "org":
		return id.OrganizationID != ""
	case "platform":
		return id.Principal.Platform
	default:
		return false
	}
}

// Principal is the party the agent acts as.
// The host supplies every field. Lorn does not invent one.
type Principal struct {
	UserID         string   `json:"userId,omitempty"`
	GroupIDs       []string `json:"groupIds,omitempty"`
	TenantID       string   `json:"tenantId,omitempty"`
	OrganizationID string   `json:"organizationId,omitempty"`
	Platform       bool     `json:"platform,omitempty"`
}

// Caller is who started the run. It is recorded for audit.
// It does not change what the agent may do.
type Caller struct {
	ClientID string `json:"clientId,omitempty"`
	Kind     string `json:"kind,omitempty"`
}

// Auth plugs an external identity check into the HTTP and MCP surfaces.
// A nil Auth disables auth. Local turns need no credentials.
type Auth interface {
	Identify(ctx context.Context, authorization string) (Identity, error)
}

// TokenAuth is a development bearer-token hook.
// Production supplies its own Auth. Do not use TokenAuth for a hosted service.
// Token is one token. Tokens maps more tokens to identities.
type TokenAuth struct {
	Token    string
	Identity Identity
	Tokens   map[string]Identity
}

// Identify returns the configured identity when the bearer token matches.
// It compares every configured token. It does not return on the first match.
func (a TokenAuth) Identify(_ context.Context, authorization string) (Identity, error) {
	const prefix = "Bearer "
	if !strings.HasPrefix(authorization, prefix) {
		return Identity{}, ErrUnauthenticated
	}
	token := strings.TrimPrefix(authorization, prefix)
	var matched Identity
	ok := false
	if a.Token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(a.Token)) == 1 {
		matched = a.Identity
		ok = true
	}
	for key, id := range a.Tokens {
		if subtle.ConstantTimeCompare([]byte(token), []byte(key)) == 1 {
			matched = id
			ok = true
		}
	}
	if !ok {
		return Identity{}, ErrUnauthenticated
	}
	return matched, nil
}

// Scope is the reader of a record. Auth fills it. A zero Scope is the local scope.
// Limited matches organization, tenant, and user exactly. Operator reads every row.
type Scope struct {
	OrganizationID string
	TenantID       string
	UserID         string
	Limited        bool
	Operator       bool
}

// Allows reports whether the scope may read a record owned by org, tenant, and user.
// Drivers call it on every read, so a record outside the scope is not found.
func (s Scope) Allows(org, tenant, user string) bool {
	if !s.Limited || s.Operator {
		return true
	}
	return s.OrganizationID == org && s.TenantID == tenant && s.UserID == user
}

type identityKey struct{}
type attemptKey struct{}
type workerKey struct{}

// IdentityFrom returns the run principal stored on ctx.
// Tools call it to scope their own work to the party the agent acts as.
func IdentityFrom(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityKey{}).(Identity)
	return id, ok
}

// WithIdentity stores the run principal on ctx.
func WithIdentity(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityKey{}, id.Normalized())
}

// WithAttempt stores the claimed attempt on ctx. Drivers fence writes with it.
func WithAttempt(ctx context.Context, attempt int) context.Context {
	return context.WithValue(ctx, attemptKey{}, attempt)
}

// AttemptFrom returns the claimed attempt, or zero outside a claimed run.
func AttemptFrom(ctx context.Context) int {
	n, _ := ctx.Value(attemptKey{}).(int)
	return n
}

// WithWorker stores the worker id on ctx.
func WithWorker(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, workerKey{}, id)
}

// WorkerFrom returns the worker id, or "worker" when none is set.
func WorkerFrom(ctx context.Context) string {
	id, _ := ctx.Value(workerKey{}).(string)
	if id == "" {
		return "worker"
	}
	return id
}

var (
	credMu   sync.Mutex
	credHook func(context.Context, Identity) (string, error)
)

// RegisterCredentials sets the hook tools use for an outgoing token.
// The hook receives the run principal. It does not receive the caller's header.
// A nil hook clears it.
func RegisterCredentials(fn func(context.Context, Identity) (string, error)) {
	credMu.Lock()
	credHook = fn
	credMu.Unlock()
}

// Credential asks the registered hook for an outgoing token for the run on ctx.
func Credential(ctx context.Context) (string, error) {
	id, ok := IdentityFrom(ctx)
	if !ok {
		return "", fmt.Errorf("lorn: no credentials")
	}
	credMu.Lock()
	fn := credHook
	credMu.Unlock()
	if fn == nil {
		return "", fmt.Errorf("lorn: no credentials")
	}
	return fn(ctx, id)
}
