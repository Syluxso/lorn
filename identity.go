package lorn

import (
	"context"
	"crypto/subtle"
	"strings"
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

// Auth plugs an external identity check into the API and MCP surfaces.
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
