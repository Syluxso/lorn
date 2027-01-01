package lorn

import (
	"context"
	"fmt"
	"strings"
)

// Identity is optional. Empty fields mean the turn has no tenant and no user.
type Identity struct {
	OrganizationID string
	TenantID       string
	UserID         string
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

// TokenAuth is a small bearer-token hook. Production can supply its own Auth.
type TokenAuth struct {
	Token    string
	Identity Identity
}

// Identify returns the configured identity when the bearer token matches.
func (a TokenAuth) Identify(_ context.Context, authorization string) (Identity, error) {
	const prefix = "Bearer "
	if !strings.HasPrefix(authorization, prefix) || strings.TrimPrefix(authorization, prefix) != a.Token {
		return Identity{}, fmt.Errorf("lorn: unauthorized")
	}
	return a.Identity, nil
}
