package lorn

import "context"

// Identity is optional. Empty fields mean the run has no tenant and no user.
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
// A nil Auth disables auth. Local runs need no credentials.
type Auth interface {
	Identify(ctx context.Context, authorization string) (Identity, error)
}
