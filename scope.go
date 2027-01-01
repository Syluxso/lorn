package lorn

import "errors"

// ErrNotFound means the invocation is missing or outside the caller scope.
// HTTP maps this to 404.
var ErrNotFound = errors.New("lorn: not found")

// Scope is the caller. Auth fills it. A zero Scope is the local scope.
// Limited matches organization, tenant, and user. Operator reads every row.
type Scope struct {
	OrganizationID string
	TenantID       string
	UserID         string
	Limited        bool
	Operator       bool
}

func scopeAllows(scope Scope, org, tenant, user string) bool {
	if !scope.Limited || scope.Operator {
		return true
	}
	return scope.OrganizationID == org && scope.TenantID == tenant && scope.UserID == user
}

type workerKey struct{}

type loopKey struct{}

type loopState struct {
	rec       RunRecord
	messages  []Message
	remaining int
}
