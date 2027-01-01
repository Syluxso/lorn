package core

import "errors"

// ErrEmpty means the async queue has no queued run.
var ErrEmpty = errors.New("lorn: no queued run")

// ErrNotFound means the invocation is missing or outside the caller scope.
// HTTP maps this to 404.
var ErrNotFound = errors.New("lorn: not found")

// ErrUnauthenticated means the host rejected the credentials.
// HTTP and HTTP MCP map it to 401.
var ErrUnauthenticated = errors.New("lorn: unauthenticated")

// ErrForbidden means the host refused the action.
// HTTP and HTTP MCP map it to 403.
var ErrForbidden = errors.New("lorn: forbidden")

// ErrLeaseLost means this worker no longer owns the run.
// It must not write a step or finish the run.
var ErrLeaseLost = errors.New("lorn: lease lost")

// ErrCancelled means the invocation was cancelled. A worker stops at the next step boundary.
// HTTP maps it to 409.
var ErrCancelled = errors.New("lorn: invocation cancelled")

// ErrFinished means the invocation already ended, so it cannot be cancelled.
// HTTP maps it to 409.
var ErrFinished = errors.New("lorn: invocation already finished")
