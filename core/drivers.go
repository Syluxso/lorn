package core

import (
	"context"
	"strings"
	"sync"
)

// Async moves runs between queued, running, and a terminal status.
// Get must apply the scope, so a record outside it returns ErrNotFound.
type Async interface {
	Enqueue(ctx context.Context, rec RunRecord) error
	Claim(ctx context.Context) (RunRecord, error)
	Complete(ctx context.Context, id, status, errText string) error
	Get(ctx context.Context, scope Scope, id string) (RunRecord, error)
}

// Memory stores steps. It does not decide which model runs.
type Memory interface {
	AppendStep(ctx context.Context, step StepRecord) error
	Steps(ctx context.Context, scope Scope, id string) ([]StepRecord, error)
}

// ContextStore keeps prior messages for invocations with context on.
// A memory driver implements it to support conversations.
type ContextStore interface {
	Prior(ctx context.Context, scope Scope, conversationID, exceptInvocationID string) ([]Message, error)
	Remember(ctx context.Context, scope Scope, conversationID, invocationID string, msgs []Message) error
}

// The interfaces below are optional async capabilities.
// The runtime checks for each one and turns the matching feature off when a driver lacks it.

// ClaimByID claims one queued run and no other. Await needs it.
type ClaimByID interface {
	ClaimID(ctx context.Context, id string) (RunRecord, error)
}

// Renewer extends a lease. Without it a lease never renews.
type Renewer interface {
	Renew(ctx context.Context, id string, until int64) error
}

// Guarder reports ErrLeaseLost when this worker no longer owns the run.
type Guarder interface {
	Guard(ctx context.Context, id string) error
}

// Finder lists runs for an owner query, scoped like Get. Runtime.Find needs it.
type Finder interface {
	Find(ctx context.Context, scope Scope, q OwnerQuery) ([]RunRecord, error)
}

// UsageSaver stores the roll-up token count on the run.
type UsageSaver interface {
	SaveUsage(ctx context.Context, id string, usage Usage) error
}

// TreeCharger counts model calls across a tree of children. Tree budgets need it.
type TreeCharger interface {
	ChargeTree(ctx context.Context, treeID string) (int, error)
}

// ChildCounter counts a run's children. The maxChildren limit needs it.
type ChildCounter interface {
	CountChildren(ctx context.Context, id string) (int, error)
}

// FenceSaver stores the text-protocol marker for one run.
type FenceSaver interface {
	SaveFence(ctx context.Context, id, fence string) error
}

// DriverConfig selects one driver by name, for example "sqlite", "postgres", or "kafka".
type DriverConfig struct {
	Driver  string `yaml:"driver"`
	DSN     string `yaml:"dsn"`
	Brokers string `yaml:"brokers"`
	Topic   string `yaml:"topic"`
	Group   string `yaml:"group"`
	// Store is the Kafka driver's shared run store: sqlite or postgres.
	// Empty picks postgres when DSN is a postgres URL, otherwise sqlite.
	Store string `yaml:"store"`
}

// AsyncOpener builds an async driver from config.
type AsyncOpener func(ctx context.Context, cfg DriverConfig) (Async, error)

// MemoryOpener builds a memory driver from config.
type MemoryOpener func(ctx context.Context, cfg DriverConfig) (Memory, error)

// registry is a name-to-value map that is safe for concurrent use.
// Names are case-insensitive.
type registry[T any] struct {
	mu sync.Mutex
	m  map[string]T
}

func (r *registry[T]) set(name string, v T) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]T{}
	}
	r.m[strings.ToLower(strings.TrimSpace(name))] = v
}

func (r *registry[T]) get(name string) (T, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.m[strings.ToLower(strings.TrimSpace(name))]
	return v, ok
}

var (
	asyncDrivers  registry[AsyncOpener]
	memoryDrivers registry[MemoryOpener]
)

// RegisterAsync adds an async driver that config can select by name.
// Driver packages call it from init, so importing the package is enough.
func RegisterAsync(name string, open AsyncOpener) { asyncDrivers.set(name, open) }

// LookupAsync returns the async driver registered under name.
func LookupAsync(name string) (AsyncOpener, bool) { return asyncDrivers.get(name) }

// RegisterMemory adds a memory driver that config can select by name.
// Driver packages call it from init, so importing the package is enough.
func RegisterMemory(name string, open MemoryOpener) { memoryDrivers.set(name, open) }

// LookupMemory returns the memory driver registered under name.
func LookupMemory(name string) (MemoryOpener, bool) { return memoryDrivers.get(name) }
