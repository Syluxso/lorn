// Package postgres is a Postgres queue and step store for Lorn.
//
// Import it to make "postgres" available to async.driver and memory.driver:
//
//	import _ "github.com/Syluxso/lorn/postgres"
//
// Both need a dsn. The queue claims with FOR UPDATE SKIP LOCKED, so workers on
// several hosts can share one database. The Kafka driver can use it as its shared
// run store (async.store: postgres).
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/runsql"
)

func init() {
	core.RegisterAsync("postgres", func(ctx context.Context, cfg core.DriverConfig) (core.Async, error) {
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, fmt.Errorf("lorn: postgres async driver needs a dsn")
		}
		return OpenAsync(ctx, cfg.DSN)
	})
	core.RegisterMemory("postgres", func(ctx context.Context, cfg core.DriverConfig) (core.Memory, error) {
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, fmt.Errorf("lorn: postgres memory driver needs a dsn")
		}
		return OpenMemory(ctx, cfg.DSN)
	})
	runsql.RegisterStore("postgres", func(ctx context.Context, dsn string) (*runsql.Store, error) {
		if strings.TrimSpace(dsn) == "" {
			return nil, fmt.Errorf("lorn: postgres run store needs a dsn")
		}
		a, err := OpenAsync(ctx, dsn)
		if err != nil {
			return nil, err
		}
		return a.Store, nil
	})
}

// DB returns the queue's database handle, for migrations and tests.
func (a *Async) DB() *sql.DB { return a.db }

// DB returns the store's database handle, for migrations and tests.
func (m *Memory) DB() *sql.DB { return m.db }

var (
	_ core.Async        = (*Async)(nil)
	_ core.ClaimByID    = (*Async)(nil)
	_ core.Renewer      = (*Async)(nil)
	_ core.Guarder      = (*Async)(nil)
	_ core.Finder       = (*Async)(nil)
	_ core.UsageSaver   = (*Async)(nil)
	_ core.TreeCharger  = (*Async)(nil)
	_ core.ChildCounter = (*Async)(nil)
	_ core.FenceSaver   = (*Async)(nil)
	_ core.Canceler     = (*Async)(nil)

	_ core.Memory            = (*Memory)(nil)
	_ core.ContextStore      = (*Memory)(nil)
	_ core.StepFencer        = (*Memory)(nil)
	_ core.ConversationStore = (*Memory)(nil)
	_ core.SummaryStore      = (*Memory)(nil)
)
