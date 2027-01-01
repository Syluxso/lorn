// Package sqlite is Lorn's default driver: a SQLite queue and a SQLite step store.
//
// Import it to make "sqlite" available to async.driver and memory.driver:
//
//	import _ "github.com/Syluxso/lorn/sqlite"
//
// It uses modernc.org/sqlite, so it needs no C compiler.
package sqlite

import (
	"context"
	"database/sql"
	"strings"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/runsql"
)

func init() {
	core.RegisterAsync("sqlite", func(ctx context.Context, cfg core.DriverConfig) (core.Async, error) {
		return OpenAsync(ctx, dsnOr(cfg.DSN, "lorn-async.db"))
	})
	core.RegisterMemory("sqlite", func(ctx context.Context, cfg core.DriverConfig) (core.Memory, error) {
		return OpenMemory(ctx, dsnOr(cfg.DSN, "lorn.db"))
	})
	runsql.RegisterStore("sqlite", func(ctx context.Context, dsn string) (*runsql.Store, error) {
		a, err := OpenAsync(ctx, dsnOr(dsn, "lorn-async.db"))
		if err != nil {
			return nil, err
		}
		return a.Store, nil
	})
}

func dsnOr(dsn, fallback string) string {
	if strings.TrimSpace(dsn) == "" {
		return fallback
	}
	return dsn
}

// DB returns the store's database handle, for migrations and tests.
func (m *Memory) DB() *sql.DB { return m.db }

var (
	_ core.Async             = (*Async)(nil)
	_ core.ClaimByID         = (*Async)(nil)
	_ core.Renewer           = (*Async)(nil)
	_ core.Guarder           = (*Async)(nil)
	_ core.Finder            = (*Async)(nil)
	_ core.UsageSaver        = (*Async)(nil)
	_ core.TreeCharger       = (*Async)(nil)
	_ core.ChildCounter      = (*Async)(nil)
	_ core.FenceSaver        = (*Async)(nil)
	_ core.Canceler          = (*Async)(nil)
	_ core.Memory            = (*Memory)(nil)
	_ core.ContextStore      = (*Memory)(nil)
	_ core.StepFencer        = (*Memory)(nil)
	_ core.ConversationStore = (*Memory)(nil)
	_ core.SummaryStore      = (*Memory)(nil)
)
