// Package postgres is a Postgres step store for Lorn.
//
// Import it to make "postgres" available to memory.driver:
//
//	import _ "github.com/Syluxso/lorn/postgres"
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/Syluxso/lorn/core"
)

func init() {
	core.RegisterMemory("postgres", func(ctx context.Context, cfg core.DriverConfig) (core.Memory, error) {
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, fmt.Errorf("lorn: postgres memory driver needs a dsn")
		}
		return OpenMemory(ctx, cfg.DSN)
	})
}

// DB returns the store's database handle, for migrations and tests.
func (m *Memory) DB() *sql.DB { return m.db }

var (
	_ core.Memory       = (*Memory)(nil)
	_ core.ContextStore = (*Memory)(nil)
)
