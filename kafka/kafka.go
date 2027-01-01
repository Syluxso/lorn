// Package kafka is a Kafka queue for Lorn.
//
// Import it to make "kafka" available to async.driver:
//
//	import _ "github.com/Syluxso/lorn/kafka"
//
// The topic carries only a signed run id. Run status lives in a shared store:
// SQLite (async.dsn is a file) for processes on one machine, or Postgres
// (async.store: postgres, async.dsn a postgres URL) for workers on several hosts;
// the host must then also import github.com/Syluxso/lorn/postgres.
// LORN_QUEUE_KEY is required.
package kafka

import (
	"context"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/runsql"
)

func init() {
	core.RegisterAsync("kafka", func(ctx context.Context, cfg core.DriverConfig) (core.Async, error) {
		return Open(ctx, cfg)
	})
}

// Store returns the shared run store, for tests.
func (k *Queue) Store() *runsql.Store { return k.store }

var (
	_ core.Async        = (*Queue)(nil)
	_ core.ClaimByID    = (*Queue)(nil)
	_ core.Renewer      = (*Queue)(nil)
	_ core.Guarder      = (*Queue)(nil)
	_ core.Finder       = (*Queue)(nil)
	_ core.UsageSaver   = (*Queue)(nil)
	_ core.TreeCharger  = (*Queue)(nil)
	_ core.ChildCounter = (*Queue)(nil)
	_ core.FenceSaver   = (*Queue)(nil)
	_ core.Canceler     = (*Queue)(nil)
)
