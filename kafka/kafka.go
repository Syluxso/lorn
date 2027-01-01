// Package kafka is a Kafka queue for Lorn.
//
// Import it to make "kafka" available to async.driver:
//
//	import _ "github.com/Syluxso/lorn/kafka"
//
// The topic carries only a signed run id. Run status lives in a shared SQLite store
// (async.dsn), so processes on one machine share it. LORN_QUEUE_KEY is required.
package kafka

import (
	"context"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/sqlite"
)

func init() {
	core.RegisterAsync("kafka", func(ctx context.Context, cfg core.DriverConfig) (core.Async, error) {
		return Open(ctx, cfg)
	})
}

// Store returns the shared run store, for tests.
func (k *Queue) Store() *sqlite.Async { return k.store }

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
)
