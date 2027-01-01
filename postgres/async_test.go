package postgres

import (
	"context"
	"testing"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/drivertest"
	"github.com/Syluxso/lorn/internal/pgtest"
)

func TestPostgresQueueConformance(t *testing.T) {
	q, err := OpenAsync(context.Background(), pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	drivertest.RunQueue(t, q)
}

// Each worker opens its own pool, as a worker on another host would.
func TestPostgresWorkersNeverClaimTheSameRun(t *testing.T) {
	dsn := pgtest.DSN(t)
	var workers []core.Async
	for i := 0; i < 4; i++ {
		q, err := OpenAsync(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = q.Close() })
		workers = append(workers, q)
	}
	drivertest.RunConcurrentClaims(t, workers, 60)
}

func TestPostgresStoreConformance(t *testing.T) {
	m, err := OpenMemory(context.Background(), pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	drivertest.RunStore(t, m)
}
