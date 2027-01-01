package sqlite

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/drivertest"
)

func TestSQLiteQueueConformance(t *testing.T) {
	q, err := OpenAsync(context.Background(), filepath.Join(t.TempDir(), "async.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	drivertest.RunQueue(t, q)
}

func TestSQLiteConcurrentClaims(t *testing.T) {
	path := filepath.Join(t.TempDir(), "async.db")
	var workers []core.Async
	for i := 0; i < 3; i++ {
		q, err := OpenAsync(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = q.Close() })
		workers = append(workers, q)
	}
	drivertest.RunConcurrentClaims(t, workers, 30)
}

func TestSQLiteStoreConformance(t *testing.T) {
	m, err := OpenMemory(context.Background(), filepath.Join(t.TempDir(), "memory.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	drivertest.RunStore(t, m)
}
