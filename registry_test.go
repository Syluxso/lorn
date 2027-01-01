package lorn

import (
	"context"
	"sync"
	"testing"
)

type memAsync struct {
	mu   sync.Mutex
	recs []RunRecord
}

func (m *memAsync) Enqueue(_ context.Context, rec RunRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec.Status = "queued"
	m.recs = append(m.recs, rec)
	return nil
}

func (m *memAsync) Claim(_ context.Context) (RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.recs {
		if m.recs[i].Status == "queued" {
			m.recs[i].Status = "running"
			return m.recs[i], nil
		}
	}
	return RunRecord{}, ErrEmpty
}

func (m *memAsync) Complete(_ context.Context, id, status, errText string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.recs {
		if m.recs[i].ID == id {
			m.recs[i].Status = status
			m.recs[i].Error = errText
		}
	}
	return nil
}

func (m *memAsync) Get(_ context.Context, scope Scope, id string) (RunRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rec := range m.recs {
		if rec.ID == id && scopeAllows(scope, rec.OrganizationID, rec.TenantID, rec.UserID) {
			return rec, nil
		}
	}
	return RunRecord{}, ErrNotFound
}

type memStore struct {
	mu    sync.Mutex
	steps []StepRecord
}

func (m *memStore) AppendStep(_ context.Context, step StepRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps = append(m.steps, step)
	return nil
}

func (m *memStore) Steps(_ context.Context, scope Scope, turnID string) ([]StepRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []StepRecord
	for _, step := range m.steps {
		if step.InvocationID == turnID && (!scope.Limited || scope.Operator || step.UserID == "" || step.UserID == scope.UserID) {
			out = append(out, step)
		}
	}
	return out, nil
}

func TestCustomDriversSelectedByConfig(t *testing.T) {
	async := &memAsync{}
	mem := &memStore{}
	RegisterAsync("memq", func(context.Context, DriverConfig) (Async, error) { return async, nil })
	RegisterMemory("memstore", func(context.Context, DriverConfig) (Memory, error) { return mem, nil })

	cfg := DefaultConfig()
	cfg.Async.Driver = "memq"
	cfg.Memory.Driver = "memstore"
	rt, err := Open(context.Background(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close() })
	id, err := rt.Enqueue(context.Background(), EnqueueRequest{Input: "custom"})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.ExecuteUntilEmpty(context.Background()); err != nil {
		t.Fatal(err)
	}
	turn, err := rt.Get(context.Background(), Scope{}, id)
	if err != nil {
		t.Fatal(err)
	}
	if turn.Status != "completed" || len(turn.Steps) != 1 || turn.Steps[0].Content != "custom" {
		t.Fatalf("turn %+v", turn)
	}
}
