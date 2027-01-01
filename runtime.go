package lorn

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// Runtime is the agent loop. API, MCP, and CLI all call this type.
type Runtime struct {
	cfg   *Config
	async Async
	mem   Memory
	llm   LLM
	Auth  Auth
}

// Open builds a runtime from config. A nil LLM uses Echo.
func Open(ctx context.Context, cfg Config, llm LLM) (*Runtime, error) {
	async, err := openAsync(ctx, cfg.Async)
	if err != nil {
		return nil, err
	}
	mem, err := openMemory(ctx, cfg.Memory)
	if err != nil {
		return nil, err
	}
	if llm == nil {
		llm = Echo{}
	}
	return &Runtime{cfg: &cfg, async: async, mem: mem, llm: llm}, nil
}

// Config returns the live config. Callers may change model names on it.
func (rt *Runtime) Config() *Config { return rt.cfg }

func openAsync(ctx context.Context, cfg DriverConfig) (Async, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Driver)) {
	case "", "sqlite":
		dsn := cfg.DSN
		if dsn == "" {
			dsn = "lorn-async.db"
		}
		return OpenSQLiteAsync(ctx, dsn)
	case "kafka":
		return Kafka{Brokers: cfg.Brokers}, nil
	default:
		return nil, fmt.Errorf("lorn: unknown async driver %q", cfg.Driver)
	}
}

func openMemory(ctx context.Context, cfg DriverConfig) (Memory, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Driver)) {
	case "", "sqlite":
		dsn := cfg.DSN
		if dsn == "" {
			dsn = "lorn.db"
		}
		return OpenSQLiteMemory(ctx, dsn)
	case "postgres":
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, fmt.Errorf("lorn: postgres memory driver needs a dsn")
		}
		return OpenPostgresMemory(ctx, cfg.DSN)
	default:
		return nil, fmt.Errorf("lorn: unknown memory driver %q", cfg.Driver)
	}
}

// SubmitRequest starts one run.
type SubmitRequest struct {
	Kind     string
	Input    string
	Model    string
	Identity Identity
}

// Submit enqueues a run. It does not execute it. Call Drain to run the queue.
func (rt *Runtime) Submit(ctx context.Context, req SubmitRequest) (string, error) {
	kind := req.Kind
	if kind == "" {
		kind = "agent"
	}
	if _, ok := rt.cfg.Runs[kind]; !ok {
		return "", fmt.Errorf("lorn: unknown run %q", kind)
	}
	rec := RunRecord{
		ID:             uuid.NewString(),
		Kind:           kind,
		Input:          req.Input,
		Model:          req.Model,
		OrganizationID: req.Identity.OrganizationID,
		TenantID:       req.Identity.TenantID,
		UserID:         req.Identity.UserID,
	}
	if err := rt.async.Enqueue(ctx, rec); err != nil {
		return "", err
	}
	return rec.ID, nil
}

// Drain claims and executes queued runs until the queue is empty.
func (rt *Runtime) Drain(ctx context.Context) error {
	for {
		rec, err := rt.async.Claim(ctx)
		if err == ErrEmpty {
			return nil
		}
		if err != nil {
			return err
		}
		if err := rt.execute(ctx, rec); err != nil {
			_ = rt.async.Complete(ctx, rec.ID, "failed", err.Error())
			return err
		}
	}
}

// Get loads a run and its turns.
func (rt *Runtime) Get(ctx context.Context, id string) (RunRecord, []TurnRecord, error) {
	rec, err := rt.async.Get(ctx, id)
	if err != nil {
		return RunRecord{}, nil, err
	}
	turns, err := rt.mem.Turns(ctx, id)
	if err != nil {
		return RunRecord{}, nil, err
	}
	return rec, turns, nil
}

func (rt *Runtime) execute(ctx context.Context, rec RunRecord) error {
	spec := rt.cfg.Runs[rec.Kind]
	names := spec.Turns
	if len(names) == 0 {
		names = []string{"reply"}
	}
	messages := []Message{{Role: "user", Content: rec.Input}}
	for i, name := range names {
		turn := rt.cfg.Turns[name]
		if turn.System != "" {
			messages = append(messages, Message{Role: "system", Content: turn.System})
		}
		model := firstNonEmpty(rec.Model, turn.Model, spec.Model, "echo")
		out, err := rt.llm.Complete(ctx, Completion{Model: model, Messages: messages})
		if err != nil {
			return err
		}
		messages = append(messages, Message{Role: "assistant", Content: out.Text})
		if err := rt.mem.AppendTurn(ctx, TurnRecord{
			ID:      uuid.NewString(),
			RunID:   rec.ID,
			Seq:     i + 1,
			Name:    name,
			Role:    "assistant",
			Content: out.Text,
			Model:   out.Model,
		}); err != nil {
			return err
		}
	}
	return rt.async.Complete(ctx, rec.ID, "completed", "")
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
