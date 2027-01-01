package lorn

import (
	"context"
	"fmt"
	"net/http"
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
	rt := &Runtime{cfg: &cfg, async: async, mem: mem}
	if llm == nil {
		llm = Router{cfg: rt.cfg, client: http.DefaultClient}
	}
	rt.llm = llm
	return rt, nil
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
		if open, ok := lookupAsync(cfg.Driver); ok {
			return open(ctx, cfg)
		}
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
		if open, ok := lookupMemory(cfg.Driver); ok {
			return open(ctx, cfg)
		}
		return nil, fmt.Errorf("lorn: unknown memory driver %q", cfg.Driver)
	}
}

// SubmitRequest starts one turn.
type SubmitRequest struct {
	Turn     string
	Input    string
	Model    string
	Identity Identity
}

// Submit enqueues a turn. It does not execute it. Call Drain to execute the queue.
// The returned id is the turn id. The internal run uses the same id.
func (rt *Runtime) Submit(ctx context.Context, req SubmitRequest) (string, error) {
	name := req.Turn
	if name == "" {
		name = "agent"
	}
	if _, ok := rt.cfg.Turns[name]; !ok {
		return "", fmt.Errorf("lorn: unknown turn %q", name)
	}
	rec := RunRecord{
		ID:             uuid.NewString(),
		Turn:           name,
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

// Get loads a turn and its steps. It does not return the internal run.
func (rt *Runtime) Get(ctx context.Context, id string) (Turn, error) {
	rec, err := rt.async.Get(ctx, id)
	if err != nil {
		return Turn{}, err
	}
	stored, err := rt.mem.Steps(ctx, id)
	if err != nil {
		return Turn{}, err
	}
	steps := make([]Step, 0, len(stored))
	for _, s := range stored {
		steps = append(steps, Step{
			ID: s.ID, Seq: s.Seq, Name: s.Name, Role: s.Role, Content: s.Content, Model: s.Model,
		})
	}
	return Turn{
		ID:             rec.ID,
		Name:           rec.Turn,
		Status:         rec.Status,
		Input:          rec.Input,
		Model:          rec.Model,
		OrganizationID: rec.OrganizationID,
		TenantID:       rec.TenantID,
		UserID:         rec.UserID,
		Steps:          steps,
	}, nil
}

// Trace loads the internal run for a turn.
func (rt *Runtime) Trace(ctx context.Context, id string) (Trace, error) {
	rec, err := rt.async.Get(ctx, id)
	if err != nil {
		return Trace{}, err
	}
	return Trace{RunID: rec.ID, TurnID: rec.ID, Status: rec.Status, Error: rec.Error}, nil
}

func (rt *Runtime) execute(ctx context.Context, rec RunRecord) error {
	spec := rt.cfg.Turns[rec.Turn]
	names := spec.Steps
	if len(names) == 0 {
		names = []string{"reply"}
	}
	messages := []Message{{Role: "user", Content: rec.Input}}
	for i, name := range names {
		step := rt.cfg.Steps[name]
		if step.System != "" {
			messages = append(messages, Message{Role: "system", Content: step.System})
		}
		model := firstNonEmpty(rec.Model, step.Model, spec.Model, "echo")
		out, err := rt.llm.Complete(ctx, Completion{Model: model, Messages: messages})
		if err != nil {
			return err
		}
		messages = append(messages, Message{Role: "assistant", Content: out.Text})
		if err := rt.mem.AppendStep(ctx, StepRecord{
			ID:      uuid.NewString(),
			TurnID:  rec.ID,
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
