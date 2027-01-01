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
	Loop  Loop
}

// Open builds a runtime from config. A nil LLM uses Echo.
// A nil Loop uses DefaultLoop.
func Open(ctx context.Context, cfg Config, llm LLM) (*Runtime, error) {
	async, err := openAsync(ctx, cfg.Async)
	if err != nil {
		return nil, err
	}
	mem, err := openMemory(ctx, cfg.Memory)
	if err != nil {
		return nil, err
	}
	rt := &Runtime{cfg: &cfg, async: async, mem: mem, Loop: DefaultLoop{}}
	if llm == nil {
		llm = Router{cfg: rt.cfg, client: http.DefaultClient}
	}
	rt.llm = llm
	rt.cfg.Envelopes = mergeEnvelopes(BuiltinEnvelopes(), rt.cfg.Envelopes)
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
		return OpenKafka(ctx, cfg)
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
	Envelope string
	Context  *bool
	MaxLoops int
	ToolMode string
	Identity Identity
}

// Submit enqueues a turn. It does not execute it. Call Drain to execute the queue.
// The returned id is the turn id. The internal run uses the same id.
func (rt *Runtime) Submit(ctx context.Context, req SubmitRequest) (string, error) {
	name := req.Turn
	if name == "" {
		name = "agent"
	}
	spec, ok := rt.cfg.Turns[name]
	if !ok {
		return "", fmt.Errorf("lorn: unknown turn %q", name)
	}
	envelope, withContext, err := rt.envelopeAndContext(spec, req)
	if err != nil {
		return "", err
	}
	env, err := rt.liveEnvelope(envelope)
	if err != nil {
		return "", err
	}
	toolMode, err := resolveToolMode(req.ToolMode, spec.ToolMode, env.ToolMode)
	if err != nil {
		return "", err
	}
	maxLoops := req.MaxLoops
	if maxLoops == 0 {
		maxLoops = spec.MaxLoops
	}
	rec := RunRecord{
		ID:             uuid.NewString(),
		Turn:           name,
		Input:          req.Input,
		Model:          req.Model,
		Envelope:       envelope,
		Context:        boolPtr(withContext),
		MaxLoops:       maxLoops,
		ToolMode:       toolMode,
		OrganizationID: req.Identity.OrganizationID,
		TenantID:       req.Identity.TenantID,
		UserID:         req.Identity.UserID,
	}
	if err := rt.async.Enqueue(ctx, rec); err != nil {
		return "", err
	}
	return rec.ID, nil
}

// ExecuteOne claims and executes one queued run.
// It returns ErrEmpty when the queue has nothing to claim.
// It does not loop and it does not start a background process.
func (rt *Runtime) ExecuteOne(ctx context.Context) error {
	rec, err := rt.async.Claim(ctx)
	if err != nil {
		return err
	}
	if err := rt.execute(ctx, rec); err != nil {
		_ = rt.async.Complete(ctx, rec.ID, "failed", err.Error())
		return err
	}
	return nil
}

// Drain executes queued runs until the queue is empty.
// The caller asked for this pass. It returns when the queue is empty.
func (rt *Runtime) Drain(ctx context.Context) error {
	for {
		err := rt.ExecuteOne(ctx)
		if err == ErrEmpty {
			return nil
		}
		if err != nil {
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
		Envelope:       rec.Envelope,
		Context:        publicContext(rec.Context),
		OrganizationID: rec.OrganizationID,
		TenantID:       rec.TenantID,
		UserID:         rec.UserID,
		Steps:          steps,
	}, nil
}

func publicContext(v *bool) *bool {
	if v == nil || *v {
		return nil
	}
	return v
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
	loop := rt.Loop
	if loop == nil {
		loop = DefaultLoop{}
	}
	return loop.Run(ctx, rt, rec)
}

// Finish marks the run completed or failed.
// A replacement Loop calls this when it ends the turn.
func (rt *Runtime) Finish(ctx context.Context, id, status, errText string) error {
	return rt.async.Complete(ctx, id, status, errText)
}

// executeSteps is the default single-pass (or limited multi-pass) implementation.
// Called by DefaultLoop. Custom loops may call it or ignore it.
func (rt *Runtime) executeSteps(ctx context.Context, rec RunRecord) error {
	spec := rt.cfg.Turns[rec.Turn]
	env, err := rt.liveEnvelope(rec.Envelope)
	if err != nil {
		return err
	}
	names := spec.Steps
	if len(names) == 0 {
		names = []string{"reply"}
	}
	withContext := rec.Context == nil || *rec.Context
	var messages []Message
	if env.System != "" {
		messages = append(messages, Message{Role: "system", Content: env.System})
	}
	if withContext {
		if store, ok := rt.mem.(ContextStore); ok {
			prior, err := store.Prior(ctx, rec.Turn, rec.ID)
			if err != nil {
				return err
			}
			messages = append(messages, prior...)
		}
	}
	if env.Output == "tool_calls" {
		if err := validateServitorEnvelope(rec.Input); err != nil {
			return rt.finishShaped(ctx, rec, names[0], "echo", rejectJSON(err.Error()), nil)
		}
	}
	messages = append(messages, Message{Role: "user", Content: rec.Input})
	var remembered []Message
	if withContext {
		remembered = append(remembered, Message{Role: "user", Content: rec.Input})
	}
	maxLoops := maxLoopsFor(rt.cfg, rec)
	seq := 1
	for i, name := range names {
		step := rt.cfg.Steps[name]
		callMessages := messages
		if step.System != "" {
			callMessages = append(append([]Message{}, messages...), Message{Role: "system", Content: step.System})
		}
		model := firstNonEmpty(rec.Model, step.Model, spec.Model, env.Model, "echo")
		var defs []ToolDef
		if i == len(names)-1 && rec.ToolMode != "" && rec.ToolMode != "none" {
			defs = visibleTools(env.Tools)
			if len(defs) == 0 && rec.ToolMode == "required" {
				return fmt.Errorf("lorn: tool mode required needs a tool")
			}
		}
		out, err := rt.llm.Complete(ctx, Completion{Model: model, Messages: callMessages, Tools: defs})
		if err != nil {
			return err
		}
		text, err := shapeOutput(env, out.Text)
		if err != nil {
			return err
		}
		messages = append(messages, Message{Role: "assistant", Content: text})
		if withContext {
			remembered = append(remembered, Message{Role: "assistant", Content: text})
		}
		if err := rt.mem.AppendStep(ctx, StepRecord{
			ID:      uuid.NewString(),
			TurnID:  rec.ID,
			Seq:     seq,
			Name:    name,
			Role:    "assistant",
			Content: text,
			Model:   out.Model,
		}); err != nil {
			return err
		}
		seq++
		if len(defs) > 0 {
			calls := parseToolCalls(text)
			loops := 1
			if rec.ToolMode == "required" && len(calls) == 0 {
				return fmt.Errorf("lorn: tool mode required got no tool call")
			}
			for len(calls) > 0 && loops < maxLoops {
				for _, res := range callTools(ctx, calls, env.Tools, rec.ToolMode) {
					content := toolResultText(res)
					msg := Message{Role: "tool", Content: content}
					messages = append(messages, msg)
					if withContext {
						remembered = append(remembered, msg)
					}
					if err := rt.mem.AppendStep(ctx, StepRecord{
						ID:      uuid.NewString(),
						TurnID:  rec.ID,
						Seq:     seq,
						Name:    res.Name,
						Role:    "tool",
						Content: content,
						Model:   model,
					}); err != nil {
						return err
					}
					seq++
				}
				out, err = rt.llm.Complete(ctx, Completion{Model: model, Messages: messages, Tools: defs})
				if err != nil {
					return err
				}
				text, err = shapeOutput(env, out.Text)
				if err != nil {
					return err
				}
				messages = append(messages, Message{Role: "assistant", Content: text})
				if withContext {
					remembered = append(remembered, Message{Role: "assistant", Content: text})
				}
				if err := rt.mem.AppendStep(ctx, StepRecord{
					ID:      uuid.NewString(),
					TurnID:  rec.ID,
					Seq:     seq,
					Name:    name,
					Role:    "assistant",
					Content: text,
					Model:   out.Model,
				}); err != nil {
					return err
				}
				seq++
				loops++
				calls = parseToolCalls(text)
			}
		}
	}
	if withContext {
		if store, ok := rt.mem.(ContextStore); ok {
			if err := store.Remember(ctx, rec.Turn, rec.ID, remembered); err != nil {
				return err
			}
		}
	}
	return rt.async.Complete(ctx, rec.ID, "completed", "")
}

func (rt *Runtime) finishShaped(ctx context.Context, rec RunRecord, name, model, text string, _ []Message) error {
	if err := rt.mem.AppendStep(ctx, StepRecord{
		ID:      uuid.NewString(),
		TurnID:  rec.ID,
		Seq:     1,
		Name:    name,
		Role:    "assistant",
		Content: text,
		Model:   model,
	}); err != nil {
		return err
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
