package lorn

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Syluxso/lorn/core"
	"github.com/Syluxso/lorn/internal/codec"
	"github.com/Syluxso/lorn/internal/compression"
	"github.com/Syluxso/lorn/internal/limits"
	"github.com/Syluxso/lorn/internal/modes"
	"github.com/Syluxso/lorn/internal/usage"
	lornllm "github.com/Syluxso/lorn/llm"
)

// Runtime is the agent loop. API, MCP, and CLI all call this type.
type Runtime struct {
	cfg      *Config
	async    Async
	mem      Memory
	llm      LLM
	workerID string
	Auth     Auth
	Loop     Loop
	// Progress, when set, receives every status change, saved step and usage count.
	// It runs on its own goroutine, so a slow or failing hook never holds up a run.
	Progress ProgressFunc
	// Title, when set, names a new conversation after its first exchange.
	// Without it, conversations.titleModel in config asks a model; with neither, titles stay empty.
	Title TitleFunc

	progress progress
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
		if c, ok := async.(io.Closer); ok {
			_ = c.Close()
		}
		return nil, err
	}
	rt := &Runtime{cfg: &cfg, async: async, mem: mem, Loop: DefaultLoop{}, workerID: uuid.NewString()}
	if llm == nil {
		llm = lornllm.NewRouter(rt.cfg, nil)
	}
	rt.llm = llm
	rt.cfg.Modes = modes.Merge(modes.Builtin(), rt.cfg.Modes)
	RegisterTool(spawnTool{rt: rt})
	return rt, nil
}

// Close stops progress delivery, giving the hook two seconds to catch up,
// then closes the queue and the memory store when they implement io.Closer.
func (rt *Runtime) Close() error {
	rt.closeProgress(2 * time.Second)
	var err error
	if c, ok := rt.async.(io.Closer); ok {
		err = c.Close()
	}
	if c, ok := rt.mem.(io.Closer); ok {
		if e := c.Close(); err == nil {
			err = e
		}
	}
	return err
}

// Config returns the live config. Callers may change model names on it.
func (rt *Runtime) Config() *Config { return rt.cfg }

// Async returns the queue driver the runtime opened. Type-assert it to reach a
// driver's own methods, for example *kafka.Queue's Store.
func (rt *Runtime) Async() Async { return rt.async }

// Memory returns the memory driver the runtime opened.
func (rt *Runtime) Memory() Memory { return rt.mem }

func openAsync(ctx context.Context, cfg DriverConfig) (Async, error) {
	name := strings.TrimSpace(cfg.Driver)
	if name == "" {
		name = "sqlite"
	}
	open, ok := core.LookupAsync(name)
	if !ok {
		return nil, unknownDriver("async", name)
	}
	return open(ctx, cfg)
}

func openMemory(ctx context.Context, cfg DriverConfig) (Memory, error) {
	name := strings.TrimSpace(cfg.Driver)
	if name == "" {
		name = "sqlite"
	}
	open, ok := core.LookupMemory(name)
	if !ok {
		return nil, unknownDriver("memory", name)
	}
	return open(ctx, cfg)
}

// Enqueue queues an invocation. It does not execute it.
// The returned id is the invocation id. The internal run uses the same id.
func (rt *Runtime) Enqueue(ctx context.Context, req EnqueueRequest) (string, error) {
	name := req.Invocation
	if name == "" {
		name = "agent"
	}
	var parent *RunRecord
	if req.ParentID != "" {
		if strings.TrimSpace(req.ParentType) == "" {
			req.ParentType = "invocation"
		}
		if strings.TrimSpace(req.Mode) == "" {
			return "", fmt.Errorf("lorn: child invocation needs a mode")
		}
		prec, err := rt.async.Get(ctx, Scope{}, req.ParentID)
		if err != nil {
			return "", err
		}
		parent = &prec
		req.Identity = prec.Identity()
		if err := rt.limitChild(ctx, prec, &req); err != nil {
			return "", err
		}
	}
	spec, ok := rt.cfg.Invocations[name]
	if !ok {
		return "", fmt.Errorf("lorn: unknown invocation %q", name)
	}
	envelope, withContext, err := rt.modeAndContext(spec, req)
	if err != nil {
		return "", err
	}
	env, err := rt.liveMode(envelope)
	if err != nil {
		return "", err
	}
	toolPolicy, err := limits.ResolveToolPolicy(req.ToolPolicy, spec.ToolPolicy, env.ToolPolicy)
	if err != nil {
		return "", err
	}
	maxLoops := req.MaxLoops
	if maxLoops == 0 {
		maxLoops = spec.MaxLoops
	}
	compressionDriver, compressionLimit := compression.Resolve(rt.cfg, spec, req)
	var inherited []Message
	if req.InheritContext != nil && *req.InheritContext {
		inherited = append([]Message(nil), req.ParentMessages...)
		if len(inherited) == 0 && req.ParentID != "" {
			var err error
			inherited, err = rt.parentSnapshot(ctx, req.ParentID)
			if err != nil {
				return "", err
			}
		}
	}
	depthCeil := rt.cfg.MaxChildDepth
	childCeil := rt.cfg.MaxChildren
	budgetCeil := rt.cfg.TreeBudget
	if parent != nil {
		depthCeil = parent.MaxChildDepth
		childCeil = parent.MaxChildren
		budgetCeil = parent.TreeBudget
	}
	maxChildDepth, err := limits.Chain(depthCeil, []int{spec.MaxChildDepth, env.Children.MaxDepth, req.MaxChildDepth}, false)
	if err != nil {
		return "", err
	}
	maxChildren, err := limits.Chain(childCeil, []int{spec.MaxChildren, env.Children.MaxChildren, req.MaxChildren}, false)
	if err != nil {
		return "", err
	}
	treeBudget, err := limits.Chain(budgetCeil, []int{spec.TreeBudget, req.TreeBudget}, true)
	if err != nil {
		return "", err
	}
	leaseSeconds, maxAttempts, err := rt.leaseLimits(req)
	if err != nil {
		return "", err
	}
	conversation := req.ConversationID
	if conversation == "" {
		conversation = uuid.NewString()
	}
	id := uuid.NewString()
	depth := 0
	treeID := id
	if parent != nil {
		depth = parent.Depth + 1
		treeID = parent.TreeID
		if treeID == "" {
			treeID = parent.ID
		}
	}
	rec := RunRecord{
		ID:               id,
		Invocation:       name,
		Input:            req.Input,
		Model:            req.Model,
		Mode:             envelope,
		Context:          core.BoolPtr(withContext),
		MaxLoops:         maxLoops,
		ToolPolicy:       toolPolicy,
		EntityID:         req.EntityID,
		Owner:            req.Owner,
		Compression:      compressionDriver,
		CompressionLimit: compressionLimit,
		UsageDriver:      usage.Resolve(rt.cfg, spec, req),
		OrganizationID:   req.Identity.OrganizationID,
		TenantID:         req.Identity.TenantID,
		UserID:           req.Identity.UserID,
		ParentID:         req.ParentID,
		ParentType:       req.ParentType,
		Inherited:        inherited,
		ConversationID:   conversation,
		Depth:            depth,
		TreeID:           treeID,
		MaxAttempts:      maxAttempts,
		LeaseSeconds:     leaseSeconds,
		MaxChildDepth:    maxChildDepth,
		MaxChildren:      maxChildren,
		TreeBudget:       treeBudget,
	}
	rec.SetIdentity(req.Identity)
	if err := rt.async.Enqueue(ctx, rec); err != nil {
		return "", err
	}
	rec.Status = "queued"
	rt.emitStatus(ctx, rec, "queued", "")
	return rec.ID, nil
}

// ExecuteNext claims and executes one queued run.
// It returns ErrEmpty when the queue has nothing to claim.
// It does not loop and it does not start a background process.
func (rt *Runtime) ExecuteNext(ctx context.Context) error {
	ctx = core.WithWorker(ctx, rt.workerID)
	rec, err := rt.async.Claim(ctx)
	if err != nil {
		return err
	}
	ctx = core.WithAttempt(ctx, rec.Attempt)
	rt.emitStatus(ctx, rec, "running", "")
	err = rt.executeClaimed(ctx, rec)
	if errors.Is(err, ErrCancelled) {
		return nil
	}
	return err
}

// executeClaimed runs a claimed record and fails it when the loop returns an error.
// It returns ErrCancelled when the run was cancelled and ErrLeaseLost when another worker owns it.
func (rt *Runtime) executeClaimed(ctx context.Context, rec RunRecord) error {
	err := rt.execute(ctx, rec)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrCancelled) {
		rt.release(ctx, rec.ID)
		return ErrCancelled
	}
	if errors.Is(err, ErrLeaseLost) {
		return err
	}
	cerr := rt.complete(ctx, rec, "failed", err.Error())
	switch {
	case errors.Is(cerr, ErrCancelled):
		rt.release(ctx, rec.ID)
		return ErrCancelled
	case errors.Is(cerr, ErrLeaseLost):
		return ErrLeaseLost
	}
	return err
}

// release lets a queue that holds a message for the run (Kafka) commit it.
func (rt *Runtime) release(ctx context.Context, id string) {
	if r, ok := rt.async.(interface{ Release(context.Context, string) }); ok {
		r.Release(ctx, id)
	}
}

// Await runs one invocation and waits until it finishes.
// It does not claim any other invocation.
// The wait ends when ctx ends or when runtime.await passes. The default limit is 50s.
// The poll interval starts at 200ms and grows to 1s.
func (rt *Runtime) Await(ctx context.Context, scope Scope, id string) error {
	ctx = core.WithWorker(ctx, rt.workerID)
	deadline := time.Now().Add(rt.awaitLimit())
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	wait := 200 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("lorn: invocation did not finish")
		}
		rec, err := rt.async.Get(ctx, scope, id)
		if err != nil {
			return err
		}
		switch rec.Status {
		case "completed":
			return nil
		case "failed":
			if rec.Error == "" {
				return fmt.Errorf("lorn: invocation failed")
			}
			return fmt.Errorf("%s", rec.Error)
		case "cancelled":
			return ErrCancelled
		case "queued":
			claimer, ok := rt.async.(core.ClaimByID)
			if !ok {
				return fmt.Errorf("lorn: async driver cannot run one invocation")
			}
			claimed, err := claimer.ClaimID(ctx, id)
			if err != nil {
				if err := rt.sleepAwait(ctx, deadline, wait); err != nil {
					return err
				}
				wait = growAwait(wait)
				continue
			}
			ctx = core.WithAttempt(ctx, claimed.Attempt)
			rt.emitStatus(ctx, claimed, "running", "")
			return rt.executeClaimed(ctx, claimed)
		default:
			if err := rt.sleepAwait(ctx, deadline, wait); err != nil {
				return err
			}
			wait = growAwait(wait)
		}
	}
}

func (rt *Runtime) awaitLimit() time.Duration {
	if rt.cfg != nil && strings.TrimSpace(rt.cfg.Runtime.Await) != "" {
		d, err := time.ParseDuration(rt.cfg.Runtime.Await)
		if err == nil && d > 0 {
			return d
		}
	}
	return 50 * time.Second
}

func growAwait(wait time.Duration) time.Duration {
	wait *= 2
	if wait > time.Second {
		return time.Second
	}
	return wait
}

func (rt *Runtime) sleepAwait(ctx context.Context, deadline time.Time, wait time.Duration) error {
	remain := time.Until(deadline)
	if remain <= 0 {
		return fmt.Errorf("lorn: invocation did not finish")
	}
	if wait > remain {
		wait = remain
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ExecuteUntilEmpty executes queued runs until the queue is empty.
// The worker asks for this pass. It returns when the queue is empty.
func (rt *Runtime) ExecuteUntilEmpty(ctx context.Context) error {
	for {
		err := rt.ExecuteNext(ctx)
		if err == ErrEmpty {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// Get loads an invocation and its steps. It does not return the internal run.
func (rt *Runtime) Get(ctx context.Context, scope Scope, id string) (Invocation, error) {
	rec, err := rt.async.Get(ctx, scope, id)
	if err != nil {
		return Invocation{}, err
	}
	stored, err := rt.mem.Steps(ctx, scope, id)
	if err != nil {
		return Invocation{}, err
	}
	steps := make([]Step, 0, len(stored))
	var used Usage
	for _, s := range stored {
		steps = append(steps, Step{
			ID: s.ID, Seq: s.Seq, Name: s.Name, Role: s.Role, Content: s.Content, Model: s.Model,
			UserID: s.UserID, EntityID: s.EntityID, Owner: s.Owner, Usage: s.Usage,
			ParentID: rec.ParentID, ParentType: rec.ParentType, ToolCalls: s.ToolCalls, CallID: s.CallID,
			CallerClient: s.CallerClient, CallerKind: s.CallerKind,
		})
		used = used.Add(s.Usage)
	}
	if used.Empty() {
		used = rec.Usage
	}
	who := rec.Identity()
	return Invocation{
		ID:             rec.ID,
		Name:           rec.Invocation,
		Status:         rec.Status,
		Input:          rec.Input,
		Model:          rec.Model,
		Mode:           rec.Mode,
		Context:        publicContext(rec.Context),
		OrganizationID: rec.OrganizationID,
		TenantID:       rec.TenantID,
		UserID:         rec.UserID,
		EntityID:       rec.EntityID,
		Owner:          rec.Owner,
		Usage:          used,
		ParentID:       rec.ParentID,
		ParentType:     rec.ParentType,
		Principal:      who.Principal,
		Caller:         who.Caller,
		Roles:          who.Roles,
		Claims:         who.Claims,
		Steps:          steps,
	}, nil
}

func publicContext(v *bool) *bool {
	if v == nil || *v {
		return nil
	}
	return v
}

// Trace loads the internal run for an invocation.
func (rt *Runtime) Trace(ctx context.Context, scope Scope, id string) (Trace, error) {
	rec, err := rt.async.Get(ctx, scope, id)
	if err != nil {
		return Trace{}, err
	}
	return Trace{RunID: rec.ID, InvocationID: rec.ID, Status: rec.Status, Error: rec.Error, Usage: rec.Usage}, nil
}

// Find returns invocations whose stored owner matches the query.
func (rt *Runtime) Find(ctx context.Context, scope Scope, q OwnerQuery) ([]Invocation, error) {
	list, ok := rt.async.(core.Finder)
	if !ok {
		return nil, fmt.Errorf("lorn: async driver cannot list runs")
	}
	recs, err := list.Find(ctx, scope, q)
	if err != nil {
		return nil, err
	}
	out := make([]Invocation, 0, len(recs))
	for _, rec := range recs {
		turn, err := rt.Get(ctx, scope, rec.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, turn)
	}
	return out, nil
}

func (rt *Runtime) execute(ctx context.Context, rec RunRecord) error {
	loop := rt.Loop
	if loop == nil {
		loop = DefaultLoop{}
	}
	ctx = core.WithIdentity(ctx, rec.Identity())
	ctx = core.WithAttempt(ctx, rec.Attempt)
	if f, ok := rt.mem.(core.StepFencer); ok && rec.Attempt > 0 {
		if err := f.FenceSteps(ctx, rec.ID, rec.Attempt); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		if err := rt.keepLease(runCtx, rec); err != nil {
			cancel(err)
		}
	}()
	err := loop.Run(runCtx, rt, rec)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return err
	}
	if errors.Is(err, ErrCancelled) || errors.Is(context.Cause(runCtx), ErrCancelled) {
		return ErrCancelled
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, ErrLeaseLost) {
		return ErrLeaseLost
	}
	return err
}

// Finish marks the run completed or failed.
// A replacement Loop calls this when it ends the turn.
func (rt *Runtime) Finish(ctx context.Context, id, status, errText string) error {
	rec, err := rt.async.Get(ctx, Scope{}, id)
	if err != nil {
		return err
	}
	return rt.complete(ctx, rec, status, errText)
}

// executeSteps is the default single-pass (or limited multi-pass) implementation.
// Called by DefaultLoop. Custom loops may call it or ignore it.
func (rt *Runtime) executeSteps(ctx context.Context, rec RunRecord) error {
	spec := rt.cfg.Invocations[rec.Invocation]
	env, err := rt.liveMode(rec.Mode)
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
	if len(rec.Inherited) > 0 {
		messages = append(messages, rec.Inherited...)
	}
	hist := Scope{OrganizationID: rec.OrganizationID, TenantID: rec.TenantID, UserID: rec.UserID}
	if withContext {
		if store, ok := rt.mem.(ContextStore); ok {
			prior, err := store.Prior(ctx, hist, rec.ConversationID, rec.ID)
			if err != nil {
				return err
			}
			prior, err = rt.compress(ctx, rec, hist, limits.FirstNonEmpty(rec.Model, spec.Model, env.Model), prior)
			if err != nil {
				return err
			}
			messages = append(messages, prior...)
		}
	}
	if env.Output == "tool_calls" {
		if err := modes.ValidateServitorEnvelope(rec.Input); err != nil {
			return rt.finishShaped(ctx, rec, names[0], "echo", modes.Reject(err.Error()), nil)
		}
	}
	messages = append(messages, Message{Role: "user", Content: rec.Input})
	var remembered []Message
	if withContext {
		remembered = append(remembered, Message{Role: "user", Content: rec.Input})
	}
	maxLoops := limits.MaxLoops(rt.cfg, rec)
	if rec.Attempt > 1 {
		saved, err := rt.mem.Steps(ctx, Scope{}, rec.ID)
		if err != nil {
			return err
		}
		if len(saved) > 0 {
			return rt.resumeSaved(ctx, rec, env, names, messages, remembered, saved, withContext, maxLoops, hist)
		}
	}
	seq := 1
	var roll Usage
	for i, name := range names {
		var stop bool
		seq, roll, stop, err = rt.modelPass(ctx, rec, env, name, i == len(names)-1, &messages, &remembered, withContext, seq, roll, maxLoops)
		if err != nil {
			return err
		}
		if stop {
			break
		}
	}
	return rt.finishRun(ctx, rec, hist, withContext, remembered, roll)
}

func (rt *Runtime) modelPass(ctx context.Context, rec RunRecord, env Mode, name string, last bool, messages *[]Message, remembered *[]Message, withContext bool, seq int, roll Usage, maxLoops int) (int, Usage, bool, error) {
	spec := rt.cfg.Invocations[rec.Invocation]
	step := rt.cfg.Steps[name]
	model := limits.FirstNonEmpty(rec.Model, step.Model, spec.Model, env.Model, "echo")
	if err := rt.prepareFence(ctx, &rec, model); err != nil {
		return seq, roll, false, err
	}
	var defs []ToolDef
	if last && rec.ToolPolicy != "" && rec.ToolPolicy != "none" {
		defs = visibleTools(env.Tools, env.Children.Enabled, rec.Identity(), rt.cfg != nil && rt.cfg.Security.ToolLevels)
		if len(defs) == 0 && rec.ToolPolicy == "required" {
			return seq, roll, false, fmt.Errorf("lorn: tool policy required needs a tool")
		}
	}
	loops := 0
	for {
		ok, err := rt.allowModel(ctx, rec)
		if err != nil {
			return seq, roll, false, err
		}
		if !ok {
			return seq, roll, true, nil
		}
		if err := rt.renewLease(ctx, rec); err != nil {
			return seq, roll, false, err
		}
		if err := rt.guard(ctx, rec.ID); err != nil {
			return seq, roll, false, err
		}
		callMessages := *messages
		if step.System != "" {
			callMessages = append(append([]Message{}, *messages...), Message{Role: "system", Content: step.System})
		}
		if rec.TextProtocol && rec.Fence != "" {
			callMessages = append(callMessages, Message{Role: "system", Content: "Emit tool calls only between <<" + rec.Fence + ">> and <</" + rec.Fence + ">>."})
		}
		call := Completion{Model: model, Messages: callMessages, Tools: defs}
		out, err := rt.llm.Complete(ctx, call)
		if err != nil {
			return seq, roll, false, err
		}
		loops++
		text, err := modes.Shape(env, out.Text)
		if err != nil {
			return seq, roll, false, err
		}
		calls := assignCallIDs(callsFromResult(rec, out))
		if text == "" && len(calls) > 0 {
			text = codec.CanonicalToolCalls(calls)
		}
		*messages = append(*messages, Message{Role: "assistant", Content: text})
		if withContext {
			*remembered = append(*remembered, Message{Role: "assistant", Content: text})
		}
		used, err := rt.recordStep(ctx, rec, StepRecord{
			ID: uuid.NewString(), InvocationID: rec.ID, Seq: seq, Name: name, Role: "assistant", Content: text, Model: out.Model, ToolCalls: calls,
		}, call, out, true)
		if err != nil {
			return seq, roll, false, err
		}
		roll = roll.Add(used)
		seq++
		if len(defs) == 0 || len(calls) == 0 {
			if rec.ToolPolicy == "required" && last && loops == 1 && len(calls) == 0 {
				return seq, roll, false, fmt.Errorf("lorn: tool policy required got no tool call")
			}
			return seq, roll, false, nil
		}
		if loops >= maxLoops {
			return seq, roll, false, nil
		}
		toolCtx := context.WithValue(ctx, loopKey{}, loopState{rec: rec, messages: *messages, remaining: maxLoops - loops})
		for _, res := range callTools(toolCtx, calls, env.Tools, rec.ToolPolicy) {
			content := toolResultText(res)
			msg := Message{Role: "tool", Content: content}
			*messages = append(*messages, msg)
			if withContext {
				*remembered = append(*remembered, msg)
			}
			if _, err := rt.recordStep(ctx, rec, StepRecord{
				ID: uuid.NewString(), InvocationID: rec.ID, Seq: seq, Name: res.Name, Role: "tool", Content: content, Model: model, CallID: res.ID,
			}, Completion{}, CompletionResult{}, false); err != nil {
				return seq, roll, false, err
			}
			seq++
		}
	}
}

func (rt *Runtime) recordStep(ctx context.Context, rec RunRecord, step StepRecord, call Completion, out CompletionResult, count bool) (Usage, error) {
	if count {
		u, err := usage.Count(ctx, rt.cfg, call, out, rec.UsageDriver)
		if err != nil {
			return Usage{}, err
		}
		step.Usage = u
	}
	step.UserID = rec.UserID
	step.EntityID = rec.EntityID
	step.Owner = rec.Owner
	step.ParentID = rec.ParentID
	step.ParentType = rec.ParentType
	step.CallerClient = rec.CallerClient
	step.CallerKind = rec.CallerKind
	step.Attempt = rec.Attempt
	if err := rt.guard(ctx, rec.ID); err != nil {
		return Usage{}, err
	}
	if err := rt.mem.AppendStep(ctx, step); err != nil {
		return Usage{}, err
	}
	rt.emitStep(ctx, rec, step)
	return step.Usage, nil
}

func saveRunUsage(ctx context.Context, async Async, id string, used Usage) error {
	if used.Empty() {
		return nil
	}
	store, ok := async.(core.UsageSaver)
	if !ok {
		return nil
	}
	return store.SaveUsage(ctx, id, used)
}

func (rt *Runtime) finishShaped(ctx context.Context, rec RunRecord, name, model, text string, _ []Message) error {
	if _, err := rt.recordStep(ctx, rec, StepRecord{
		ID: uuid.NewString(), InvocationID: rec.ID, Seq: 1, Name: name, Role: "assistant", Content: text, Model: model,
	}, Completion{}, CompletionResult{}, false); err != nil {
		return err
	}
	return rt.complete(ctx, rec, "completed", "")
}

func (rt *Runtime) finishRun(ctx context.Context, rec RunRecord, hist Scope, withContext bool, remembered []Message, roll Usage) error {
	if err := rt.guard(ctx, rec.ID); err != nil {
		return err
	}
	if withContext {
		if store, ok := rt.mem.(ContextStore); ok {
			if err := store.Remember(ctx, hist, rec.ConversationID, rec.ID, remembered); err != nil {
				return err
			}
		}
		rt.touchConversation(ctx, rec, hist, remembered)
	}
	if err := saveRunUsage(ctx, rt.async, rec.ID, roll); err != nil {
		return err
	}
	return rt.complete(ctx, rec, "completed", "")
}

func (rt *Runtime) allowModel(ctx context.Context, rec RunRecord) (bool, error) {
	if rec.TreeBudget <= 0 {
		return true, nil
	}
	tree := rec.TreeID
	if tree == "" {
		tree = rec.ID
	}
	c, ok := rt.async.(core.TreeCharger)
	if !ok {
		return true, nil
	}
	n, err := c.ChargeTree(ctx, tree)
	if err != nil {
		return false, err
	}
	return n <= rec.TreeBudget, nil
}

func (rt *Runtime) renewLease(ctx context.Context, rec RunRecord) error {
	r, ok := rt.async.(core.Renewer)
	if !ok {
		return nil
	}
	sec := rec.LeaseSeconds
	if sec <= 0 {
		sec = 30
	}
	return r.Renew(ctx, rec.ID, time.Now().Add(time.Duration(sec)*time.Second).Unix())
}

func (rt *Runtime) keepLease(ctx context.Context, rec RunRecord) error {
	sec := rec.LeaseSeconds
	if sec <= 0 {
		sec = 30
	}
	every := time.Duration(sec) * time.Second / 3
	if every < 15*time.Millisecond {
		every = 15 * time.Millisecond
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := rt.renewLease(ctx, rec); err != nil {
				return err
			}
			if err := rt.guard(ctx, rec.ID); err != nil {
				return err
			}
		}
	}
}

func (rt *Runtime) guard(ctx context.Context, id string) error {
	g, ok := rt.async.(core.Guarder)
	if !ok {
		return nil
	}
	return g.Guard(ctx, id)
}

func (rt *Runtime) prepareFence(ctx context.Context, rec *RunRecord, model string) error {
	spec, ok := rt.cfg.Models[model]
	if !ok || !spec.TextProtocol {
		return nil
	}
	rec.TextProtocol = true
	if rec.Fence != "" {
		return nil
	}
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	rec.Fence = hex.EncodeToString(buf)
	if s, ok := rt.async.(core.FenceSaver); ok {
		return s.SaveFence(ctx, rec.ID, rec.Fence)
	}
	return nil
}

func (rt *Runtime) leaseLimits(req EnqueueRequest) (int, int, error) {
	lease := 30
	if rt.cfg != nil && strings.TrimSpace(rt.cfg.Runtime.Lease) != "" {
		d, err := time.ParseDuration(rt.cfg.Runtime.Lease)
		if err != nil {
			return 0, 0, fmt.Errorf("lorn: runtime lease: %w", err)
		}
		lease = int(d.Seconds())
		if lease <= 0 {
			lease = 30
		}
	}
	attempts := 3
	if rt.cfg != nil && rt.cfg.Runtime.MaxAttempts > 0 {
		attempts = rt.cfg.Runtime.MaxAttempts
	}
	if req.LeaseSeconds > 0 {
		if req.LeaseSeconds > lease {
			return 0, 0, fmt.Errorf("lorn: limit %d is above the ceiling %d", req.LeaseSeconds, lease)
		}
		lease = req.LeaseSeconds
	}
	if req.MaxAttempts > 0 {
		if req.MaxAttempts > attempts {
			return 0, 0, fmt.Errorf("lorn: limit %d is above the ceiling %d", req.MaxAttempts, attempts)
		}
		attempts = req.MaxAttempts
	}
	return lease, attempts, nil
}

func assignCallIDs(calls []ToolCall) []ToolCall {
	out := append([]ToolCall(nil), calls...)
	for i := range out {
		if out[i].ID == "" {
			out[i].ID = uuid.NewString()
		}
	}
	return out
}

func (rt *Runtime) resumeSaved(ctx context.Context, rec RunRecord, env Mode, names []string, messages []Message, remembered []Message, saved []StepRecord, withContext bool, maxLoops int, hist Scope) error {
	var roll Usage
	for _, step := range saved {
		if step.Role == "assistant" || step.Role == "tool" {
			messages = append(messages, Message{Role: step.Role, Content: step.Content})
			if withContext {
				remembered = append(remembered, Message{Role: step.Role, Content: step.Content})
			}
		}
		roll = roll.Add(step.Usage)
	}
	seq := saved[len(saved)-1].Seq + 1
	missing, _ := pendingToolCalls(saved)
	name := names[len(names)-1]
	model := limits.FirstNonEmpty(rec.Model, env.Model, "echo")
	if len(missing) > 0 {
		for _, call := range missing {
			if !toolRetrySafe(call.Name) {
				return fmt.Errorf("lorn: tool %s is not retry-safe", call.Name)
			}
		}
		toolCtx := context.WithValue(ctx, loopKey{}, loopState{rec: rec, messages: messages, remaining: maxLoops})
		for _, res := range callTools(toolCtx, missing, env.Tools, rec.ToolPolicy) {
			content := toolResultText(res)
			messages = append(messages, Message{Role: "tool", Content: content})
			if withContext {
				remembered = append(remembered, Message{Role: "tool", Content: content})
			}
			if _, err := rt.recordStep(ctx, rec, StepRecord{
				ID: uuid.NewString(), InvocationID: rec.ID, Seq: seq, Name: res.Name, Role: "tool", Content: content, Model: model, CallID: res.ID,
			}, Completion{}, CompletionResult{}, false); err != nil {
				return err
			}
			seq++
		}
	}
	last := saved[len(saved)-1]
	if last.Role == "assistant" && len(last.ToolCalls) == 0 && len(missing) == 0 {
		return rt.finishRun(ctx, rec, hist, withContext, remembered, roll)
	}
	if rec.ToolPolicy == "" || rec.ToolPolicy == "none" {
		return rt.finishRun(ctx, rec, hist, withContext, remembered, roll)
	}
	_, roll, _, err := rt.modelPass(ctx, rec, env, name, true, &messages, &remembered, withContext, seq, roll, maxLoops)
	if err != nil {
		return err
	}
	return rt.finishRun(ctx, rec, hist, withContext, remembered, roll)
}

func pendingToolCalls(steps []StepRecord) ([]ToolCall, bool) {
	var last []ToolCall
	byID := map[string]bool{}
	byName := map[string]int{}
	for _, step := range steps {
		if step.Role == "assistant" && len(step.ToolCalls) > 0 {
			last = step.ToolCalls
		}
		if step.Role == "tool" {
			if step.CallID != "" {
				byID[step.CallID] = true
			}
			byName[step.Name]++
		}
	}
	var missing []ToolCall
	used := map[string]int{}
	for _, call := range last {
		if call.ID != "" && byID[call.ID] {
			continue
		}
		if call.ID == "" && used[call.Name] < byName[call.Name] {
			used[call.Name]++
			continue
		}
		missing = append(missing, call)
	}
	return missing, len(last) > 0 && len(missing) == 0
}

func toolRetrySafe(name string) bool {
	tool, ok := core.LookupTool(name)
	if !ok {
		return false
	}
	type safe interface{ RetrySafe() bool }
	s, ok := tool.(safe)
	return ok && s.RetrySafe()
}

func (rt *Runtime) callerScope(id Identity) Scope {
	if rt.Auth == nil {
		return Scope{}
	}
	id = id.Normalized()
	return Scope{
		OrganizationID: id.OrganizationID,
		TenantID:       id.TenantID,
		UserID:         id.UserID,
		Limited:        !id.Operator,
		Operator:       id.Operator,
	}
}
