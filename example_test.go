package lorn_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"

	"github.com/Syluxso/lorn"
	"github.com/Syluxso/lorn/core"
	_ "github.com/Syluxso/lorn/sqlite"
)

// Open a runtime, enqueue one invocation, and wait for it.
func Example() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "lorn")
	defer os.RemoveAll(dir)

	cfg := lorn.DefaultConfig() // SQLite queue and store, the echo model
	cfg.Async.DSN = filepath.Join(dir, "async.db")
	cfg.Memory.DSN = filepath.Join(dir, "lorn.db")

	rt, err := lorn.Open(ctx, cfg, nil) // nil LLM uses the config router
	if err != nil {
		fmt.Println(err)
		return
	}
	defer rt.Close()

	id, _ := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "hello"})
	if err := rt.Await(ctx, lorn.Scope{}, id); err != nil {
		fmt.Println(err)
		return
	}
	inv, _ := rt.Get(ctx, lorn.Scope{}, id)
	fmt.Println(inv.Status, inv.Steps[0].Content)
	// Output: completed hello
}

// Mount Lorn's HTTP API and MCP endpoint on a host's own server, and run a worker beside it.
func ExampleRuntime_HTTPHandler() {
	ctx := context.Background()
	rt, err := lorn.Open(ctx, lorn.DefaultConfig(), nil)
	if err != nil {
		return
	}
	defer rt.Close()

	// The host decides who is calling. Lorn takes identity only from Auth.
	rt.Auth = lorn.TokenAuth{Token: "dev", Identity: lorn.Identity{
		Principal: lorn.Principal{OrganizationID: "org-1", UserID: "user-1"},
	}}

	go func() { _ = rt.Work(ctx) }() // runs runtime.driver, for example poll

	mux := http.NewServeMux()
	mux.Handle("/agent/", http.StripPrefix("/agent", rt.HTTPHandler()))
	mux.Handle("/agent/mcp", http.StripPrefix("/agent", rt.MCPHandler()))
	_ = rt.HTTPServer(":8080", mux) // timeouts from config; call ListenAndServe
}

// A tool scoped to the party the agent acts as.
type orgRows struct{}

func (orgRows) Name() string        { return "org_rows" }
func (orgRows) Description() string { return "Rows for this organization." }
func (orgRows) Level() string       { return "org" } // used when security.toolLevels is on
func (orgRows) Call(ctx context.Context, args map[string]any) (string, error) {
	id, _ := lorn.IdentityFrom(ctx)
	token, err := lorn.Credential(ctx) // the host's hook; never the caller's header
	if err != nil {
		return "", err
	}
	_ = token
	return "rows for " + id.Principal.OrganizationID, nil
}

// Register a tool, an outgoing-credentials hook, and a per-principal model hook.
func ExampleRegisterTool() {
	lorn.RegisterTool(orgRows{})
	lorn.RegisterCredentials(func(ctx context.Context, id lorn.Identity) (string, error) {
		if id.Principal.OrganizationID == "" {
			return "", errors.New("no organization")
		}
		return "service-token-for-" + id.Principal.OrganizationID, nil
	})
	lorn.RegisterModelHook(func(ctx context.Context, id lorn.Identity, model string) (lorn.ModelPlan, error) {
		return lorn.ModelPlan{Driver: "claude", Model: "claude-sonnet-5-6", APIKey: os.Getenv("ANTHROPIC_API_KEY")}, nil
	})
	lorn.RegisterModelHook(nil) // a nil hook keeps the config model
}

// A queue processor of your own, selected by runtime.driver.
type myProcessor struct{ exec lorn.Exec }

func (p myProcessor) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := p.exec(ctx); err != nil && !errors.Is(err, lorn.ErrEmpty) {
			return err
		}
	}
	return ctx.Err()
}

func ExampleRegisterProcessor() {
	lorn.RegisterProcessor("mine", func(cfg lorn.Config, exec lorn.Exec) (lorn.Processor, error) {
		return myProcessor{exec: exec}, nil // exec is Runtime.ExecuteNext
	})
	cfg := lorn.DefaultConfig()
	cfg.Runtime.Driver = "mine"
}

// A memory driver of your own. Import core, implement the interface, register it by name.
type memStore struct{ steps map[string][]core.StepRecord }

func (m *memStore) AppendStep(_ context.Context, s core.StepRecord) error {
	m.steps[s.InvocationID] = append(m.steps[s.InvocationID], s)
	return nil
}

func (m *memStore) Steps(_ context.Context, scope core.Scope, id string) ([]core.StepRecord, error) {
	var out []core.StepRecord
	for _, s := range m.steps[id] {
		if scope.Limited && !scope.Operator && s.UserID != scope.UserID {
			continue // a driver applies the scope on every read
		}
		out = append(out, s)
	}
	return out, nil
}

func ExampleRegisterMemory() {
	core.RegisterMemory("inmem", func(ctx context.Context, cfg core.DriverConfig) (core.Memory, error) {
		return &memStore{steps: map[string][]core.StepRecord{}}, nil
	})
	cfg := lorn.DefaultConfig()
	cfg.Memory.Driver = "inmem"
}
