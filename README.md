<p align="center">
  <img src="logo.svg" alt="Lorn" width="200">
</p>

<p align="center">
  <a href="https://lornio.org">lornio.org</a>
</p>

# Lorn

Lorn is a headless, async agent runtime written in Go. Module `github.com/Syluxso/lorn`. Version `0.3.0`. The licence is Apache-2.0. Copyright 2027 Nyberg Technology.

Lorn is a library first, with a ready-made program on top. Use it either way:

- **Inside your own program.** Import `github.com/Syluxso/lorn` and only the drivers you use. Call the facade, mount its HTTP and MCP handlers on your own server, and plug in your own auth, tools and hooks.
- **As the `lorn` program.** It imports every driver and serves the CLI, an HTTP API and an MCP server from one config file.

Both run the same code. The `lorn` program is just the first host of the public API. It has no private access that your program lacks.

```sh
go install github.com/Syluxso/lorn/cmd/lorn@latest
lorn invocation --input "hello"
```

From a checkout, `go run ./cmd/lorn invocation --input "hello"` does the same.

That command enqueues one invocation and waits. The default model, echo, repeats the input, so no API key is needed. The program prints the id, `completed`, and one step.

## Using Lorn in your program

```sh
go get github.com/Syluxso/lorn
go get github.com/Syluxso/lorn/postgres   # only if you use Postgres
go get github.com/Syluxso/lorn/kafka      # only if you use Kafka
```

```go
import (
	"github.com/Syluxso/lorn"
	_ "github.com/Syluxso/lorn/sqlite" // registers "sqlite" for async.driver and memory.driver
)

cfg := lorn.DefaultConfig()         // SQLite queue and store, the echo model
rt, err := lorn.Open(ctx, cfg, nil) // nil LLM uses the config router
if err != nil {
	return err
}
defer rt.Close()

id, _ := rt.Enqueue(ctx, lorn.EnqueueRequest{Input: "hello"})
_ = rt.Await(ctx, lorn.Scope{}, id) // runs this invocation, or waits while a worker does
inv, _ := rt.Get(ctx, lorn.Scope{}, id)
fmt.Println(inv.Status, inv.Steps[0].Content) // completed hello
```

A driver is compiled in only when you import its package. Kafka and Postgres are separate Go modules, so a program that imports only `lorn` and `lorn/sqlite` has neither in its `go.mod` or `go.sum`, and downloads neither. CI checks this on every push. If config names a driver whose package you did not import, `Open` tells you what to import:

```text
lorn: async driver "sqlite" is not registered; import _ "github.com/Syluxso/lorn/sqlite"
```

### Mount the HTTP API and MCP on your own server

```go
rt.Auth = myAuth{} // your identity check; see Principal below

go func() { _ = rt.Work(ctx) }() // runs runtime.driver, for example poll, until ctx ends

mux := http.NewServeMux()
mux.Handle("/agent/", http.StripPrefix("/agent", rt.HTTPHandler()))
mux.Handle("/agent/mcp", http.StripPrefix("/agent", rt.MCPHandler()))
srv := rt.HTTPServer(":8080", mux) // header, read, write and idle timeouts from config
log.Fatal(srv.ListenAndServe())
```

`rt.HTTPHandler()` is a plain `http.Handler`, so it mounts on any router. With Gin, for example: `router.Any("/agent/*any", gin.WrapH(http.StripPrefix("/agent", rt.HTTPHandler())))`. `rt.ServeMCP(ctx, os.Stdin, os.Stdout)` speaks MCP over stdio. [examples/embed](examples/embed/main.go) is a complete host program.

### What you can plug in

| To change | Use |
| --- | --- |
| Who the caller is | `rt.Auth`, your `lorn.Auth` |
| The tools the model may call | `lorn.RegisterTool` |
| The token a tool sends to another service | `lorn.RegisterCredentials` |
| The driver, model and API key for one run | `lorn.RegisterModelHook` |
| A queue or store | `lorn.RegisterAsync`, `lorn.RegisterMemory` |
| A model provider | `lorn.RegisterLLM` |
| Context compression | `lorn.RegisterCompression` |
| Token counting | `lorn.RegisterUsage` |
| The long-running queue processor | `lorn.RegisterProcessor` |
| The loop itself | `rt.Loop` |
| Live progress: every status change, step and usage count | `rt.Progress` |
| A new conversation's title | `rt.Title`, or `conversations.titleModel` in config |

Every one of these has its interface in the `core` package. `lorn` re-exports all of them, so most programs import only `lorn`.

### Writing a driver

A driver package imports `github.com/Syluxso/lorn/core`, not the facade. It implements `core.Async` or `core.Memory` and registers itself from `init`:

```go
func init() {
	core.RegisterMemory("mystore", func(ctx context.Context, cfg core.DriverConfig) (core.Memory, error) {
		return Open(ctx, cfg.DSN)
	})
}
```

Every read takes a `core.Scope`, and the driver must return `core.ErrNotFound` for a record outside it. `scope.Allows(org, tenant, user)` makes that check. An async driver can also implement the optional capabilities below. The runtime checks for each one, and turns off the matching feature when a driver lacks it.

| Interface | Needed for |
| --- | --- |
| `core.ClaimByID` | `Await` |
| `core.Renewer`, `core.Guarder` | Leases, and fencing a worker that lost its lease |
| `core.Finder` | `Runtime.Find` |
| `core.UsageSaver` | The token roll-up on the run |
| `core.TreeCharger` | `treeBudget` |
| `core.ChildCounter` | `maxChildren` |
| `core.FenceSaver` | Text tool-call protocol |
| `core.Canceler` | `Runtime.Cancel` |

A memory driver can implement these:

| Interface | Needed for |
| --- | --- |
| `core.ContextStore` | Conversations: history for context-on invocations |
| `core.StepFencer` | Refusing a step written by an attempt that was replaced |
| `core.ConversationStore` | `Runtime.Conversations`, titles, rename and delete |
| `core.SummaryStore` | Reusing a `summary` compression instead of writing it on every call |

The SQLite and Postgres drivers implement every capability. They share their queries, in [internal/runsql](internal/runsql/runsql.go) and [internal/memsql](internal/memsql/memsql.go), so they behave the same. [internal/drivertest](internal/drivertest/drivertest.go) is the conformance suite both run: use it as the checklist for your own driver.

## Packages

| Package | Public | What it holds |
| --- | --- | --- |
| `lorn` | yes | The facade: `Open`, `Enqueue`, `ExecuteNext`, `ExecuteUntilEmpty`, `Await`, `Get`, `Trace`, `Find`, `Cancel`, `Conversations`, `HTTPHandler`, `MCPHandler`, `ServeMCP`, `Work`, and every name from `core` |
| `lorn/core` | yes | Records, interfaces, errors, registries and hooks. Standard library only |
| `lorn/sqlite` | yes | SQLite queue and store. Registers `sqlite` |
| `lorn/postgres` | yes | Postgres queue and store. Registers `postgres` for async and memory |
| `lorn/kafka` | yes | Kafka queue, with its run store in SQLite or Postgres. Registers `kafka` for async |
| `lorn/llm` | yes | The model router and the `echo`, `openai`, `grok` and `claude` drivers. Standard library only |
| `lorn/tools` | yes | The optional starter tool, `echo_args` |
| `cmd/lorn` | program | The ready-made CLI, HTTP and MCP program. Imports every driver |
| `examples/embed` | program | A small host program that embeds Lorn |
| `internal/...` | no | Codecs, config loading, modes, compression, usage, limits, the shared SQL queue and store (`runsql`, `memsql`), the HTTP and MCP handlers, the worker, the CLI, and test helpers |

Code under `internal/` can change in any release. Build against the public packages.

### Modules

Lorn is one repository with four modules you can depend on:

| Module | Requires | Tag |
| --- | --- | --- |
| `github.com/Syluxso/lorn` | uuid, yaml, cobra, modernc SQLite | `v0.3.0` |
| `github.com/Syluxso/lorn/postgres` | `lorn`, pgx | `postgres/v0.3.0` |
| `github.com/Syluxso/lorn/kafka` | `lorn`, franz-go | `kafka/v0.3.0` |
| `github.com/Syluxso/lorn/cmd/lorn` | `lorn`, `kafka`, `postgres` | `cmd/lorn/v0.3.0` |

`internal/integration` is a fifth module with only the tests that combine drivers, such as Kafka with a Postgres run store.

- **Use the same version of every Lorn module.** The driver modules use Lorn's internal packages, so they are released together and tested together.
- **Kafka does not need Postgres.** Its run store is SQLite unless config picks Postgres. Then import `lorn/postgres` as well; Kafka finds it by name. Without the import, `Open` says so:

  ```text
  lorn: run store "postgres" is not registered: import _ "github.com/Syluxso/lorn/postgres"
  ```

- **Working on Lorn:** `go.work` at the root ties the modules to the checkout, so a change in one is seen by the others at once. `go test ./...` runs one module; CI runs it in each module directory. `GOWORK=off` builds a module on its own, as a user would.

## Changes in 0.3.0

0.3.0 reorganises the module into the packages above. Behaviour is unchanged. Most programs need one new import line.

- **Postgres and Kafka are their own modules.** `go get github.com/Syluxso/lorn/postgres` or `.../kafka` as well as `lorn`, at the same version. See [Modules](#modules).
- **Import the drivers you use.** The root package no longer opens SQLite, Postgres or Kafka by itself. Add `_ "github.com/Syluxso/lorn/sqlite"` to keep the default config working, and `lorn/postgres` or `lorn/kafka` if config names them. The `lorn` program imports all three.
- **Driver types moved and were renamed.**
  - `lorn.SQLiteAsync` and `lorn.OpenSQLiteAsync` are now `sqlite.Async` and `sqlite.OpenAsync`.
  - `lorn.SQLiteMemory` and `lorn.OpenSQLiteMemory` are now `sqlite.Memory` and `sqlite.OpenMemory`.
  - `lorn.PostgresMemory` and `lorn.OpenPostgresMemory` are now `postgres.Memory` and `postgres.OpenMemory`.
  - `lorn.Kafka` and `lorn.OpenKafka` are now `kafka.Queue` and `kafka.Open`.
  - `lorn.Router` is now `llm.Router`, built with `llm.NewRouter`.
- **The `lorn/runtime` package is gone.** Its name clashed with Go's standard `runtime`.
  - `runtime.Start(ctx, cfg, llm)` is now `lorn.StartWorker(ctx, cfg, llm)`.
  - `runtime.Register` is now `lorn.RegisterProcessor`.
  - `runtime.Runtime` is now `lorn.Processor`, and `runtime.Exec` is now `lorn.Exec`.
  - A program that already holds a `*Runtime` calls `rt.Work(ctx)`.
- **HTTP and MCP are methods.** `lorn.Handler(rt)`, `lorn.MCPHandler(rt)`, `lorn.ServeStdio(ctx, rt, in, out)` and `lorn.Serve(rt, addr)` still work for 0.3, but are deprecated. Use `rt.HTTPHandler()`, `rt.MCPHandler()`, `rt.ServeMCP(ctx, in, out)` and `rt.HTTPServer(addr, nil).ListenAndServe()`.
- **The HTTP MCP endpoint now applies `http.maxBytes`** to its request body, like the HTTP API.
- **The MCP `inputSchema` now lists `conversationId` and `await`,** which the handler already read.
- **Everything else keeps its name:** `lorn.Config`, `lorn.Identity`, `lorn.EnqueueRequest`, `lorn.RegisterTool`, `lorn.TokenAuth`, `lorn.WindowCompression`, `lorn.EchoTool` and the rest. They are aliases of the `core` names, so values pass freely between `lorn` and `core`.

### New in 0.3.0

These are additions. Nothing that worked before changes.

- **Progress hook.** Set `rt.Progress` to receive every status change, saved step and usage count, in order. It runs on its own goroutine, so a slow or failing hook never holds up a run. See [Progress](#progress).
- **Cancel.** `rt.Cancel(ctx, scope, id)`, `POST /v1/invocations/{id}/cancel`, the MCP tool `lorn_cancel` and `lorn cancel` stop an invocation and its children. See [Cancel](#cancel).
- **Conversation records.** `rt.Conversations`, `Conversation`, `RenameConversation` and `DeleteConversation`, with HTTP routes, MCP tools and `lorn conversations`. A new conversation can be titled by `rt.Title` or by `conversations.titleModel`. See [Conversations](#conversations).
- **Summary compression.** `compression.driver: summary` has the model summarise older messages, saves the summary and reuses it. See [Compression](#compression).
- **A Postgres queue.** `async.driver: postgres` claims with `FOR UPDATE SKIP LOCKED`, so workers on several hosts share one database. The Kafka driver can keep its run store there too (`async.store: postgres`).
- **Fenced step writes.** A step written by an attempt that lost its lease is refused by the store itself, not only by the queue check before it.
- **New status `cancelled`,** and new errors `lorn.ErrCancelled` and `lorn.ErrFinished`. HTTP maps both to `409`.
- **Existing SQLite and Postgres files upgrade in place.** Open adds the new columns and tables.
- **`rt.Async()` and `rt.Memory()`** return the drivers the runtime opened, so a host can reach a driver's own methods, for example `rt.Async().(*kafka.Queue).Store()`.

## At a glance

| Mode | Use it when |
| --- | --- |
| `chat` | You want history for one conversation. |
| `judge` | You want a JSON verdict: pass, fail, or hold. |
| `servitor` | The input must be a servitor.v1 envelope. The output must be tool calls or a rejection. The protocol field name stays `envelope`. |
| `blind` | You want one shot and no history. |

`lorn enqueue` prints the id and returns. The worker runs the queue. `lorn invocation` and `lorn run` enqueue, then wait for that id only.

## Reference

An **invocation** is one piece of work. A **step** is one model call in that invocation. A **run** is the internal queue record. The run id equals the invocation id. You see the run only on a trace.

## Loop

1. Config names the invocation, its model, and its step names in order.
2. `Enqueue` only enqueues a run. SQLite is the default queue (`lorn-async.db`). Enqueue does not start work.
3. `ExecuteNext` claims and executes one run when the caller asks. `ExecuteUntilEmpty` repeats that until the queue is empty, then returns. Neither starts a background process.
4. Memory stores each step. SQLite is the default (`lorn.db`).
5. The run status becomes `completed` or `failed`.

`toolPolicy` chooses the tool path. `none` is the default. That path is one model pass for each named step. `auto`, `required`, `sequential`, and `parallel` pass tool definitions on the last step and execute tool calls. `maxLoops` caps those model calls. The default is `8`. A per-invocation value wins. `0` keeps the config value. `toolPolicy` `none` ignores `maxLoops`.

`lorn invocation`, `lorn run`, `lorn serve`, and `lorn mcp` call `Await` for the id they just enqueued. A request does not execute a different invocation. `ExecuteUntilEmpty` is for the worker. The long-running runtime is not part of those commands.

`Await` stops when the caller's context ends, or when `runtime.await` passes. The default is `50s`. That is under the default HTTP write timeout of `60s`. A longer run should use `"await": false` and then `GET` the id. The poll starts at `200ms` and grows to `1s`. It does not poll every few milliseconds. The timeout error is `lorn: invocation did not finish`.

Model for a step, first non-empty wins: enqueue `--model` / JSON `model`, then the step `model`, then the invocation `model`, then the mode `model`, then `echo`.

An unknown model name uses echo. The step still records the name you sent. A driver name that is not registered returns `lorn: unknown model driver "..."`.

`echo` repeats the last user message. It ignores tool definitions. Tool calls are data on the completion. The loop does not read a `tool_calls` object out of assistant text. A model sets `textProtocol: true` to opt into text tool calls. That path is off by default. The marker is random for each run. `openai` and `grok` POST `{baseUrl}/chat/completions` with `Authorization: Bearer` from `apiKeyEnv`. `grok` default base is `https://api.x.ai/v1`. `claude` POSTs `{baseUrl}/v1/messages` with header `x-api-key` and `anthropic-version: 2023-06-01`. Default base is `https://api.anthropic.com`. System messages are sent as the Claude `system` field. `max_tokens` is `1024`. When the completion has tools, `openai` and `grok` send a `tools` array of `{type:function, function:{name, description, parameters}}`. `claude` sends `{name, description, input_schema}`. A provider `tool_calls` or `tool_use` reply is stored as structured tool calls. The text form stays `{"tool_calls":[{"name":"...","arguments":{}}]}` when the provider sent no separate text.

HTTP models time out. Empty `timeout` means `60s`. `echo` ignores `timeout`.

The CLI loads config once per process. `lorn serve` keeps that config in memory. There is no reload endpoint. Code that holds `*Runtime` can change `Runtime.Config()` and the next invocation uses it.

The built-in queue and store drivers register themselves when you import their package: `lorn/sqlite`, `lorn/postgres`, `lorn/kafka`. The model drivers are always registered. Call `RegisterAsync`, `RegisterMemory`, and `RegisterLLM` for your own drivers before `Open`. The name in config selects the driver.

## Config

Zero flags uses the defaults: SQLite, invocation `agent`, step `reply`, model `echo`. Copy `lorn.example.yaml` to override.

```yaml
async:
  driver: sqlite          # sqlite | postgres | kafka | a RegisterAsync name; import the driver package
  dsn: lorn-async.db      # postgres: postgres://user:pass@host/db?sslmode=disable
  brokers: host:9092      # kafka only
  topic: lorn.runs        # kafka default
  group: lorn             # kafka default
  store: ""               # kafka only: sqlite | postgres; empty picks postgres for a postgres dsn
memory:
  driver: sqlite          # sqlite | postgres | a RegisterMemory name; import the driver package
  dsn: lorn.db            # postgres: postgres://user:pass@host/db?sslmode=disable
runtime:
  driver: none            # none | poll | a RegisterProcessor name
  interval: 250ms         # sleep after an empty database claim
maxLoops: 8               # cap when a tool policy is on; toolPolicy none ignores this
compression:
  driver: none            # none | window | summary | a RegisterCompression name
  limit: 0                # compress when context has more messages than this
  model: ""               # summary only: the model that writes it; empty uses the run's model
conversations:
  titleModel: ""          # ask this model for a title after a conversation's first exchange
usage:
  driver: none            # none | provider | estimate | a RegisterUsage name
  missing: ignore         # ignore | estimate
  fields: [input, output, total]
invocations:
  agent:
    model: echo
    steps: [reply]
    maxLoops: 0           # 0 uses the config value
    toolPolicy: none      # none | auto | required | sequential | parallel
    mode: ""              # chat | judge | servitor | blind | a config mode
steps:
  reply:
    model: ""             # empty inherits the invocation model
    system: ""            # optional system message sent before the call
models:
  echo:
    driver: echo
  openai:
    driver: openai
    baseUrl: https://api.openai.com/v1
    apiKeyEnv: OPENAI_API_KEY
    model: gpt-6-luna          # env OPENAI_MODEL overrides this
    timeout: 60s
  grok:
    driver: grok
    baseUrl: https://api.x.ai/v1
    apiKeyEnv: XAI_API_KEY
    model: grok-4.7            # env XAI_MODEL overrides this
    timeout: 60s
  claude:
    driver: claude
    baseUrl: https://api.anthropic.com
    apiKeyEnv: ANTHROPIC_API_KEY
    model: claude-sonnet-5-6   # env ANTHROPIC_MODEL overrides this
    timeout: 60s
```

`driver: kafka` with empty `brokers` fails at open with `lorn: kafka async driver needs brokers`. Kafka also requires the environment variable `LORN_QUEUE_KEY`. Open fails without it: `lorn: kafka async driver needs LORN_QUEUE_KEY`. SQLite does not use that key.

Kafka carries one signed message per run: `{"id","sig"}`. The run row, its status, its lease, and its principal live in the shared store at `async.dsn`. A file path is a SQLite store, which processes on one machine can share. A `postgres://` URL, or `store: postgres`, is a Postgres store, which workers on any host can share. Another process that opens the same store and the same topic can claim the run and read the result. A restart still sees rows written before it stopped. `Get` does not depend on the memory of the process that enqueued the run.

The message is only the id and the signature:

```json
{"id":"<run id>","sig":"<hex hmac-sha256>"}
```

The signature is HMAC-SHA256 with the key in `LORN_QUEUE_KEY`. The signed text is the run id, the input, the organization id, the tenant id, the user id, the platform flag, the caller client, the caller kind, the group ids in sorted order, the roles in sorted order, and the claims in sorted key order. The worker runs the row only when that signature matches. A message that is not JSON, a message with an empty id or an empty signature, a missing row, and a signature that does not match go to `<topic>.dlq`. The dead-letter record has an `error` header. The worker then commits the original message and continues. One bad message does not stop a later run. An altered row stays queued. The worker does not run it. The default topic is `lorn.runs`. The dead-letter topic is `lorn.runs.dlq`.

```yaml
runtime:
  lease: 30s
  maxAttempts: 3
  await: 50s          # Await gives up after this. Keep it under http.writeTimeout.
http:
  headerTimeout: 5s
  readTimeout: 15s
  writeTimeout: 60s
  idleTimeout: 60s
  maxBytes: 1048576      # 1 MiB request body
maxChildDepth: 0         # 0 means no children. A positive value is the ceiling.
maxChildren: 0           # 0 means no children. Count is per parent.
treeBudget: 0            # 0 means no cap on model calls in the tree.
models:
  echo:
    driver: echo
    textProtocol: false  # true opts this model into fenced text tool calls
```

Each limit resolves in this order: config, then the named invocation, then the mode, then the enqueue call. Each level may only lower the value. Only config holds the ceiling. A request above the ceiling returns `lorn: limit N is above the ceiling M`. A negative limit returns `lorn: limit N is negative`.

`maxChildDepth` `0` and `maxChildren` `0` mean no children. A positive request against that ceiling is refused. `treeBudget` `0` means no cap. A later level may set a finite budget. A request cannot exceed a positive budget. The root invocation's own model calls count toward the budget. A spent budget stops further model calls. The run still completes.

## Scope

Identity comes from `Runtime.Auth`. The CLI does not set `Auth`. `Auth` nil is one local scope. `Get`, `Trace`, and `Find` then behave as one user.

When `Auth` is set, the scope is the organization, tenant, and user from `Identify`. Those three fields must all match the row. A miss returns `lorn: not found`. HTTP maps that to `404`. It does not return `403`.

`Identity.Operator` true is an operator scope. That scope can read every row. The flag is an `Auth` result. A request body cannot set it.

The queue worker claims every tenant. A caller cannot read or run another tenant's id.

```go
rt.Auth = lorn.TokenAuth{
    Tokens: map[string]lorn.Identity{
        "alpha": {OrganizationID: "o1", TenantID: "t1", UserID: "u1"},
        "ops":   {Operator: true},
    },
}
```

`TokenAuth` is for development. It compares every configured token with `subtle.ConstantTimeCompare`. It does not stop at the first match. A bad token returns `ErrUnauthenticated` (`lorn: unauthenticated`). Production code supplies its own `Auth`. Leave `Auth` nil to skip the check.

The host returns `ErrUnauthenticated` or `ErrForbidden`. HTTP and HTTP MCP map those to `401` and `403`. Lorn does not choose `403` by itself. Any other identity error is `500`.

## Principal

The principal is the party the agent acts as. The caller is who started the run. The host sets both. Lorn stores them and does not add a second permission check.

A library caller sets `EnqueueRequest.Identity`. HTTP and HTTP MCP take identity only from `Runtime.Auth`. The JSON body, the MCP arguments, the model output, a tool result, and a child request cannot set or change it. A child always receives the parent's principal and caller.

```go
id := lorn.Identity{
    Principal: lorn.Principal{
        UserID: "bob", GroupIDs: []string{"support"},
        TenantID: "ten", OrganizationID: "org",
    },
    Caller: lorn.Caller{ClientID: "billing", Kind: "service"},
    Roles:  []string{"reader"},
    Claims: map[string]string{"team": "blue"},
}
```

| Field | Meaning |
| --- | --- |
| `principal.userId` | The person the agent acts as. |
| `principal.groupIds` | Group ids from the host. Lorn does not check that a group sits inside one tenant. |
| `principal.tenantId` | Tenant id. |
| `principal.organizationId` | Organization id. |
| `principal.platform` | Platform flag. Lorn uses it only so that caller's reads are not limited to one row owner. |
| `caller.clientId` | Client that started the run. |
| `caller.kind` | `user`, `service`, or `operator`. Recorded for audit. It does not change what the agent may do. |
| `roles`, `claims` | Facts from the host. Lorn stores them and does not interpret them. |

`OrganizationID`, `TenantID`, `UserID`, and `Operator` on `Identity` still work. They mirror the principal. `Operator: true` is the platform flag.

Before each tool call the worker puts that identity on the context. A tool reads it with `lorn.IdentityFrom(ctx)`. Arguments from the model are not identity. A tool that wants another service's token calls `lorn.Credential(ctx)`. That calls the hook from `lorn.RegisterCredentials`. The hook sees the principal. It does not see the caller's `Authorization` header. Lorn does not store, log, or put that header on the run, the step, or the tool context.

`security.toolLevels` is off by default. Off means every visible tool is offered. On means a tool is offered only when the principal reaches the tool's level. A tool declares the level with `Level() string`. A tool with no level is always offered.

| Level | The principal reaches it when |
| --- | --- |
| `user` | `userId` is set |
| `group` | at least one group id is set |
| `tenant` | `tenantId` is set |
| `org` | `organizationId` is set |
| `platform` | `platform` is true |

A user id alone does not reach an org tool. A principal that carries both a user id and an organization id reaches both tools in the same run. A missing level, and the level `any`, are always offered. An unknown level is not offered. `lorn.spawn` stays hidden unless `children.enabled` is true. Tool levels do not change that rule.

```go
type orgTool struct{}

func (orgTool) Name() string        { return "org_rows" }
func (orgTool) Description() string { return "rows for this organization" }
func (orgTool) Level() string       { return "org" }
func (orgTool) Call(ctx context.Context, args map[string]any) (string, error) {
    id, _ := lorn.IdentityFrom(ctx)
    return id.Principal.OrganizationID, nil
}
```

Set the switch in config. The default is off.

```yaml
security:
  toolLevels: true
```

`lorn.RegisterCredentials` supplies an outgoing token. The hook receives the run identity. It does not receive `Authorization`.

```go
lorn.RegisterCredentials(func(ctx context.Context, id lorn.Identity) (string, error) {
    if id.Caller.Kind == "service" && id.Principal.UserID == "bob" {
        return "outgoing-token", nil
    }
    return "", errors.New("lorn: no credentials")
})
```

A tool calls `token, err := lorn.Credential(ctx)`. Lorn does not keep the caller's header in the SQLite files.

`lorn.RegisterModelHook` chooses the driver, model id, API key, and base URL for one run from its principal. With no hook, the config model and `apiKeyEnv` are unchanged. The hook's API key replaces the environment key for that call.

```go
lorn.RegisterModelHook(func(ctx context.Context, id lorn.Identity, model string) (lorn.ModelPlan, error) {
    return lorn.ModelPlan{Driver: "openai", Model: model, APIKey: "key-" + id.Principal.UserID}, nil
})
```

A service enqueue for user Bob reaches only Bob. The host sets the principal. A model argument that names another user does not change it.

```go
_, err := rt.Enqueue(ctx, lorn.EnqueueRequest{
    Invocation: "agent",
    Input:      "read my row",
    Identity: lorn.Identity{
        Principal: lorn.Principal{UserID: "bob", TenantID: "ten", OrganizationID: "org"},
        Caller:    lorn.Caller{ClientID: "billing", Kind: "service"},
    },
})
```

The finished invocation includes the principal and the caller when they are set. Empty values stay out of the JSON. A step includes `callerClient` and `callerKind` when they are set.

```json
"principal": {"userId": "bob", "tenantId": "ten", "organizationId": "org"},
"caller": {"clientId": "billing", "kind": "service"}
```

The caller is stored on the run, on each step, and with the usage counts on those rows. `Find` accepts `CallerClient` and `CallerKind`. Empty fields do not filter.

```go
list, _ := rt.Find(ctx, lorn.Scope{}, lorn.OwnerQuery{CallerClient: "billing", CallerKind: "service"})
```

## Conversations

History is one conversation id plus organization, tenant, and user. The same conversation id for a different user does not share messages.

| Caller | Omitted conversation id |
| --- | --- |
| CLI | The invocation name. Two local `lorn invocation --mode chat` calls share history. |
| HTTP and MCP | A new id. The calls do not share history. |
| Library | A new id, unless `EnqueueRequest.ConversationID` is set. |

`lorn.spawn` accepts `conversation`. An empty value mints a new id for the child. Context false does not read or write history. Context true loads prior user, assistant, and tool messages for that key. The stored history stays complete. Compression changes only the list the model sees.

### Conversation records

When an invocation with context on finishes, its conversation gets a record: `id`, `title`, the organization, tenant and user it belongs to, `lastInvocationId`, `createdAt` and `updatedAt`. Context-off invocations do not make one.

```go
list, _ := rt.Conversations(ctx, scope)         // newest first
c, _ := rt.Conversation(ctx, scope, "trip")
_ = rt.RenameConversation(ctx, scope, "trip", "Trip plans")
_ = rt.DeleteConversation(ctx, scope, "trip")   // removes its history and summary
```

Every call is scoped like `Get`: a principal sees only its own conversations, and one outside the scope is `lorn: not found`. Delete removes the stored history and the summary. The invocations and their steps stay, so `Get` still returns them.

A new conversation is titled after its first exchange, before the run completes:

- `rt.Title`, when set, gets the first messages and returns the title.
- Otherwise `conversations.titleModel` asks that model for one.
- With neither, the title stays empty.

A title is trimmed to its first line and 80 characters. A failing title is logged. It never fails the run.

## Compression

Compression is off by default. It runs only when context is on, the driver is not `none`, and the prior message count is above `limit`. The stored history stays complete. The model sees the shorter list.

`window` keeps the last `limit` messages.

`summary` keeps the meaning instead. When the history passes `limit`, the model summarises everything except the most recent `limit / 2` messages. The summary goes to the model as one system message that starts `Summary of the earlier conversation:`, followed by those recent messages. The summary is saved with the conversation and reused on later calls. It is written again, starting from the old summary, only when the messages after it pass `limit` again. `compression.model` picks the model that writes it. Empty uses the run's model.

```yaml
compression:
  driver: summary
  limit: 20
  model: cheap-model
```

Register another strategy before the invocation:

```go
lorn.RegisterCompression("mine", func(limit int) lorn.Compactor { return mine{n: limit} })
```

The enqueue value wins, then the invocation `compression`, then config. An unknown name returns `lorn: unknown compression "..."`. `limit` `0` does not compress.

```yaml
invocations:
  agent:
    compression:
      driver: window
      limit: 8
```

## Usage

Usage is off by default. `none` stores no counts. The run still completes.

`provider` stores the counts the driver reported. `openai` and `grok` read `usage.prompt_tokens`, `usage.completion_tokens`, and `usage.total_tokens`. `claude` reads `usage.input_tokens` and `usage.output_tokens` and sets `total` to their sum. `estimate` counts about one token per four characters. `missing: estimate` fills that estimate only when the chosen counter returns all zeros.

`fields` chooses which of `input`, `output`, and `total` are kept. A custom counter uses `RegisterUsage`. An unknown name returns `lorn: unknown usage counter "..."`.

Counts are stored on the step, summed onto the invocation, and stored on the run. The trace shows the run total. A zero usage object is omitted from JSON.

## Owner

`tenantId`, `userId`, `entityId`, and `owner` are optional. Empty values are omitted. When you set them, the run, the invocation, and each step store them. `Find` returns the matching invocations.

```go
id, _ := rt.Enqueue(ctx, lorn.EnqueueRequest{
    Input: "hello", EntityID: "card-1", Owner: map[string]string{"agent": "a1"},
    Identity: lorn.Identity{TenantID: "t1", UserID: "u1"},
})
invocations, _ := rt.Find(ctx, lorn.Scope{}, lorn.OwnerQuery{EntityID: "card-1"})
```

## Modes

A mode is a named preset. It sets context, system text, allowed tools, tool policy, output shape, and the starting model. The same `Runtime` loop runs all of them. `--model` still wins for that invocation. The enqueue `toolPolicy` wins over the invocation, then the mode. An unknown tool policy returns `lorn: unknown tool policy "..."`. An unknown mode returns `lorn: unknown mode "..."`.

Built-ins:

| Name | Context | Output |
| --- | --- | --- |
| `chat` | true. Prior messages for this invocation name are loaded. | The model text. |
| `judge` | false | JSON verdict `pass`, `fail`, or `hold`, plus `reason`. Other text becomes `hold`. |
| `servitor` | false | Double gate. Input must be a Servitor `servitor.v1` payload. Output must be `tool_calls` or `rejected`. |
| `blind` | false | The model text. Current input only. |

No mode means context true and no system text. `context` omitted in JSON means true. `false` is shown. A later invocation with context true sees the user, assistant, and tool messages for the same conversation id and the same scope. The CLI uses the invocation name as that id when `--conversation` is omitted. Context false does not read or write that history.

Built-in modes do not enable children. A mode that should spawn sets `children` itself. See [Child invocations](#child-invocations).

The Servitor payload keeps its own field name `envelope`. That word is the external protocol, not Lorn's mode. A rejected payload stores `envelope is not servitor.v1`. Do not rename that string.

```sh
lorn invocation --mode chat --input "one"
lorn invocation --mode chat --input "two"
lorn invocation --mode blind --input "two"
lorn invocation --context false --input "solo"
lorn invocation --mode judge --input "ship it"
lorn invocation --mode servitor --input "hello"
lorn invocation --mode servitor --model echo-live --input '{"envelope":"servitor.v1","intent":"card.claim.v1","payload":{"id":"1"}}'
```

Echo repeats the input, so judge and servitor show the gate result:

```text
4e109d60-8040-4e8b-bdfe-f2681684e997 completed
1 echo {"verdict":"hold","reason":"model output is not a verdict"}
```

```text
1c827a93-d0ba-4a00-826f-7770864f84fe completed
1 echo {"rejected":true,"reason":"envelope is not servitor.v1"}
```

A model that returns `{"verdict":"pass","reason":"ok"}` is stored as that JSON. A model that returns `{"tool_calls":[{"name":"card.claim","arguments":{"id":"1"}}]}` is stored as that JSON. The servitor mode checks that shape. A tool name outside its `tools` list is rejected in the stored text. Servitor does not call a registered tool unless `toolPolicy` is not `none`.

## Tools

Tools are optional. `Open` registers one built-in tool, `lorn.spawn`. The loop hides it unless the parent mode sets `children.enabled`. `RegisterBasicTools` registers `EchoTool` only. Zero visible tools still completes the invocation. `toolPolicy` `none` does not send tools and does not execute tool calls.

```go
lorn.RegisterTool(lorn.EchoTool{}) // name echo_args; returns the arguments as JSON
lorn.RegisterBasicTools()          // registers EchoTool only
```

`RegisterTool` replaces the same name. `UnregisterTool` removes one. Call these before the invocation runs.

A tool may add `Parameters() map[string]any`. That value is the JSON Schema. A tool without it sends `{"type":"object","properties":{}}`. `EchoTool` sends `{"type":"object","additionalProperties":true}`.

The loop sends this shape on `Completion.Tools` when the policy is not `none` and at least one tool is visible:

```json
[{"name":"echo_args","description":"Returns the arguments as JSON.","parameters":{"type":"object","additionalProperties":true}}]
```

A driver returns tool calls as data on the completion. The loop does not read a `tool_calls` object out of assistant text. Echo ignores that text. A model sets `textProtocol: true` to opt into text tool calls. The runtime builds a random marker for that run and tells the model to emit calls only between `<<marker>>` and `<</marker>>`. Text outside the marker does not start a tool. The marker is stored on the run.

Live drivers also store this text form when the provider sent no separate text:

```json
{"tool_calls":[{"name":"echo_args","arguments":{"x":1}}]}
```

| Policy | Behavior |
| --- | --- |
| `none` | No tool definitions. No tool execution. One pass per named step. |
| `auto` | Send the visible tools. Run every returned call, in order. Call the model again with the results. |
| `required` | Same execution as `auto`. The first reply must contain a tool call. Otherwise the run fails with `lorn: tool policy required got no tool call`. No visible tool fails with `lorn: tool policy required needs a tool`. |
| `sequential` | Same as `auto`, but only the first tool call in a reply runs. The model can ask for the next call. |
| `parallel` | Same as `auto`, but the calls in one reply run together. Results stay in request order. |

The tool path runs on the last named step. It stops when the model returns no tool calls, or when model calls reach `maxLoops`. `maxLoops` `1` still sends the definitions. It does not run a follow-up call, so it does not execute tools.

`lorn invocation --tool-policy auto --input hello` with the echo model prints the input. Echo does not emit a tool call, so no tool runs:

```text
813dc6e1-1a1a-46d7-a1d7-33d65890d1e9 completed
1 echo hello
```

This library run registers `echo_args`. The model is a stub. The first reply is one tool call. The second reply is the final text. `toolPolicy` is `auto`. `maxLoops` is `4`. Context is false. The CLI prints `seq`, model, and content. It does not print the step name. The JSON step `name` is `echo_args` on the tool step.

```text
5aace2ab-fb33-4d0c-a84b-a424f2d2e6ec completed
1 echo {"tool_calls":[{"name":"echo_args","arguments":{"x":1}}]}
2 echo {"result":"{\"x\":1}"}
3 echo sum is 2
```

```json
{"invocation":{"id":"5aace2ab-fb33-4d0c-a84b-a424f2d2e6ec","name":"agent","status":"completed","input":"sum","context":false,"steps":[{"id":"97204cf3-35ba-4bf0-8894-c32491446d1d","seq":1,"name":"reply","role":"assistant","content":"{\"tool_calls\":[{\"name\":\"echo_args\",\"arguments\":{\"x\":1}}]}","model":"echo"},{"id":"f6b03a79-9cb5-416b-980d-01c37710663b","seq":2,"name":"echo_args","role":"tool","content":"{\"result\":\"{\\\"x\\\":1}\"}","model":"echo"},{"id":"fd2f3b39-4848-4069-be6e-b0da5eb873f7","seq":3,"name":"reply","role":"assistant","content":"sum is 2","model":"echo"}]}}
```

Each result is a step with role `tool`. The step name is the tool name. The content is JSON: `{"result":"..."}` or `{"error":"..."}`. A context-true invocation stores that message. The next model call in the same invocation sees it.

An empty mode `tools` list allows every registered tool. A non-empty list is the allow list. Only those names are sent to the model. A call outside the list, a missing tool, or a `Call` error is a tool step. The invocation still completes.

`Runtime.Loop` is `DefaultLoop` after `Open`. A nil loop uses `DefaultLoop`. Embed `DefaultLoop` to keep the default path, or replace `Loop` and call `Finish` when the run ends.

```go
type mine struct{ lorn.DefaultLoop }

func (m mine) Run(ctx context.Context, rt *lorn.Runtime, rec lorn.RunRecord) error {
    return m.DefaultLoop.Run(ctx, rt, rec)
}
```

```go
type stop struct{}

func (stop) Run(ctx context.Context, rt *lorn.Runtime, rec lorn.RunRecord) error {
    return rt.Finish(ctx, rec.ID, "completed", "")
}
```

```yaml
invocations:
  agent:
    mode: chat
    model: echo
    steps: [reply]
    toolPolicy: auto
    maxLoops: 4
modes:
  chat:
    toolPolicy: auto
    tools: [echo_args]
  judge:
    model: openai
    tools: []
```

## Child invocations

A child is an ordinary invocation with a parent. `parentId` empty means a root. `parentType` defaults to `invocation` when `parentId` is set. A child must set `mode`. It does not take the parent mode. The error is `lorn: child invocation needs a mode`.

Children start only when the model calls `lorn.spawn`. Assistant text that contains a `children` array starts nothing. `Open` registers the tool. The loop sends it only when the live parent mode has `children.enabled` true. `toolPolicy` `none` does not send it.

```yaml
maxChildDepth: 2
maxChildren: 4
modes:
  lead:
    context: false
    toolPolicy: auto
    tools: [lorn.spawn, echo_args]
    children:
      enabled: true
      modes: [blind, lead]
      models: [echo]
      inheritContext: true
      maxDepth: 2
      maxChildren: 4
```

Empty `modes` or `models` lists refuse every child. The resolved model must be in `models`. An empty model resolves to `echo`. A child mode outside the list returns `lorn: child mode "..." is not allowed`. A child model outside the list returns `lorn: child model "..." is not allowed`. A mode that does not enable children returns `lorn: mode cannot spawn`.

`lorn.spawn` arguments:

| Argument | Meaning |
| --- | --- |
| `input` | Child input. |
| `mode` | Required child mode. |
| `invocation` | Named invocation. Empty uses `agent`. |
| `model` | Child model. Empty resolves through the child spec, then the child mode, then `echo`. |
| `toolPolicy` | Child policy. Empty uses the child invocation, then the child mode. |
| `inheritContext` | `true` starts from a snapshot of the parent messages. |
| `wait` | `true` runs the child before the tool returns. |
| `maxLoops` | Model-call cap. `0` keeps the parent's remaining count. |
| `compression`, `compressionLimit`, `usage` | Same names as an enqueue call. |
| `conversation` | History key. Empty mints a new id. |

`wait` true returns the child's last assistant text. `wait` false returns the child id. The parent stores a tool step named `lorn.spawn`. The content is `{"result":"..."}` or `{"error":"..."}`. The child is a separate invocation. It carries `parentId` and `parentType`.

`inheritContext` true stores a snapshot of the parent messages. The child model sees that snapshot first. The snapshot is not the child's own history. The parent mode must set `children.inheritContext` true. Otherwise the error is `lorn: child cannot inherit context`. The child's own `context` flag still controls the child's history.

The child cannot exceed the parent:

| Check | Rule | Error |
| --- | --- | --- |
| Tool policy | Rank must be at or below the parent. `none` < `sequential` < `parallel` = `auto` < `required`. `parallel` and `auto` may replace each other. | `lorn: child tool policy "..." is above "..."` |
| Tools | The child mode tool list must be a subset of the parent mode list. An empty parent list means every tool. An empty child list is not a subset of a restricted parent. | `lorn: child tools are not a subset of the parent` |
| `maxLoops` | At most the calls the parent has left. | `lorn: child maxLoops N is above the remaining M` |
| Usage | A set child usage must match a parent usage that is not `none`. | `lorn: child usage "..." is above the parent` |
| Depth | `parent depth + 1` must be within `maxChildDepth`. | `lorn: child depth N is above the limit M` |
| Count | Children of this parent must stay within `maxChildren`. | `lorn: child count N is above the limit M` |
| Tree budget | A requested budget cannot exceed the parent budget when the parent budget is positive. | `lorn: limit N is above the ceiling M` |

A rejected child does not fail the parent. The parent gets the error tool step and can continue. Identity on the child is copied from the parent. The child cannot set its own organization, tenant, or user.

## Leases

Each run stores `lease` and `maxAttempts` at enqueue. The defaults are `30s` and `3`. An enqueue value may only lower them.

`Claim` sets status `running`, sets `lease_until`, records the worker id, and adds one attempt. While the run is active the worker renews the lease on a timer, about every one third of the lease, and again before each model call. A renewal that fails stops that worker. `Claim` also takes a `running` row whose lease has expired when `attempt` is still below `maxAttempts`. A row at the attempt cap with an expired lease is marked `failed` with `lorn: lease expired`.

Every step write and every finish checks the attempt and the worker id. When an attempt starts, the runtime also raises a fence in the memory store to that attempt number. The store refuses any step from an older attempt, even one whose model call was already in flight. A worker whose lease was taken gets `lorn: lease lost`. That worker does not save a step and does not finish the run. `ExecuteNext` and `Await` do not mark that run failed. The worker that holds the current attempt is the only one that can write.

A reclaimed run resumes after the last saved step. It does not repeat a saved model reply. It does not run a tool whose result is already saved. A tool may implement `RetrySafe() bool`. The default is not retry-safe. A non-retry-safe tool that was interrupted mid-call fails the run with `lorn: tool <name> is not retry-safe`. A retry-safe tool with no saved result may run again.

Kafka commits the offset after the run finishes. A redelivered completed, failed or cancelled record is skipped.

## Progress

Set `rt.Progress` to see a run as it happens. Lorn never sends events anywhere itself. Your hook decides whether to stream them to a browser, publish them to Kafka, or drop them.

```go
rt.Progress = func(ctx context.Context, ev lorn.Event) error {
	switch ev.Kind {
	case lorn.EventStatus: // ev.Status: queued, running, completed, failed or cancelled
	case lorn.EventStep:   // ev.Step: a saved model reply or tool result
	case lorn.EventUsage:  // ev.Usage: the token count for one model call
	}
	return nil
}
```

Every event has `Seq`, `InvocationID`, `ParentID`, `ConversationID`, the run's `Identity` and `At`. A child invocation reports its own events with `ParentID` set, so its `running` and `completed` events are "child started" and "child finished" for the parent.

The hook runs on one goroutine per runtime, in order, and never on the run's own goroutine:

- A slow hook delays later events, not the run. Up to 1024 events wait. After that, new events are dropped and logged.
- An error or a panic in the hook is logged, and the next event is still delivered.
- `rt.Close` gives the hook two seconds to catch up.

Each runtime reports what it does. With several processes, the one that enqueues reports `queued`, and the worker that runs it reports `running`, the steps and the finish.

## Cancel

```go
err := rt.Cancel(ctx, scope, id)
```

- **A queued invocation** becomes `cancelled` and is never claimed.
- **A running invocation** stops at its next step boundary, or when its in-flight model or tool call returns. It ends `cancelled`, and that call's result is not saved. A worker also checks for a cancel on its lease timer.
- **Children** that have not finished are cancelled too, all the way down.
- **Scope** works like `Get`: an invocation outside the caller's scope is `lorn: not found`.
- **A finished invocation** returns `lorn: invocation already finished`.

`Await` on a cancelled invocation returns `lorn: invocation cancelled`. A finish from a worker never overwrites `cancelled`.

## Queue processor

The processor keeps the queue moving. `Open` does not start it. The config default is `runtime.driver: none`.

| `runtime.driver` | What runs |
| --- | --- |
| `none` | Nothing. `Work` returns at once, and `lorn runtime` prints `runtime off`. |
| `poll` | The built-in poller. |
| a `RegisterProcessor` name | That processor. The built-in poller is not used. |

`poll` calls `ExecuteNext` in a loop until its context ends.

- Async driver `kafka`: `ExecuteNext` claims by consuming the topic, so the loop is the consumer. After an empty fetch it waits 20ms and claims again.
- Any other async driver, including SQLite: `ExecuteNext` claims one row. After an empty claim it sleeps for `runtime.interval` (default `250ms`).

```yaml
runtime:
  driver: poll
  interval: 250ms
```

In the `lorn` program:

```sh
go run ./cmd/lorn runtime --config lorn.yaml
```

With `driver: none` the command prints `runtime off` and exits 0. With `poll` it runs until Ctrl-C. A canceled run exits 0.

In your own program, run the processor on the runtime you already hold:

```go
cfg.Runtime.Driver = "poll"
rt, _ := lorn.Open(ctx, cfg, nil)
go func() { _ = rt.Work(ctx) }() // returns ctx.Err() when ctx ends
```

`lorn.StartWorker(ctx, cfg, llm)` opens its own runtime and returns the processor. That runtime closes when `Run` returns.

To replace the built-in, register a processor before you start it, and name it in config. `Run` is the whole interface.

```go
type mine struct{ exec lorn.Exec }

func (m mine) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := m.exec(ctx); err != nil && !errors.Is(err, lorn.ErrEmpty) {
			return err
		}
	}
	return ctx.Err()
}

lorn.RegisterProcessor("mine", func(cfg lorn.Config, exec lorn.Exec) (lorn.Processor, error) {
	return mine{exec: exec}, nil // exec is Runtime.ExecuteNext; call it or ignore it
})
cfg.Runtime.Driver = "mine"
```

`exec` claims and runs one invocation. A replacement can ignore it and use its own worker. An unknown processor name returns `lorn: unknown runtime "..."`. A processor with no exec returns `lorn: runtime has no exec`.

## CLI

From this repo. Errors print `error: ...` on stderr and the process exits non-zero.

```sh
go run ./cmd/lorn --version
go run ./cmd/lorn invocation --input "hello"
go run ./cmd/lorn invocation --config lorn.yaml --invocation agent --model echo-override --tool-policy auto --max-loops 4 --input "hello" --trace
go run ./cmd/lorn run --input "hello"
go run ./cmd/lorn enqueue --input "hello"
go run ./cmd/lorn serve --addr :8080 --config lorn.yaml
go run ./cmd/lorn mcp --config lorn.yaml
go run ./cmd/lorn runtime --config lorn.yaml
go run ./cmd/lorn cancel --id <invocation id>
go run ./cmd/lorn conversations
go run ./cmd/lorn conversations rename --id trip --title "Trip plans"
go run ./cmd/lorn conversations delete --id trip
```

`invocation`, `run`, and `enqueue` share the flags below. `enqueue` prints the id and returns. It does not wait. `invocation` and `run` wait for that id.

| Flag | Commands | Default | Meaning |
| --- | --- | --- | --- |
| `--config` | all, including `runtime` | none | YAML path. Empty uses defaults. |
| `--input` | `invocation`, `run`, `enqueue` | empty | User text. |
| `--invocation` | `invocation`, `run`, `enqueue` | `agent` | Invocation name in config. |
| `--conversation` | `invocation`, `run`, `enqueue` | invocation name | History key. HTTP and MCP mint a new id when this field is empty. |
| `--run` | `invocation`, `run`, `enqueue` | empty | Same as `--invocation`, used only when `--invocation` was not set. |
| `--model` | `invocation`, `run`, `enqueue` | empty | Model override for this invocation. |
| `--mode` | `invocation`, `run`, `enqueue` | empty | `chat`, `judge`, `servitor`, or `blind`. |
| `--context` | `invocation`, `run`, `enqueue` | empty | `true` or `false`. Empty keeps the mode default. |
| `--max-loops` | `invocation`, `run`, `enqueue` | `0` | Model-call cap when a tool policy is on. `0` keeps the config value. |
| `--tool-policy` | `invocation`, `run`, `enqueue` | empty | `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the invocation, then the mode. |
| `--compression` | `invocation`, `run`, `enqueue` | empty | `none`, `window`, or a registered name. Empty keeps the invocation, then config. |
| `--compression-limit` | `invocation`, `run`, `enqueue` | `0` | Message count that starts compression. `0` keeps the lower value. |
| `--usage` | `invocation`, `run`, `enqueue` | empty | `none`, `provider`, `estimate`, or a registered counter. |
| `--entity` | `invocation`, `run`, `enqueue` | empty | Optional owner entity id. |
| `--parent` | `invocation`, `run`, `enqueue` | empty | Parent invocation id. A child must also set `--mode`. |
| `--parent-type` | `invocation`, `run`, `enqueue` | empty | Defaults to `invocation` when `--parent` is set. |
| `--inherit-context` | `invocation`, `run`, `enqueue` | empty | `true` starts from a snapshot of the parent messages. |
| `--wait` | `invocation`, `run`, `enqueue` | empty | `true` runs this child before the caller continues. |
| `--trace` | `invocation`, `run`, `enqueue` | false | Also print the run id. `enqueue` returns before a trace exists. |
| `--addr` | `serve` | `:8080` | Listen address. |
| `--id` | `cancel`, `conversations rename`, `conversations delete` | none | The invocation or conversation id. |
| `--title` | `conversations rename` | empty | The new title. |

`lorn --version` prints:

```text
0.3.0
```

`lorn invocation --input "hello"` prints one status line, then one line per step (`seq`, model, content):

```text
ed5c03b8-7719-44d0-950c-c8373a24b222 completed
1 echo hello
```

`--trace` adds one line. The id matches the status line:

```text
15132647-0336-449c-8734-1a24232cf295 completed
1 echo hello
run 15132647-0336-449c-8734-1a24232cf295
```

`--model echo-override` changes the step model:

```text
218da699-a365-41bd-bec5-e84d537ee554 completed
1 echo-override hello
```

`lorn cancel` prints `<id> cancelled`. Cancelling it again fails with `error: lorn: invocation already finished`. `lorn conversations` prints one line per conversation, newest first: the id, the last update, and the title, separated by tabs:

```text
trip	2027-01-01T22:52:02Z	Trip plans
```

`lorn serve` logs `lorn listening on :8080` and serves HTTP and `POST /mcp` on the same port. It mounts `rt.MCPHandler()` at `/mcp` and `rt.HTTPHandler()` at `/`, the same handlers your program can mount. `lorn mcp` reads one JSON object at a time from stdin and writes one JSON object plus a newline to stdout. It sends no auth header.

## HTTP

These routes are what `rt.HTTPHandler()` serves. They are relative, so a host can mount them under a prefix with `http.StripPrefix`. `Content-Type` is `application/json`. Auth is off in the CLI, so no header is required. A library caller can set `Runtime.Auth`. Then every route except `/healthz` needs `Authorization`. `TokenAuth` requires `Bearer <token>` or returns `401` `{"error":"lorn: unauthenticated"}`. `ErrForbidden` from the host is `403` `{"error":"lorn: forbidden"}`.

`GET /healthz`

```json
{"status":"UP"}
```

`POST /v1/invocations` enqueues the invocation, waits for that id, and returns it. Set `"await": false` to return `202` and the id. The body does not run any other queued invocation. `Await` stops at the caller deadline, or at `runtime.await`. The default is `50s`. The error is `lorn: invocation did not finish`.

Body fields: `invocation` (default `agent`), `input`, `model`, `mode`, `context`, `maxLoops`, `toolPolicy`, `compression`, `compressionLimit`, `usage`, `entityId`, `owner`, `parentId`, `parentType`, `inheritContext`, `wait`, `conversationId`, `await`. `maxLoops` `0` or omitted keeps the config value. Empty `toolPolicy` keeps the invocation, then the mode. Empty `compression` and `usage` keep the invocation, then config. `owner` is a string map. Empty `conversationId` starts a new conversation. Empty owner fields are omitted from the invocation JSON. A non-zero usage object has `input`, `output`, and `total`. The body cannot set `principal`, `caller`, `roles`, `claims`, `userId`, `tenantId`, `organizationId`, or `operator`. HTTP takes those only from `Runtime.Auth`.

| Status | When |
| --- | --- |
| `200` | The invocation finished. The body is `{"invocation":...}`. |
| `202` | `"await": false`. The body is `{"id":"<invocation id>"}`. |
| `400` | Bad JSON, unknown invocation, or an enqueue error. |
| `401` | The host returned `ErrUnauthenticated`. The body is `{"error":"lorn: unauthenticated"}`. |
| `403` | The host returned `ErrForbidden`. The body is `{"error":"lorn: forbidden"}`. |
| `404` | Unknown id, or an id outside the caller scope. The body is `{"error":"lorn: not found"}`. |
| `413` | The body is larger than `http.maxBytes` (default 1 MiB). |
| `502` | `Await` failed. The body is `{"error":"..."}`. |

The server sets header, read, write, and idle timeouts. The defaults are `5s`, `15s`, `60s`, and `60s`. A slow header hits the header timeout. The body cap is the request body. It is not the model output.

Request:

```json
{"invocation":"agent","input":"hello","model":""}
```

`200`

```json
{"invocation":{"id":"919656a8-36d2-46ec-a164-05467acae08c","name":"agent","status":"completed","input":"hello","steps":[{"id":"d3ff73e4-c875-4009-8fcd-50b30a65a5cd","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
```

Empty identity fields are omitted. A non-empty model adds `"model"` on the invocation object after `"input"`. When the host set them, the invocation object also has `principal`, `caller`, `roles`, and `claims`. `steps` is always present. Each step has `id`, `seq` (1-based), `name`, `role` (`assistant` or `tool`), `content`, and `model`. A tool step uses the tool name as `name`. `lorn.spawn` is a tool step on the parent. The child invocation is a separate object with `parentId` and `parentType` when those are set. A step may also include `toolCalls`, `callId`, `usage`, `userId`, `entityId`, `owner`, `callerClient`, and `callerKind` when those values are set.

`GET /v1/invocations/{id}` returns the same `{"invocation":...}` object. An unknown id, or an id outside the caller scope, is `404` `{"error":"lorn: not found"}`.

`GET /v1/invocations/{id}/trace`

```json
{"trace":{"runId":"919656a8-36d2-46ec-a164-05467acae08c","invocationId":"919656a8-36d2-46ec-a164-05467acae08c","status":"completed"}}
```

`error` is present on the trace only when non-empty.

`POST /v1/invocations/{id}/cancel` cancels the invocation and its children. See [Cancel](#cancel).

| Status | When |
| --- | --- |
| `200` | `{"id":"<id>","status":"cancelled"}` |
| `404` | Unknown id, or outside the caller scope. |
| `409` | It already finished: `{"error":"lorn: invocation already finished"}`. |

A `POST /v1/invocations` whose invocation is cancelled while the request waits returns `409` `{"error":"lorn: invocation cancelled"}`.

Conversations, scoped like every other read. See [Conversation records](#conversation-records).

| Route | Returns |
| --- | --- |
| `GET /v1/conversations` | `200` `{"conversations":[...]}`, newest first. An empty list is `[]`. |
| `GET /v1/conversations/{id}` | `200` `{"conversation":{...}}`, or `404`. |
| `PATCH /v1/conversations/{id}` with `{"title":"..."}` | `200` and the renamed conversation, or `404`. |
| `DELETE /v1/conversations/{id}` | `204`, or `404`. |

```json
{"conversations":[{"id":"trip","title":"Trip plans","lastInvocationId":"19e69736-60d2-4ad5-ae0a-468827fe3144","createdAt":"2027-01-01T22:53:12.097Z","updatedAt":"2027-01-01T22:53:12.097Z"}]}
```

Unknown invocation name is `400`:

```json
{"error":"lorn: unknown invocation \"missing\""}
```

A model error during `Await` is `502` `{"error":"..."}`.

## MCP

Five tools: `lorn_invocation`, `lorn_cancel`, `lorn_conversations`, `lorn_conversation_rename` and `lorn_conversation_delete`. Protocol `2024-11-05`. Methods: `initialize`, `tools/list`, `tools/call`. Any other method, including `notifications/initialized`, returns JSON-RPC `-32601`. No resources, prompts, or sampling. `capabilities.tools` is `{}`.

Stdio (`lorn mcp`) and `POST /mcp` use the same bodies. HTTP status is `200` for JSON-RPC results and for `-32601`. A bad tool payload is HTTP `400` `{"error":"..."}` with no `jsonrpc` wrapper. An enqueue failure is HTTP `400`. An `Await` failure is HTTP `502`. Auth failure on HTTP MCP is HTTP `401` `{"error":"lorn: unauthenticated"}` or HTTP `403` `{"error":"lorn: forbidden"}` when the host returns `ErrForbidden`. `initialize`, `tools/list`, and `tools/call` all use that check when `Auth` is set. Stdio MCP does not send `Authorization`. The body limit and the server timeouts are the same as the HTTP API.

Request `initialize`:

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
```

Response:

```json
{"id":1,"jsonrpc":"2.0","result":{"capabilities":{"tools":{}},"protocolVersion":"2024-11-05","serverInfo":{"name":"lorn","version":"0.3.0"}}}
```

Request `tools/list`:

```json
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
```

Response:

```json
{"id":2,"jsonrpc":"2.0","result":{"tools":[{"description":"Enqueue one Lorn invocation.","inputSchema":{"properties":{"await":{"type":"boolean"},"compression":{"type":"string"},"compressionLimit":{"type":"number"},"context":{"type":"boolean"},"conversationId":{"type":"string"},"entityId":{"type":"string"},"inheritContext":{"type":"boolean"},"input":{"type":"string"},"invocation":{"type":"string"},"maxLoops":{"type":"number"},"mode":{"type":"string"},"model":{"type":"string"},"owner":{"type":"object"},"parentId":{"type":"string"},"parentType":{"type":"string"},"toolPolicy":{"type":"string"},"usage":{"type":"string"},"wait":{"type":"boolean"}},"required":["input"],"type":"object"},"name":"lorn_invocation"},{"description":"Cancel a queued or running invocation and its children.","inputSchema":{"properties":{"id":{"type":"string"}},"required":["id"],"type":"object"},"name":"lorn_cancel"},{"description":"List your conversations, newest first.","inputSchema":{"properties":{},"type":"object"},"name":"lorn_conversations"},{"description":"Set a conversation's title.","inputSchema":{"properties":{"id":{"type":"string"},"title":{"type":"string"}},"required":["id","title"],"type":"object"},"name":"lorn_conversation_rename"},{"description":"Delete a conversation and its stored history.","inputSchema":{"properties":{"id":{"type":"string"}},"required":["id"],"type":"object"},"name":"lorn_conversation_delete"}]}}
```

`input` is required. `invocation` defaults to `agent`. `model` overrides the invocation for this call. `maxLoops` `0` or omitted keeps the config value. `toolPolicy` is `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the invocation, then the mode. `mode` is `chat`, `judge`, `servitor`, or `blind`. `compression` is `none`, `window`, or a registered name. `usage` is `none`, `provider`, `estimate`, or a registered counter. `owner` is a string map. `parentId`, `parentType`, `inheritContext`, and `wait` are the child fields.

Empty `conversationId` starts a new conversation. `"await": false` returns the text `{"id":"<invocation id>"}` and does not wait. Omitted `await` waits for that id only.

`lorn_cancel` takes `{"id"}` and returns the text `{"id":"<id>","status":"cancelled"}`. `lorn_conversations` takes no arguments and returns `{"conversations":[...]}`. `lorn_conversation_rename` takes `{"id","title"}` and returns the conversation. `lorn_conversation_delete` takes `{"id"}`. All four are scoped like the HTTP routes. A missing id is HTTP `404` on HTTP MCP, and a finished invocation is `409`. An unknown tool name returns JSON-RPC `-32602`.

Request `tools/call`:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_invocation","arguments":{"invocation":"agent","input":"hello","model":""}}}
```

Response. `result.content[0].text` is a JSON **string**. Parse it. It is not an object.

```json
{"id":3,"jsonrpc":"2.0","result":{"content":[{"text":"{\"invocation\":{\"id\":\"6351415e-555f-46bf-a036-d757fc98533b\",\"name\":\"agent\",\"status\":\"completed\",\"input\":\"hello\",\"steps\":[{\"id\":\"918b0fbb-ad24-4635-bad7-75a3582b6744\",\"seq\":1,\"name\":\"reply\",\"role\":\"assistant\",\"content\":\"hello\",\"model\":\"echo\"}]}}","type":"text"}]}}
```

`mode` and `context` are optional. Judge call:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_invocation","arguments":{"mode":"judge","input":"ship it"}}}
```

```json
{"id":3,"jsonrpc":"2.0","result":{"content":[{"text":"{\"invocation\":{\"id\":\"3748b576-bdf2-472f-b5de-a1ee912197ee\",\"name\":\"agent\",\"status\":\"completed\",\"input\":\"ship it\",\"mode\":\"judge\",\"context\":false,\"steps\":[{\"id\":\"ab3db1e9-83ab-4715-ab76-37add730ab57\",\"seq\":1,\"name\":\"reply\",\"role\":\"assistant\",\"content\":\"{\\\"verdict\\\":\\\"hold\\\",\\\"reason\\\":\\\"model output is not a verdict\\\"}\",\"model\":\"echo\"}]}}","type":"text"}]}}
```

Parsed judge `text`:

```json
{"invocation":{"id":"3748b576-bdf2-472f-b5de-a1ee912197ee","name":"agent","status":"completed","input":"ship it","mode":"judge","context":false,"steps":[{"id":"ab3db1e9-83ab-4715-ab76-37add730ab57","seq":1,"name":"reply","role":"assistant","content":"{\"verdict\":\"hold\",\"reason\":\"model output is not a verdict\"}","model":"echo"}]}}
```

Parsed `text` for the default echo invocation:

```json
{"invocation":{"id":"6351415e-555f-46bf-a036-d757fc98533b","name":"agent","status":"completed","input":"hello","steps":[{"id":"918b0fbb-ad24-4635-bad7-75a3582b6744","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
```

Unknown method:

```json
{"jsonrpc":"2.0","id":4,"method":"nope"}
```

```json
{"error":{"code":-32601,"message":"method not found"},"id":4,"jsonrpc":"2.0"}
```

A notification with no `id` still gets a response. `id` is `null`:

```json
{"error":{"code":-32601,"message":"method not found"},"id":null,"jsonrpc":"2.0"}
```

Ids in examples are real outputs. Each call mints new UUIDs.

## Library reference

```go
cfg, _ := lorn.LoadConfig("lorn.yaml") // "" uses defaults
rt, _ := lorn.Open(ctx, cfg, nil)       // nil LLM uses the config router
defer rt.Close()
id, _ := rt.Enqueue(ctx, lorn.EnqueueRequest{Invocation: "agent", Input: "hello", ToolPolicy: "auto", MaxLoops: 4})
_ = rt.Await(ctx, lorn.Scope{}, id)
invocation, _ := rt.Get(ctx, lorn.Scope{}, id) // public invocation and steps
tr, _ := rt.Trace(ctx, lorn.Scope{}, id)       // internal run; tr.Usage is the token roll-up when usage is on
```

| Call | What it does |
| --- | --- |
| `Open(ctx, cfg, llm)` | Opens the drivers config names. A nil LLM uses the config router. |
| `Close()` | Stops progress delivery, then closes the queue and the store. `defer rt.Close()` releases the SQLite files. |
| `Enqueue(ctx, req)` | Queues one invocation and returns its id. It does not run the work. |
| `Await(ctx, scope, id)` | Runs that id, or waits while another worker runs it. It never claims a different invocation. A request path uses it. |
| `ExecuteNext(ctx)` | Claims and runs one queued invocation. Returns `ErrEmpty` when there is none. A worker uses it. |
| `ExecuteUntilEmpty(ctx)` | Repeats `ExecuteNext` until the queue is empty. |
| `Work(ctx)` | Runs the configured processor until ctx ends. See [Queue processor](#queue-processor). |
| `Get(ctx, scope, id)` | The public invocation and its steps. |
| `Trace(ctx, scope, id)` | The internal run. `Trace.Usage` is the token roll-up when usage is on. |
| `Find(ctx, scope, query)` | Invocations that match an owner query. An async driver with no `Find` returns `lorn: async driver cannot list runs`. |
| `Cancel(ctx, scope, id)` | Cancels a queued or running invocation and its children. See [Cancel](#cancel). |
| `Conversations(ctx, scope)`, `Conversation(ctx, scope, id)` | Conversation records in scope, newest first. |
| `RenameConversation(ctx, scope, id, title)`, `DeleteConversation(ctx, scope, id)` | Change or remove one. Delete removes its history and summary. |
| `Progress`, `Title` | Fields you set: the progress hook and the title hook. See [Progress](#progress). |
| `HTTPHandler()`, `MCPHandler()` | Handlers to mount on your server. See [HTTP](#http) and [MCP](#mcp). |
| `ServeMCP(ctx, in, out)` | MCP over stdio. |
| `HTTPServer(addr, handler)` | An `http.Server` with the timeouts from config. A nil handler serves `HTTPHandler()`. |
| `Config()` | The live config. Change a model on it and the next invocation uses the change. |
| `Async()`, `Memory()` | The queue and memory drivers the runtime opened. Type-assert them to reach a driver's own methods. |
| `Finish(ctx, id, status, errText)` | Ends a run. A replacement `Loop` calls it. |

Pass `lorn.Scope{}` when `Auth` is nil. Pass the caller's scope when `Auth` is set.

`rt.Auth = lorn.TokenAuth{Token: "secret", Identity: lorn.Identity{UserID: "u1"}}` turns auth on for HTTP and HTTP MCP. See [Scope](#scope). Empty identity fields are omitted from JSON.

Register tools, drivers, compression strategies, usage counters and hooks before the invocation runs. A tool's `Parameters` supplies its JSON Schema. `RetrySafe() bool` lets a resumed run call it again. The default is not retry-safe. See [Leases](#leases).

## Roadmap

- Integration toolset with [byzantineapp.com](https://byzantineapp.com) system
- Integration with [temporal.io](https://temporal.io) natively
- Fully functional as stand alone local command line agent
- Fully functional as hosted agent — completed
- Fully functional as MCP accessed agent — in progress
