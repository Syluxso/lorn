<p align="center">
  <img src="logo.svg" alt="Lorn" width="200">
</p>

<p align="center">
  <a href="https://lornio.org">lornio.org</a>
</p>

# Lorn

Lorn is a headless async Go agent runtime. Module `github.com/Syluxso/lorn`. Version `0.2.0`. One loop serves the library, the CLI, HTTP, and MCP. The licence is Apache-2.0. Copyright 2027 Nyberg Technology.

```sh
go run ./cmd/lorn invocation --input "hello"
```

That command enqueues one invocation and waits. Echo repeats the input. No API key is required. The process prints the id, `completed`, and one step.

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

Model for a step, first non-empty wins: enqueue `--model` / JSON `model`, then the step `model`, then the invocation `model`, then the mode `model`, then `echo`.

An unknown model name uses echo. The step still records the name you sent. A driver name that is not registered returns `lorn: unknown model driver "..."`.

`echo` repeats the last user message. It ignores tool definitions. Tool calls are data on the completion. The loop does not read a `tool_calls` object out of assistant text. A model sets `textProtocol: true` to opt into text tool calls. That path is off by default. The marker is random for each run. `openai` and `grok` POST `{baseUrl}/chat/completions` with `Authorization: Bearer` from `apiKeyEnv`. `grok` default base is `https://api.x.ai/v1`. `claude` POSTs `{baseUrl}/v1/messages` with header `x-api-key` and `anthropic-version: 2023-06-01`. Default base is `https://api.anthropic.com`. System messages are sent as the Claude `system` field. `max_tokens` is `1024`. When the completion has tools, `openai` and `grok` send a `tools` array of `{type:function, function:{name, description, parameters}}`. `claude` sends `{name, description, input_schema}`. A provider `tool_calls` or `tool_use` reply is stored as structured tool calls. The text form stays `{"tool_calls":[{"name":"...","arguments":{}}]}` when the provider sent no separate text.

HTTP models time out. Empty `timeout` means `60s`. `echo` ignores `timeout`.

The CLI loads config once per process. `lorn serve` keeps that config in memory. There is no reload endpoint. Code that holds `*Runtime` can change `Runtime.Config()` and the next invocation uses it.

Call `RegisterAsync`, `RegisterMemory`, and `RegisterLLM` before `Open`. The name in config selects the driver.

## Config

Zero flags uses the defaults: SQLite, invocation `agent`, step `reply`, model `echo`. Copy `lorn.example.yaml` to override.

```yaml
async:
  driver: sqlite          # sqlite | kafka | a RegisterAsync name
  dsn: lorn-async.db
  brokers: host:9092      # kafka only
  topic: lorn.runs        # kafka default
  group: lorn             # kafka default
memory:
  driver: sqlite          # sqlite | postgres | a RegisterMemory name
  dsn: lorn.db            # postgres: postgres://user:pass@host/db?sslmode=disable
runtime:
  driver: none            # none | poll | a runtime.Register name
  interval: 250ms         # sleep after an empty database claim
maxLoops: 8               # cap when a tool policy is on; toolPolicy none ignores this
compression:
  driver: none            # none | window | a RegisterCompression name
  limit: 0                # compress when context has more messages than this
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

`driver: kafka` with empty `brokers` fails at open. Kafka `Get` returns runs this process enqueued. The topic is the queue.

An empty tenant id is one local scope. A set tenant id keeps context history inside that tenant. `Get` by id is not filtered. The queue worker claims every tenant. `Find` filters by tenant, user, entity, and owner keys.

## Compression

Compression is off by default. It runs only when context is on, the driver is not `none`, and the prior message count is above `limit`. The stored history stays complete. The model sees the shorter list.

`window` keeps the last `limit` messages. Register another strategy before the invocation:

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
invocations, _ := rt.Find(ctx, lorn.OwnerQuery{EntityID: "card-1"})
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

No mode means context true and no system text. `context` omitted in JSON means true. `false` is shown. A later invocation with context true sees the user, assistant, and tool messages from earlier context-true invocations of the same name. Context false does not read or write that history.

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

Tools are optional. Nothing is registered at `Open`. Zero tools still completes the invocation. `toolPolicy` `none` does not send tools and does not execute tool calls.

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

The model asks for a tool with this text. Live drivers also accept native tool-call replies and convert them to this text:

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

A child is an ordinary invocation with an optional parent. `parentId` empty means a root. `parentType` defaults to `invocation` when `parentId` is set. A child must set `mode`. It does not take the parent mode or the mode on the named invocation. The error is `lorn: child invocation needs a mode`.

`inheritContext` true stores a snapshot of the parent messages. The child model sees that snapshot first. The snapshot is not stored as the child's own history. `false` or omitted starts clean. The parent's mode must allow inherit. The child's own `context` flag still controls the child's history.

Children start only when the model calls the built-in tool `lorn.spawn`. Assistant text that contains a `children` array starts nothing. The parent mode sets `children.enabled`. Empty mode or model lists refuse every child. Config `maxChildDepth` and `maxChildren` are the ceiling. `0` means no children. `treeBudget` `0` means no token cap. A lower level can only lower a ceiling. A rejected child is a tool step whose content is `{"error":"..."}`. Identity on the child is the parent identity. `wait` true runs that child before the tool returns. The tool result is the child's last assistant text, or the child id when `wait` is false.

History is one conversation id plus organization, tenant, and user. The CLI flag `--conversation` defaults to the invocation name, so local chat still shares history. HTTP and MCP with no conversation id start a new conversation.

## Optional runtime

The runtime keeps the queue moving. It ships in `github.com/Syluxso/lorn/runtime`. Package `lorn` does not import it. `Open` does not start it. Config default is `runtime.driver: none`.

| `runtime.driver` | What runs |
| --- | --- |
| `none` | Nothing. `runtime.Start` returns a runtime whose `Run` returns immediately. |
| `poll` | Built-in `Poller`. |
| any `runtime.Register` name | That implementation. The built-in poller is not used. |

`poll` calls `ExecuteNext` in a loop until the process is interrupted.

- Async driver `kafka`: `ExecuteNext` claims by consuming the topic. The loop is the consumer. After an empty fetch it waits 20ms and claims again.
- Any other async driver, including SQLite: `ExecuteNext` claims one row. After an empty claim it sleeps for `runtime.interval` (default `250ms`).

```yaml
runtime:
  driver: poll
  interval: 250ms
```

```sh
go run ./cmd/lorn runtime --config lorn.yaml
```

With `driver: none` the command prints `runtime off` and exits 0. With `poll` it runs until Ctrl-C. A canceled run exits 0.

Library:

```go
import "github.com/Syluxso/lorn/runtime"

cfg.Runtime.Driver = "poll"
proc, err := runtime.Start(ctx, cfg, nil) // nil LLM uses the config router
err = proc.Run(ctx)                        // blocks; returns ctx.Err() on cancel
```

Replace the built-in. Register before `Start`. Config then names it. `Run` is the whole interface.

```go
type mine struct{}

func (mine) Run(ctx context.Context) error { return nil }

runtime.Register("mine", func(cfg lorn.Config, exec runtime.Exec) (runtime.Runtime, error) {
    return mine{}, nil // exec is lorn.Runtime.ExecuteNext; call it or ignore it
})
cfg.Runtime.Driver = "mine"
```

`exec` claims one run. A replacement can ignore it and use its own worker. An unknown runtime name returns `lorn: unknown runtime "..."`. A runtime with no exec returns `lorn: runtime has no exec`.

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
```

| Flag | Commands | Default | Meaning |
| --- | --- | --- | --- |
| `--config` | all, including `runtime` | none | YAML path. Empty uses defaults. |
| `--input` | `invocation`, `run`, `enqueue` | empty | User text. |
| `--invocation` | `invocation`, `run`, `enqueue` | `agent` | Invocation name in config. |
| `--conversation` | `invocation`, `run`, `enqueue` | invocation name | History key. HTTP and MCP mint a new id when this is empty. |
| `--run` | `invocation`, `run` | empty | Same as `--invocation`, used only when `--invocation` was not set. |
| `--model` | `invocation`, `run` | empty | Model override for this invocation. |
| `--mode` | `invocation`, `run` | empty | `chat`, `judge`, `servitor`, or `blind`. |
| `--context` | `invocation`, `run` | empty | `true` or `false`. Empty keeps the mode default. |
| `--max-loops` | `invocation`, `run` | `0` | Model-call cap when a tool policy is on. `0` keeps the config value. |
| `--tool-policy` | `invocation`, `run` | empty | `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the invocation, then the mode. |
| `--compression` | `invocation`, `run` | empty | `none`, `window`, or a registered name. Empty keeps the invocation, then config. |
| `--compression-limit` | `invocation`, `run` | `0` | Message count that starts compression. `0` keeps the lower value. |
| `--usage` | `invocation`, `run` | empty | `none`, `provider`, `estimate`, or a registered counter. |
| `--entity` | `invocation`, `run` | empty | Optional owner entity id. |
| `--parent` | `invocation`, `run` | empty | Parent invocation id. A child must also set `--mode`. |
| `--parent-type` | `invocation`, `run` | empty | Defaults to `invocation` when `--parent` is set. |
| `--inherit-context` | `invocation`, `run` | empty | `true` starts from a snapshot of the parent messages. |
| `--wait` | `invocation`, `run`, `enqueue` | empty | `true` runs this child before the caller continues. |
| `--trace` | `invocation`, `run` | false | Also print the run id. |
| `--addr` | `serve` | `:8080` | Listen address. |

`lorn --version` prints:

```text
0.2.0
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

`lorn serve` logs `lorn listening on :8080` and serves HTTP and `POST /mcp` on the same port. `lorn mcp` reads one JSON object at a time from stdin and writes one JSON object plus a newline to stdout. It sends no auth header.

## HTTP

`Content-Type` is `application/json`. Auth is off in the CLI, so no header is required. A library caller can set `Runtime.Auth`. Then every route except `/healthz` needs `Authorization`. `TokenAuth` requires `Bearer <token>` or returns `401` `{"error":"lorn: unauthorized"}`.

`GET /healthz`

```json
{"status":"UP"}
```

`POST /v1/invocations` enqueues the invocation, waits for that id, and returns it. Body fields: `invocation` (default `agent`), `input`, `model`, `mode`, `context`, `maxLoops`, `toolPolicy`, `compression`, `compressionLimit`, `usage`, `entityId`, `owner`, `parentId`, `parentType`, `inheritContext`, `wait`. `maxLoops` `0` or omitted keeps the config value. Empty `toolPolicy` keeps the invocation, then the mode. Empty `compression` and `usage` keep the invocation, then config. `owner` is a string map. Empty owner fields are omitted from the invocation JSON. A non-zero usage object has `input`, `output`, and `total`.

Request:

```json
{"invocation":"agent","input":"hello","model":""}
```

`200`

```json
{"invocation":{"id":"919656a8-36d2-46ec-a164-05467acae08c","name":"agent","status":"completed","input":"hello","steps":[{"id":"d3ff73e4-c875-4009-8fcd-50b30a65a5cd","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
```

Empty identity fields are omitted. A non-empty model adds `"model"` on the invocation object after `"input"`. `steps` is always present. Each step has `id`, `seq` (1-based), `name`, `role` (`assistant`, `tool`, or `invocation`), `content`, `model`. A tool step uses the tool name as `name`. A child step uses role `invocation`. `parentId` and `parentType` appear only when set.

`GET /v1/invocations/{id}` returns the same `{"invocation":...}` object. An unknown id, or an id outside the caller scope, is `404` `{"error":"lorn: not found"}`.

`GET /v1/invocations/{id}/trace`

```json
{"trace":{"runId":"919656a8-36d2-46ec-a164-05467acae08c","invocationId":"919656a8-36d2-46ec-a164-05467acae08c","status":"completed"}}
```

`error` is present on the trace only when non-empty.

Unknown invocation name is `400`:

```json
{"error":"lorn: unknown invocation \"missing\""}
```

A model error during `Await` is `502` `{"error":"..."}`.

## MCP

One tool: `lorn_invocation`. Protocol `2024-11-05`. Methods: `initialize`, `tools/list`, `tools/call`. Any other method, including `notifications/initialized`, returns JSON-RPC `-32601`. No resources, prompts, or sampling. `capabilities.tools` is `{}`.

Stdio (`lorn mcp`) and `POST /mcp` use the same bodies. HTTP status is `200` for JSON-RPC results and for `-32601`. A bad tool payload is HTTP `400` `{"error":"..."}` with no `jsonrpc` wrapper. An enqueue failure is HTTP `400`. An `Await` failure is HTTP `502`. Auth failure on HTTP MCP is HTTP `401` `{"error":"lorn: unauthorized"}`. Stdio MCP does not send `Authorization`. `POST /v1/invocations` with `"await": false` returns `202` and the id. The body limit defaults to 1 MiB. A larger body is HTTP `413`. The server sets header, read, write, and idle timeouts.

Request `initialize`:

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
```

Response:

```json
{"id":1,"jsonrpc":"2.0","result":{"capabilities":{"tools":{}},"protocolVersion":"2024-11-05","serverInfo":{"name":"lorn","version":"0.2.0"}}}
```

Request `tools/list`:

```json
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
```

Response:

```json
{"id":2,"jsonrpc":"2.0","result":{"tools":[{"description":"Enqueue one Lorn invocation.","inputSchema":{"properties":{"compression":{"type":"string"},"compressionLimit":{"type":"number"},"context":{"type":"boolean"},"entityId":{"type":"string"},"inheritContext":{"type":"boolean"},"input":{"type":"string"},"invocation":{"type":"string"},"maxLoops":{"type":"number"},"mode":{"type":"string"},"model":{"type":"string"},"owner":{"type":"object"},"parentId":{"type":"string"},"parentType":{"type":"string"},"toolPolicy":{"type":"string"},"usage":{"type":"string"},"wait":{"type":"boolean"}},"required":["input"],"type":"object"},"name":"lorn_invocation"}]}}
```

`input` is required. `invocation` defaults to `agent`. `model` overrides the invocation for this call. `maxLoops` `0` or omitted keeps the config value. `toolPolicy` is `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the invocation, then the mode. `mode` is `chat`, `judge`, `servitor`, or `blind`. `compression` is `none`, `window`, or a registered name. `usage` is `none`, `provider`, `estimate`, or a registered counter. `owner` is a string map. `parentId`, `parentType`, `inheritContext`, and `wait` are the child fields.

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

## Library

```go
cfg, _ := lorn.LoadConfig("lorn.yaml") // "" uses defaults
rt, _ := lorn.Open(ctx, cfg, nil)       // nil LLM uses the config router
id, _ := rt.Enqueue(ctx, lorn.EnqueueRequest{Invocation: "agent", Input: "hello", Model: "", ToolPolicy: "auto", MaxLoops: 4})
_ = rt.Await(ctx, lorn.Scope{}, id)
invocation, _ := rt.Get(ctx, lorn.Scope{}, id) // public invocation and steps
tr, _ := rt.Trace(ctx, lorn.Scope{}, id)       // internal run; tr.Usage is the token roll-up when usage is on
defer rt.Close()
```

`lorn.RegisterCompression` and `lorn.RegisterUsage` add strategies. Call them before the invocation runs. Config `compression.driver` and `usage.driver` select the names. `none` is the default for both.

`rt.Auth = lorn.TokenAuth{Token: "secret", Identity: lorn.Identity{UserID: "u1"}}` turns auth on for HTTP and HTTP MCP. `TokenAuth` is for development. It compares every token with `subtle.ConstantTimeCompare`. `Tokens` maps more tokens to identities. Leave `Auth` nil to skip it. With auth on, a caller outside the row's organization, tenant, and user gets `lorn: not found`. HTTP maps that to `404`. `Identity.Operator` reads every row. Empty identity is stored as null and omitted from JSON.

A run stores a lease and `maxAttempts`. The default lease is `30s`. The default attempt cap is `3`. A dead worker's expired lease can be claimed again. Saved tool results are not run twice. A tool implements `RetrySafe() bool` to allow a repeat. The default is not retry-safe. A run past `maxAttempts` ends `failed` with `lorn: lease expired`.


## Roadmap

- Integration toolset with [byzantineapp.com](https://byzantineapp.com) system
- Integration with [temporal.io](https://temporal.io) natively
- Fully functional as stand alone local command line agent
- Fully functional as hosted agent — completed
- Fully functional as MCP accessed agent — in progress
