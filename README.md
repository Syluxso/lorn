# Lorn

Headless async Go agent runtime. Module `github.com/Syluxso/lorn`. Version `1.0.0`. No harness. No chat app. One loop behind the library, the CLI, HTTP, and MCP.

A **turn** is what you submit. A **step** is one model call in that turn. A **run** is the internal queue record. The run id equals the turn id. You see the run only on a trace.

## Loop

1. Config names the turn, its model, and its step names in order.
2. `Submit` only enqueues a run. SQLite is the default queue (`lorn-async.db`). Enqueue does not start work.
3. `ExecuteOne` claims and executes one run when the caller asks. `Drain` repeats that until the queue is empty, then returns. Neither starts a background process.
4. Memory stores each step. SQLite is the default (`lorn.db`).
5. The run status becomes `completed` or `failed`.

`toolMode` chooses the tool path. `none` is the default. That path is one model pass for each named step. `auto`, `required`, `sequential`, and `parallel` pass tool definitions on the last step and execute tool calls. `maxLoops` caps those model calls. The default is `8`. A per-turn value wins. `0` keeps the config value. `toolMode` `none` ignores `maxLoops`.

`lorn turn`, `lorn serve`, and `lorn mcp` call `Drain` after submit because that command asked for the result. The long-running processor is not part of those commands.

Model for a step, first non-empty wins: submit `--model` / JSON `model`, then the step `model`, then the turn `model`, then the envelope `model`, then `echo`.

An unknown model name uses echo. The step still records the name you sent. A driver name that is not registered returns `lorn: unknown model driver "..."`.

`echo` repeats the last user message. It ignores tool definitions. `openai` and `grok` POST `{baseUrl}/chat/completions` with `Authorization: Bearer` from `apiKeyEnv`. `grok` default base is `https://api.x.ai/v1`. `claude` POSTs `{baseUrl}/v1/messages` with header `x-api-key` and `anthropic-version: 2023-06-01`. Default base is `https://api.anthropic.com`. System messages are sent as the Claude `system` field. `max_tokens` is `1024`. When the completion has tools, `openai` and `grok` send a `tools` array of `{type:function, function:{name, description, parameters}}`. `claude` sends `{name, description, input_schema}`. A provider `tool_calls` or `tool_use` reply becomes `{"tool_calls":[{"name":"...","arguments":{}}]}` before the loop reads it.

HTTP models time out. Empty `timeout` means `60s`. `echo` ignores `timeout`.

The CLI loads config once per process. `lorn serve` keeps that config in memory. There is no reload endpoint. Code that holds `*Runtime` can change `Runtime.Config()` and the next turn uses it.

Call `RegisterAsync`, `RegisterMemory`, and `RegisterLLM` before `Open`. The name in config selects the driver.

## Config

Zero flags uses the defaults: SQLite, turn `agent`, step `reply`, model `echo`. Copy `lorn.example.yaml` to override.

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
processor:
  driver: none            # none | poll | a runtime.Register name
  interval: 250ms         # sleep after an empty database claim
maxLoops: 8               # cap for tool modes; mode none ignores this
compaction:
  driver: none            # none | window | a RegisterCompactor name
  limit: 0                # compact when context has more messages than this
usage:
  driver: none            # none | provider | estimate | a RegisterUsage name
  missing: ignore         # ignore | estimate
  fields: [input, output, total]
turns:
  agent:
    model: echo
    steps: [reply]
    maxLoops: 0           # 0 uses the config value
    toolMode: none        # none | auto | required | sequential | parallel
steps:
  reply:
    model: ""             # empty inherits the turn model
    system: ""            # optional system message sent before the call
models:
  echo:
    driver: echo
  openai:
    driver: openai
    baseUrl: https://api.openai.com/v1
    apiKeyEnv: OPENAI_API_KEY
    model: gpt-4o-mini
    timeout: 60s
  grok:
    driver: grok
    baseUrl: https://api.x.ai/v1
    apiKeyEnv: XAI_API_KEY
    model: grok-4
    timeout: 60s
  claude:
    driver: claude
    baseUrl: https://api.anthropic.com
    apiKeyEnv: ANTHROPIC_API_KEY
    model: claude-sonnet-4-5
    timeout: 60s
```

`driver: kafka` with empty `brokers` fails at open. Kafka `Get` returns runs this process enqueued. The topic is the queue.

An empty tenant id is one local scope. A set tenant id keeps context history inside that tenant. `Get` by id is not filtered. The queue worker claims every tenant. `Find` filters by tenant, user, entity, and owner keys.

## Compaction

Compaction is off by default. It runs only when context is on, the driver is not `none`, and the prior message count is above `limit`. The stored history stays complete. The model sees the compacted list.

`window` keeps the last `limit` messages. Register another strategy before the turn:

```go
lorn.RegisterCompactor("mine", func(limit int) lorn.Compactor { return mine{n: limit} })
```

The submit value wins, then the turn `compaction`, then config. An unknown name returns `lorn: unknown compactor "..."`. `limit` `0` does not compact.

```yaml
turns:
  agent:
    compaction:
      driver: window
      limit: 8
```

## Usage

Usage is off by default. `none` stores no counts. The run still completes.

`provider` stores the counts the driver reported. `openai` and `grok` read `usage.prompt_tokens`, `usage.completion_tokens`, and `usage.total_tokens`. `claude` reads `usage.input_tokens` and `usage.output_tokens` and sets `total` to their sum. `estimate` counts about one token per four characters. `missing: estimate` fills that estimate only when the chosen counter returns all zeros.

`fields` chooses which of `input`, `output`, and `total` are kept. A custom counter uses `RegisterUsage`. An unknown name returns `lorn: unknown usage counter "..."`.

Counts are stored on the step, summed onto the turn, and stored on the run. The trace shows the run total. Zeros are omitted from JSON.

## Owner

`tenantId`, `userId`, `entityId`, and `owner` are optional. Empty values are omitted. When you set them, the run, the turn, and each step store them. `Find` returns the matching turns.

```go
id, _ := rt.Submit(ctx, lorn.SubmitRequest{
    Input: "hello", EntityID: "card-1", Owner: map[string]string{"agent": "a1"},
    Identity: lorn.Identity{TenantID: "t1", UserID: "u1"},
})
turns, _ := rt.Find(ctx, lorn.OwnerQuery{EntityID: "card-1"})
```

## Envelopes

An envelope is a named preset. It sets context, system text, allowed tools, tool mode, output shape, and the starting model. The same `Runtime` loop runs all of them. `--model` still wins for that turn. Submit `toolMode` wins over the turn, then the envelope. An unknown mode returns `lorn: unknown tool mode "..."`.

Built-ins:

| Name | Context | Output |
| --- | --- | --- |
| `chat` | true. Prior messages for this turn name are loaded. | The model text. |
| `judge` | false | JSON verdict `pass`, `fail`, or `hold`, plus `reason`. Other text becomes `hold`. |
| `servitor` | false | Double gate from the Servitor protocol. Input must be `servitor.v1`. Output must be `tool_calls` or `rejected`. |
| `blind` | false | The model text. Current input only. |

No envelope means context true and no system text. `context` omitted in JSON means true. `false` is shown. A later turn with context true sees the user, assistant, and tool messages from earlier context-true turns of the same turn name. Context false does not read or write that history.

```sh
lorn turn --envelope chat --input "one"
lorn turn --envelope chat --input "two"
lorn turn --envelope blind --input "two"
lorn turn --context false --input "solo"
lorn turn --envelope judge --input "ship it"
lorn turn --envelope servitor --input "hello"
lorn turn --envelope servitor --model echo-live --input '{"envelope":"servitor.v1","intent":"card.claim.v1","payload":{"id":"1"}}'
```

Echo repeats the input, so judge and servitor show the gate result:

```text
58810e67-e95f-49dd-b484-190679d40392 completed
1 echo {"verdict":"hold","reason":"model output is not a verdict"}
```

```text
a147d6c9-b0aa-4ac5-869a-a6adf3eb4f3e completed
1 echo {"rejected":true,"reason":"envelope is not servitor.v1"}
```

```text
b35964c2-b87c-4405-81c6-306685b80e34 completed
1 echo {"rejected":true,"reason":"model output is not tool calls"}
```

A model that returns `{"verdict":"pass","reason":"ok"}` is stored as that JSON. A model that returns `{"tool_calls":[{"name":"card.claim","arguments":{"id":"1"}}]}` is stored as that JSON. The servitor envelope checks that shape. A tool name outside its `tools` list is rejected in the stored text. Servitor does not call a registered tool unless `toolMode` is not `none`.

## Tools

Tools are optional. Nothing is registered at `Open`. Zero tools still completes the turn. `toolMode` `none` does not send tools and does not execute tool calls.

```go
lorn.RegisterTool(lorn.EchoTool{}) // name echo_args; returns the arguments as JSON
lorn.RegisterBasicTools()          // registers EchoTool only
```

`RegisterTool` replaces the same name. `UnregisterTool` removes one. Call these before the turn runs.

A tool may add `Parameters() map[string]any`. That value is the JSON Schema. A tool without it sends `{"type":"object","properties":{}}`. `EchoTool` sends `{"type":"object","additionalProperties":true}`.

The loop sends this shape on `Completion.Tools` when the mode is not `none` and at least one tool is visible:

```json
[{"name":"echo_args","description":"Returns the arguments as JSON.","parameters":{"type":"object","additionalProperties":true}}]
```

The model asks for a tool with this text. Live drivers also accept native tool-call replies and convert them to this text:

```json
{"tool_calls":[{"name":"echo_args","arguments":{"x":1}}]}
```

| Mode | Behavior |
| --- | --- |
| `none` | No tool definitions. No tool execution. One pass per named step. |
| `auto` | Send the visible tools. Run every returned call, in order. Call the model again with the results. |
| `required` | Same execution as `auto`. The first reply must contain a tool call. Otherwise the run fails with `lorn: tool mode required got no tool call`. No visible tool fails with `lorn: tool mode required needs a tool`. |
| `sequential` | Same as `auto`, but only the first tool call in a reply runs. The model can ask for the next call. |
| `parallel` | Same as `auto`, but the calls in one reply run together. Results stay in request order. |

The tool path runs on the last named step. It stops when the model returns no tool calls, or when model calls reach `maxLoops`. `maxLoops` `1` still sends the definitions. It does not run a follow-up call, so it does not execute tools.

`lorn turn --tool-mode auto --input hello` with the echo model prints the input. Echo does not emit a tool call, so no tool runs:

```text
3cd566f3-8177-4de0-8e73-58a2317919cd completed
1 echo hello
```

This library run registers `echo_args`. The model is a stub. The first reply is one tool call. The second reply is the final text. `toolMode` is `auto`. `maxLoops` is `4`. Context is false. The CLI prints `seq`, model, and content. It does not print the step name. The JSON step `name` is `echo_args` on the tool step.

```text
76aa88a5-df8f-4354-93a6-20bd8d279063 completed
1 echo {"tool_calls":[{"name":"echo_args","arguments":{"x":1}}]}
2 echo {"result":"{\"x\":1}"}
3 echo sum is 2
```

```json
{"turn":{"id":"76aa88a5-df8f-4354-93a6-20bd8d279063","name":"agent","status":"completed","input":"sum","context":false,"steps":[{"id":"311b8714-76a3-4753-880e-5f28981fa9ea","seq":1,"name":"reply","role":"assistant","content":"{\"tool_calls\":[{\"name\":\"echo_args\",\"arguments\":{\"x\":1}}]}","model":"echo"},{"id":"2b8b59d6-0a38-4945-8e8c-2695b0dd1adb","seq":2,"name":"echo_args","role":"tool","content":"{\"result\":\"{\\\"x\\\":1}\"}","model":"echo"},{"id":"dbfe7805-43c4-460c-9f56-c9f018a25cdb","seq":3,"name":"reply","role":"assistant","content":"sum is 2","model":"echo"}]}}
```

Each result is a step with role `tool`. The step name is the tool name. The content is JSON: `{"result":"..."}` or `{"error":"..."}`. A context-true turn stores that message. The next model call in the same turn sees it.

An empty envelope `tools` list allows every registered tool. A non-empty list is the allow list. Only those names are sent to the model. A call outside the list, a missing tool, or a `Call` error is a tool step. The turn still completes.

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
turns:
  agent:
    envelope: chat
    model: echo
    steps: [reply]
    toolMode: auto
    maxLoops: 4
envelopes:
  chat:
    toolMode: auto
    tools: [echo_args]
  judge:
    model: openai
    tools: []
```

## Optional processor

The processor is the runtime. Its job is to keep the queue moving. It ships in `github.com/Syluxso/lorn/runtime`. Package `lorn` does not import it. `Open` does not start it. Config default is `processor.driver: none`.

| `processor.driver` | What runs |
| --- | --- |
| `none` | Nothing. `runtime.Start` returns a runtime whose `Run` returns immediately. |
| `poll` | Built-in `Poller`. |
| any `runtime.Register` name | That implementation. The built-in poller is not used. |

`poll` calls `ExecuteOne` in a loop until the process is interrupted.

- Async driver `kafka`: `ExecuteOne` claims by consuming the topic. The loop is the consumer. After an empty fetch it waits 20ms and claims again.
- Any other async driver, including SQLite: `ExecuteOne` claims one row. After an empty claim it sleeps for `processor.interval` (default `250ms`).

```yaml
processor:
  driver: poll
  interval: 250ms
```

```sh
go run ./cmd/lorn process --config lorn.yaml
```

With `driver: none` the command prints `processor off` and exits 0. With `poll` it runs until Ctrl-C. A canceled run exits 0.

Library:

```go
import "github.com/Syluxso/lorn/runtime"

cfg.Processor.Driver = "poll"
proc, err := runtime.Start(ctx, cfg, nil) // nil LLM uses the config router
err = proc.Run(ctx)                        // blocks; returns ctx.Err() on cancel
```

Replace the built-in. Register before `Start`. Config then names it. `Run` is the whole interface.

```go
type mine struct{}

func (mine) Run(ctx context.Context) error { return nil }

runtime.Register("mine", func(cfg lorn.Config, exec runtime.Exec) (runtime.Runtime, error) {
    return mine{}, nil // exec is lorn.Runtime.ExecuteOne; call it or ignore it
})
cfg.Processor.Driver = "mine"
```

`exec` claims one run. A replacement can ignore it and use its own worker. An unknown processor name returns `lorn: unknown processor "..."`.

## CLI

From this repo. Errors print `error: ...` on stderr and the process exits non-zero.

```sh
go run ./cmd/lorn --version
go run ./cmd/lorn turn --input "hello"
go run ./cmd/lorn turn --config lorn.yaml --turn agent --model echo-override --tool-mode auto --max-loops 4 --input "hello" --trace
go run ./cmd/lorn run --input "hello"    # same command as turn
go run ./cmd/lorn serve --addr :8080 --config lorn.yaml
go run ./cmd/lorn mcp --config lorn.yaml
go run ./cmd/lorn process --config lorn.yaml
```

| Flag | Commands | Default | Meaning |
| --- | --- | --- | --- |
| `--config` | all, including `process` | none | YAML path. Empty uses defaults. |
| `--input` | `turn`, `run` | empty | User text. |
| `--turn` | `turn`, `run` | `agent` | Turn name in config. |
| `--run` | `turn`, `run` | empty | Same as `--turn`, used only when `--turn` was not set. |
| `--model` | `turn`, `run` | empty | Model override for this turn. |
| `--envelope` | `turn`, `run` | empty | `chat`, `judge`, `servitor`, or `blind`. |
| `--context` | `turn`, `run` | empty | `true` or `false`. Empty keeps the envelope default. |
| `--max-loops` | `turn`, `run` | `0` | Model-call cap when a tool mode is on. `0` keeps the config value. |
| `--tool-mode` | `turn`, `run` | empty | `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the turn, then the envelope. |
| `--compaction` | `turn`, `run` | empty | `none`, `window`, or a registered name. Empty keeps the turn, then config. |
| `--compaction-limit` | `turn`, `run` | `0` | Message count that starts compaction. `0` keeps the lower value. |
| `--usage` | `turn`, `run` | empty | `none`, `provider`, `estimate`, or a registered counter. |
| `--entity` | `turn`, `run` | empty | Optional owner entity id. |
| `--trace` | `turn`, `run` | false | Also print the run id. |
| `--addr` | `serve` | `:8080` | Listen address. |

`lorn --version` prints:

```text
1.0.0
```

`lorn turn --input "hello"` prints one status line, then one line per step (`seq`, model, content):

```text
6688f3a6-2584-414a-ba2a-ce57993bb455 completed
1 echo hello
```

`--trace` adds one line. The id matches the status line:

```text
9e859b8a-24ae-44af-8dd7-c71d0937b344 completed
1 echo hello
run 9e859b8a-24ae-44af-8dd7-c71d0937b344
```

`--model echo-override` changes the step model:

```text
993571ab-6d1f-4f3e-9e47-cae84fb4eeae completed
1 echo-override hello
```

`lorn serve` logs `lorn listening on :8080` and serves HTTP and `POST /mcp` on the same port. `lorn mcp` reads one JSON object at a time from stdin and writes one JSON object plus a newline to stdout. It sends no auth header.

## HTTP

`Content-Type` is `application/json`. Auth is off in the CLI, so no header is required. A library caller can set `Runtime.Auth`. Then every route except `/healthz` needs `Authorization`. `TokenAuth` requires `Bearer <token>` or returns `401` `{"error":"lorn: unauthorized"}`.

`GET /healthz`

```json
{"status":"UP"}
```

`POST /v1/turns` submits, drains, and returns the turn. Body fields: `turn` (default `agent`), `input`, `model`, `envelope`, `context`, `maxLoops`, `toolMode`, `compaction`, `compactionLimit`, `usage`, `entityId`, `owner`. `maxLoops` `0` or omitted keeps the config value. Empty `toolMode` keeps the turn, then the envelope. Empty `compaction` and `usage` keep the turn, then config. `owner` is a string map. Empty owner fields are omitted from the turn JSON. A non-zero usage object has `input`, `output`, and `total`.

Request:

```json
{"turn":"agent","input":"hello","model":""}
```

`200`

```json
{"turn":{"id":"3b2379d8-4ca6-437c-9374-43631fe7a64c","name":"agent","status":"completed","input":"hello","steps":[{"id":"3700f3ce-9466-4649-90ce-4605a33430a0","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
```

Empty identity fields are omitted. A non-empty submit model adds `"model"` on the turn object after `"input"`. `steps` is always present. Each step has `id`, `seq` (1-based), `name`, `role` (`assistant` or `tool`), `content`, `model`. A tool step uses the tool name as `name`.

`GET /v1/turns/{id}` returns the same `{"turn":...}` object. Unknown id is `404` `{"error":"sql: no rows in result set"}` on the SQLite driver.

`GET /v1/turns/{id}/trace`

```json
{"trace":{"runId":"3b2379d8-4ca6-437c-9374-43631fe7a64c","turnId":"3b2379d8-4ca6-437c-9374-43631fe7a64c","status":"completed"}}
```

`error` is present on the trace only when non-empty.

Unknown turn name is `400`:

```json
{"error":"lorn: unknown turn \"missing\""}
```

A model error during drain is `502` `{"error":"..."}`.

## MCP

One tool: `lorn_turn`. Protocol `2024-11-05`. Methods: `initialize`, `tools/list`, `tools/call`. Any other method, including `notifications/initialized`, returns JSON-RPC `-32601`. No resources, prompts, or sampling. `capabilities.tools` is `{}`.

Stdio (`lorn mcp`) and `POST /mcp` use the same bodies. HTTP status is `200` for JSON-RPC results and for `-32601`. A bad tool payload is HTTP `400` `{"error":"..."}` with no `jsonrpc` wrapper. Submit failure is HTTP `400`. Drain failure is HTTP `502`. Auth failure on HTTP MCP is HTTP `401` `{"error":"lorn: unauthorized"}`. Stdio MCP does not send `Authorization`.

Request `initialize`:

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
```

Response:

```json
{"id":1,"jsonrpc":"2.0","result":{"capabilities":{"tools":{}},"protocolVersion":"2024-11-05","serverInfo":{"name":"lorn","version":"1.0.0"}}}
```

Request `tools/list`:

```json
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
```

Response:

```json
{"id":2,"jsonrpc":"2.0","result":{"tools":[{"description":"Submit one Lorn turn.","inputSchema":{"properties":{"compaction":{"type":"string"},"compactionLimit":{"type":"number"},"context":{"type":"boolean"},"entityId":{"type":"string"},"envelope":{"type":"string"},"input":{"type":"string"},"maxLoops":{"type":"number"},"model":{"type":"string"},"owner":{"type":"object"},"toolMode":{"type":"string"},"turn":{"type":"string"},"usage":{"type":"string"}},"required":["input"],"type":"object"},"name":"lorn_turn"}]}}
```

`input` is required. `turn` defaults to `agent`. `model` overrides the turn for this call. `maxLoops` `0` or omitted keeps the config value. `toolMode` is `none`, `auto`, `required`, `sequential`, or `parallel`. Empty keeps the turn, then the envelope. `compaction` is `none`, `window`, or a registered name. `usage` is `none`, `provider`, `estimate`, or a registered counter. `owner` is a string map.

Request `tools/call`:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_turn","arguments":{"turn":"agent","input":"hello","model":""}}}
```

Response. `result.content[0].text` is a JSON **string**. Parse it. It is not an object.

```json
{"id":3,"jsonrpc":"2.0","result":{"content":[{"text":"{\"turn\":{\"id\":\"a6f5b4f4-ca65-4704-9d61-afddd02c8e29\",\"name\":\"agent\",\"status\":\"completed\",\"input\":\"hello\",\"steps\":[{\"id\":\"9c363d25-7358-454d-bfeb-dc3dbf205b29\",\"seq\":1,\"name\":\"reply\",\"role\":\"assistant\",\"content\":\"hello\",\"model\":\"echo\"}]}}","type":"text"}]}}
```

`envelope` and `context` are optional. Judge call:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_turn","arguments":{"envelope":"judge","input":"ship it"}}}
```

```json
{"id":3,"jsonrpc":"2.0","result":{"content":[{"text":"{\"turn\":{\"id\":\"1ef619ab-a982-447f-8d75-882871b3c9a3\",\"name\":\"agent\",\"status\":\"completed\",\"input\":\"ship it\",\"envelope\":\"judge\",\"context\":false,\"steps\":[{\"id\":\"188d3058-d0fe-48e8-a203-3d367388b5f0\",\"seq\":1,\"name\":\"reply\",\"role\":\"assistant\",\"content\":\"{\\\"verdict\\\":\\\"hold\\\",\\\"reason\\\":\\\"model output is not a verdict\\\"}\",\"model\":\"echo\"}]}}","type":"text"}]}}
```

Parsed judge `text`:

```json
{"turn":{"id":"1ef619ab-a982-447f-8d75-882871b3c9a3","name":"agent","status":"completed","input":"ship it","envelope":"judge","context":false,"steps":[{"id":"188d3058-d0fe-48e8-a203-3d367388b5f0","seq":1,"name":"reply","role":"assistant","content":"{\"verdict\":\"hold\",\"reason\":\"model output is not a verdict\"}","model":"echo"}]}}
```

Parsed `text` for the default echo turn:

```json
{"turn":{"id":"a6f5b4f4-ca65-4704-9d61-afddd02c8e29","name":"agent","status":"completed","input":"hello","steps":[{"id":"9c363d25-7358-454d-bfeb-dc3dbf205b29","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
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
id, _ := rt.Submit(ctx, lorn.SubmitRequest{Turn: "agent", Input: "hello", Model: "", ToolMode: "auto", MaxLoops: 4})
_ = rt.Drain(ctx)
turn, _ := rt.Get(ctx, id)   // public turn and steps
tr, _ := rt.Trace(ctx, id)   // internal run; tr.Usage is the token roll-up when usage is on
```

`lorn.RegisterCompactor` and `lorn.RegisterUsage` add strategies. Call them before the turn runs. Config `compaction.driver` and `usage.driver` select the names. `none` is the default for both.

`rt.Auth = lorn.TokenAuth{Token: "secret", Identity: lorn.Identity{UserID: "u1"}}` turns auth on for HTTP and HTTP MCP. Leave `Auth` nil to skip it. Empty identity is stored as null and omitted from JSON.


## Roadmap

- Integration toolset with [byzantineapp.com](https://byzantineapp.com) system
- Integration with [temporal.io](https://temporal.io) natively
- Fully functional as stand alone local command line agent
- Fully functional as hosted agent — completed
- Fully functional as MCP accessed agent — in progress
