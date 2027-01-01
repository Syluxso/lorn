# Lorn

Headless async Go agent runtime. Module `github.com/Syluxso/lorn`. Version `1.0.0`. No harness. No chat app. One loop behind the library, the CLI, HTTP, and MCP.

A **turn** is what you submit. A **step** is one model call in that turn. A **run** is the internal queue record. The run id equals the turn id. You see the run only on a trace.

## Loop

1. Config names the turn, its model, and its step names in order.
2. Submit writes a queued run. SQLite is the default queue (`lorn-async.db`).
3. Drain claims the run and calls the model once per step.
4. Memory stores each step. SQLite is the default (`lorn.db`).
5. The run status becomes `completed` or `failed`.

Model for a step, first non-empty wins: submit `--model` / JSON `model`, then the step `model`, then the turn `model`, then `echo`.

An unknown model name uses echo. The step still records the name you sent. A driver name that is not registered returns `lorn: unknown model driver "..."`.

`echo` repeats the last user message. `openai` and `grok` POST `{baseUrl}/chat/completions` with `Authorization: Bearer` from `apiKeyEnv`. `grok` default base is `https://api.x.ai/v1`. `claude` POSTs `{baseUrl}/v1/messages` with header `x-api-key` and `anthropic-version: 2023-06-01`. Default base is `https://api.anthropic.com`. System messages are sent as the Claude `system` field. `max_tokens` is `1024`.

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
turns:
  agent:
    model: echo
    steps: [reply]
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

## CLI

From this repo. Errors print `error: ...` on stderr and the process exits non-zero.

```sh
go run ./cmd/lorn --version
go run ./cmd/lorn turn --input "hello"
go run ./cmd/lorn turn --config lorn.yaml --turn agent --model echo-override --input "hello" --trace
go run ./cmd/lorn run --input "hello"    # same command as turn
go run ./cmd/lorn serve --addr :8080 --config lorn.yaml
go run ./cmd/lorn mcp --config lorn.yaml
```

| Flag | Commands | Default | Meaning |
| --- | --- | --- | --- |
| `--config` | all | none | YAML path. Empty uses defaults. |
| `--input` | `turn`, `run` | empty | User text. |
| `--turn` | `turn`, `run` | `agent` | Turn name in config. |
| `--run` | `turn`, `run` | empty | Same as `--turn`, used only when `--turn` was not set. |
| `--model` | `turn`, `run` | empty | Model override for this turn. |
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

`POST /v1/turns` submits, drains, and returns the turn. Body fields: `turn` (default `agent`), `input`, `model` (optional).

Request:

```json
{"turn":"agent","input":"hello","model":""}
```

`200`

```json
{"turn":{"id":"3b2379d8-4ca6-437c-9374-43631fe7a64c","name":"agent","status":"completed","input":"hello","steps":[{"id":"3700f3ce-9466-4649-90ce-4605a33430a0","seq":1,"name":"reply","role":"assistant","content":"hello","model":"echo"}]}}
```

Empty identity fields are omitted. A non-empty submit model adds `"model"` on the turn object after `"input"`. `steps` is always present. Each step has `id`, `seq` (1-based), `name`, `role` (`assistant`), `content`, `model`.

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
{"id":2,"jsonrpc":"2.0","result":{"tools":[{"description":"Submit one Lorn turn.","inputSchema":{"properties":{"input":{"type":"string"},"model":{"type":"string"},"turn":{"type":"string"}},"required":["input"],"type":"object"},"name":"lorn_turn"}]}}
```

`input` is required. `turn` defaults to `agent`. `model` overrides the turn for this call.

Request `tools/call`:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"lorn_turn","arguments":{"turn":"agent","input":"hello","model":""}}}
```

Response. `result.content[0].text` is a JSON **string**. Parse it. It is not an object.

```json
{"id":3,"jsonrpc":"2.0","result":{"content":[{"text":"{\"turn\":{\"id\":\"a6f5b4f4-ca65-4704-9d61-afddd02c8e29\",\"name\":\"agent\",\"status\":\"completed\",\"input\":\"hello\",\"steps\":[{\"id\":\"9c363d25-7358-454d-bfeb-dc3dbf205b29\",\"seq\":1,\"name\":\"reply\",\"role\":\"assistant\",\"content\":\"hello\",\"model\":\"echo\"}]}}","type":"text"}]}}
```

Parsed `text`:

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
id, _ := rt.Submit(ctx, lorn.SubmitRequest{Turn: "agent", Input: "hello", Model: ""})
_ = rt.Drain(ctx)
turn, _ := rt.Get(ctx, id)   // public turn and steps
tr, _ := rt.Trace(ctx, id)   // internal run
```

`rt.Auth = lorn.TokenAuth{Token: "secret", Identity: lorn.Identity{UserID: "u1"}}` turns auth on for HTTP and HTTP MCP. Leave `Auth` nil to skip it. Empty identity is stored as null and omitted from JSON.
