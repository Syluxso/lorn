# Lorn

Lorn is a headless Go agent runtime. It runs async agent loops. It does not ship a harness or a chat product.

```go
import "github.com/Syluxso/lorn"
```

## Words

- A **turn** is the unit you submit.
- A **step** is one model call inside that turn.
- A **run** is the internal execution record. You see it only when you ask for the trace.

## What a turn does

1. Config names the turn and the steps inside it.
2. The async driver queues an internal run for that turn. SQLite is the default. Kafka is available when you set brokers.
3. The loop claims the run and calls the model once per step.
4. Each step can name a different model. Submit can override that model for one turn. A model name maps to echo, openai, grok, or claude. An unknown model name uses echo. A driver name that is not registered returns an error. Each HTTP model has a timeout. An empty timeout is 60s. Change the live config to route the next turn without a restart.
5. The memory driver stores the steps. SQLite is the default. Postgres is available when you set its DSN.
6. Auth is off unless you set `Runtime.Auth`. Empty identity fields stay null.

The API, the MCP tool `lorn_turn`, and the `lorn` CLI call the same `Runtime`. `TokenAuth` is one bearer-token hook.

## Local turn

```sh
go run ./cmd/lorn turn --input "hello"
go run ./cmd/lorn serve --addr :8080
go run ./cmd/lorn mcp
go run ./cmd/lorn --version
```

`lorn run` is an alias of `lorn turn`. The word run in the output is the internal trace.

Copy `lorn.example.yaml` when you want to change drivers or models.

```yaml
async:
  driver: sqlite
  dsn: lorn-async.db
memory:
  driver: sqlite
  dsn: lorn.db
turns:
  agent:
    model: echo
    steps:
      - reply
steps:
  reply: {}
```

`driver: kafka` with `brokers` uses Kafka. `topic` defaults to `lorn.runs`. `group` defaults to `lorn`. `driver: postgres` on `memory` opens Postgres. `RegisterAsync`, `RegisterMemory`, and `RegisterLLM` add another driver that config can select. The agent loop stays the same.

## Surfaces

- `POST /v1/turns` with `{"turn":"agent","input":"hello","model":""}`
- `GET /v1/turns/{id}`
- `GET /v1/turns/{id}/trace` for the internal run
- `POST /mcp` and `lorn mcp` with MCP methods `initialize`, `tools/list`, and `tools/call`
- `lorn turn`, `lorn serve`, and `lorn mcp`
