# Lorn

Lorn is a headless Go agent runtime. It runs async agent loops. It does not ship a harness, a chat product, or a Byzantine install.

The loop follows the execution shape in `byz-agent` and `byz-chat`. Lorn does not import those modules. Byzantine can import Lorn later.

```go
import "github.com/Syluxso/lorn"
```

## Words

- A **turn** is the unit you submit.
- A **step** is one model call inside that turn.
- A **run** is the internal execution record. You see it only when you ask for the trace.

## What a turn does

1. Config names the turn and the steps inside it.
2. The async driver queues an internal run for that turn. SQLite is the default. Kafka is a stub you can select.
3. The loop claims the run and calls the model once per step.
4. Each step can name a different model. A model name maps to the echo driver or an OpenAI-compatible endpoint. Change the live config to route the next turn without a restart.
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

`driver: kafka` selects the Kafka stub. `driver: postgres` on `memory` opens Postgres. Both keep the agent code unchanged.

## Surfaces

- `POST /v1/turns` with `{"turn":"agent","input":"hello","model":""}`
- `GET /v1/turns/{id}`
- `GET /v1/turns/{id}/trace` for the internal run
- `POST /mcp` and `lorn mcp` with MCP methods `initialize`, `tools/list`, and `tools/call`
- `lorn turn`, `lorn serve`, and `lorn mcp`
