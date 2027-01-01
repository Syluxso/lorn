# Lorn

Lorn is a headless Go agent runtime. It runs async agent loops. It does not ship a harness, a chat product, or a Byzantine install.

The loop follows the run and turn split in `byz-agent` and `byz-chat`. Lorn does not import those modules. Byzantine can import Lorn later.

```go
import "github.com/Syluxso/lorn"
```

## What a run does

1. Config names the run and the turns inside it.
2. The async driver queues the run. SQLite is the default. Kafka is a stub you can select.
3. The loop claims the run and calls the model once per turn.
4. Each turn can name a different model. Change the live config to route the next run without a restart.
5. The memory driver stores the turns. SQLite is the default. Postgres is available when you set its DSN.
6. Auth is off unless you set `Runtime.Auth`. Empty identity fields stay null.

The API, the MCP tool `lorn_run`, and the `lorn` CLI call the same `Runtime`.

## Local run

```sh
go run ./cmd/lorn run -input "hello"
go run ./cmd/lorn serve -addr :8080
```

Copy `lorn.example.yaml` when you want to change drivers or models.

```yaml
async:
  driver: sqlite
  dsn: lorn-async.db
memory:
  driver: sqlite
  dsn: lorn.db
runs:
  agent:
    model: echo
    turns:
      - reply
turns:
  reply: {}
```

`driver: kafka` selects the Kafka stub. `driver: postgres` on `memory` opens Postgres. Both keep the agent code unchanged.

## Surfaces

- `POST /v1/runs` with `{"run":"agent","input":"hello","model":""}`
- `GET /v1/runs/{id}`
- `POST /mcp` with MCP methods `initialize`, `tools/list`, and `tools/call`
- `lorn run` and `lorn serve`
