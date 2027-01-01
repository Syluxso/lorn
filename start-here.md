# Lorn

A standalone Go agent runtime.

## What we are building

A focused Go project that provides:

- An agent loop
- Async execution with pluggable drivers: SQLite by default, Kafka when you set brokers, or your own
- Persistent memory with pluggable drivers: SQLite by default, Postgres when you set a DSN
- A local path that runs with no extra services
- Optional auth, tenancy, and identity, so it works as a local tool or inside a multi-tenant app
- One core behind three surfaces:
  1. CLI
  2. Library
  3. API and MCP

## Status

Version 0.2.0 is in testing on the Lorn board.
The public unit is an invocation. A step is one model call. A run is the internal trace.
