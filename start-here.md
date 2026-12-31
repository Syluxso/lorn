# Lorn

Standalone Go chat + async agent extracted from the Byzantine / Gears stack.

## What we are building

A focused, independent Go project that provides:

- Chat interface / agent loop
- Async execution (pluggable drivers: Kafka, SQLite, etc.)
- Persistent memory / state (pluggable drivers: SQLite, Postgres, etc.)
- Defaults that let a vibe coder or engineer clone, build, and run it in minutes (SQLite for everything out of the box)
- Open architecture for auth, tenancy, and identity (nullable / optional so it works as a pure local agent or inside a multi-tenant web app)
- Internal SDK + open endpoints + MCP so the same core can be used in three ways:
  1. Local CLI agent
  2. Embedded library
  3. Network service

## Extraction plan

1. Pull the relevant chat and agent pieces out of the Byzantine monorepo (byz-chat, byz-agent, related orchestration).
2. Stand them up as this independent Go module with its own CLI, drivers, and defaults.
3. Test the standalone agent thoroughly (local SQLite path first).
4. Once stable, design the import path so the same code can be pulled back into Byzantine without forcing community contributors to adopt the full Byz stack.

## Sync-back goal

Community can improve the agent in this repo.  
Nyberg Technology continues to use the same agent inside Byzantine and Gears.  
The import/sync mechanism should keep the two in step without requiring Byz for basic agent use.

## Status

Early extraction.  
Name chosen to avoid collisions with existing CLIs (pax, mentat, chief, etc.).
