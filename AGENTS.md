# AGENTS.md — HeartBeat

Quick reference for AI agents working in `github.com/KAnggara75/HeartBeat`.

## Project Overview
HeartBeat is a standalone Go (`go 1.26.0`, `CGO_ENABLED=0`) keep-alive daemon and one-shot CLI (`--once`) that prevents free/low-tier **Supabase** databases and **Aiven Apache Kafka** clusters from pausing due to inactivity.

## Baseline Context (`.context/`)
- [.context/PROJECT_CONTEXT.md](.context/PROJECT_CONTEXT.md) — Purpose, boundaries, glossary, external systems, runtime constraints.
- [.context/ARCHITECTURE.md](.context/ARCHITECTURE.md) — Component diagram, data flow, concurrency, error handling, observability.
- [.context/CODEBASE_MAP.md](.context/CODEBASE_MAP.md) — Module navigation map and package responsibilities.
- [.context/DECISIONS.md](.context/DECISIONS.md) — Append-only Architecture Decision Records (`ADR-001`–`ADR-006`).
- [.context/TODO.md](.context/TODO.md) — Technical debt and immediate tasks.

## Key Commands
- **Test**: `go test ./... -v -race`
- **Build**: `go build -ldflags="-w -s" -o bin/heartbeat ./cmd/heartbeat`
- **Run once**: `./bin/heartbeat -config config.yaml --once`
- **Docker**: Multi-arch (`linux/amd64`, `linux/arm64`) via [Dockerfile](Dockerfile) and [.github/workflows/CI.yml](.github/workflows/CI.yml)

## Conventions
- Keep builds pure Go (`CGO_ENABLED=0`) so cross-compilation and Alpine images work without C toolchains.
- Follow Conventional Commits (`feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `perf`, `ci`).
- Never commit secrets or credentials; use environment variable substitution or Spring Cloud Config (`scc2go`).
- Preserve existing ADRs in `.context/DECISIONS.md` (append-only).
