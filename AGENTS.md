# Agent guide: kvraft

Instructions for any AI agent working in this repo. The daily workflow (builder → review panel → deliberation → merge) is in [docs/agent-pipeline.md](docs/agent-pipeline.md). Follow it.

## Project goal
A from-scratch Raft-replicated key-value store in Go that is correct, well-tested, and easy for its owner (Dante) to explain in a backend/infrastructure interview. Favor clarity over cleverness. Every component should be something a human can walk through on a whiteboard.

## Commands
```bash
go vet ./...
gofmt -l .                 # must print nothing
go test -race -count=1 ./...
go run ./cmd/kvraft -addr :8080
```
CI runs exactly vet, gofmt, and race-enabled tests (`.github/workflows/ci.yml`).

## Conventions
- Go version: as in `go.mod`. Standard library first; see DECISIONS.md D002 before adding a dependency.
- Packages under `internal/`. Binaries under `cmd/`.
- Every exported identifier has a doc comment. Package docs explain *why*, not just *what*.
- Tests sit next to code (`foo_test.go`). Prefer table-driven tests. Concurrency code must be tested under `-race`.
- Raft code follows the paper's terminology (term, commitIndex, lastApplied, nextIndex, matchIndex) and cites the paper section (e.g. `// §5.3`) where a rule is implemented.
- Use `log/slog` for logging, with `node`, `term`, and `role` attributes in Raft code.
- Deterministic tests: inject clocks/randomness; no `time.Sleep`-based flakiness when it can be avoided.

## Milestones
Tracked as issue labels `M0`…`M7`, matching the README roadmap. Do them in order.
