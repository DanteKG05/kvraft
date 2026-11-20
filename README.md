# kvraft

A replicated, fault-tolerant key-value store built on the [Raft consensus algorithm](https://raft.github.io/raft.pdf), written in Go from scratch (no Raft library).

A cluster of 3–5 nodes elects a leader, replicates every write to a majority before acknowledging it, and keeps serving reads and writes as long as a majority of nodes is alive.

## Status

🚧 **Milestone 1 — leader election.** Nodes persist their term and vote, answer RequestVote, and elect a leader: a node that hears nothing for a randomized timeout becomes a candidate and wins with a majority of votes. Leader heartbeats are next (#5). The HTTP API still serves a single in-memory store. See the [roadmap](#roadmap) and the open issues for what's next.

## Quick start

```bash
go run ./cmd/kvraft -addr :8080

curl -X PUT localhost:8080/kv/greeting -d 'hello'
curl localhost:8080/kv/greeting          # hello
curl -X DELETE localhost:8080/kv/greeting
```

## Architecture

```
client ──HTTP──▶ node (leader)
                   │  append command to Raft log
                   │  replicate via AppendEntries RPC ──▶ followers
                   │  once a majority has it: commit
                   ▼
                 apply to state machine (internal/store)
```

| Package | Responsibility |
|---|---|
| `internal/store` | Deterministic in-memory state machine (the thing being replicated) |
| `internal/raft` | Leader election, log replication, persistence, snapshots *(in progress: Figure 2 state, RPC types, RequestVote receiver, election timer and candidate)* |
| `internal/transport` | RPC between nodes: an in-memory network for tests that can partition, drop and delay messages *(a multi-process transport is planned)* |
| `internal/fakeclock` | Manually advanced clock, so tests fire election timeouts one at a time instead of sleeping |
| `cmd/kvraft` | Node binary + client-facing HTTP API |

Design choices and the reasoning behind them are recorded in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0 — Single-node store + HTTP API + CI
- [ ] M1 — Raft leader election (terms, RequestVote, randomized timeouts)
- [ ] M2 — Log replication (AppendEntries, commit index, apply loop)
- [ ] M3 — Persistence (write-ahead log, crash recovery)
- [ ] M4 — Linearizable client API (leader redirect, dedup by client/request ID)
- [ ] M5 — Snapshots and log compaction
- [ ] M6 — Fault-injection test harness (partitions, crashes, message loss)
- [ ] M7 — Benchmarks, metrics, Docker Compose cluster

## Development

```bash
go test -race ./...
```

Development uses an AI-assisted workflow: a builder agent proposes changes as pull requests, a panel of reviewer agents critiques them, and I set direction, review the discussion, and own the design decisions. See [AGENTS.md](AGENTS.md).
