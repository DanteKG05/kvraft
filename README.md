# kvraft

A replicated, fault-tolerant key-value store built on the [Raft consensus algorithm](https://raft.github.io/raft.pdf), written in Go from scratch (no Raft library).

A cluster of 3–5 nodes elects a leader, replicates every write to a majority before acknowledging it, and keeps serving reads and writes as long as a majority of nodes is alive.

## Status

✅ **Milestone 1 — leader election** is done. Nodes persist their term and vote, answer RequestVote, and elect a leader: a node that hears nothing for a randomized timeout becomes a candidate and wins with a majority of votes. The leader sends heartbeats (empty AppendEntries) to keep its followers from starting elections; if it is cut off, the majority elects a new leader in a higher term, and the old leader steps down as soon as it hears that term.

🚧 **Milestone 2 — log replication** is in progress. The leader accepts commands (`Node.Propose`), sends each follower the entries it is missing, steps back through a diverged follower's log until the two agree, and commits an entry once a majority stores it, if the entry is from its own term (the Figure 8 rule). Followers check that the leader's entries follow on from a shared entry, delete a conflicting suffix, append what is new, and advance their commit index. The store encodes puts and deletes as log commands and applies them in log order (`Store.Apply`); the apply loop that feeds it committed entries (#8) is next. The binary runs a single-node Raft cluster whose state `GET /status` reports, while the KV API still reads and writes the in-memory store directly. See the [roadmap](#roadmap) and the open issues for what's next.

## Quick start

```bash
go run ./cmd/kvraft -addr :8080

curl -X PUT localhost:8080/kv/greeting -d 'hello'
curl localhost:8080/kv/greeting          # hello
curl -X DELETE localhost:8080/kv/greeting

curl localhost:8080/status
# once the first election timeout (150–300ms) has passed:
# {"id":"n1","role":"leader","term":1,"voted_for":"n1","commit_index":0,...}
```

`-id` sets the node's Raft ID (default `n1`).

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
| `internal/store` | Deterministic in-memory state machine (the thing being replicated) and the encoding of its put/delete commands |
| `internal/raft` | Leader election, log replication, persistence, snapshots *(in progress: leader election and log replication up to commit are done; applying committed entries is next)* |
| `internal/transport` | RPC between nodes: an in-memory network for tests that can partition, drop and delay messages *(a multi-process transport is planned)* |
| `internal/fakeclock` | Manually advanced clock, so tests fire election timeouts one at a time instead of sleeping |
| `cmd/kvraft` | Node binary + client-facing HTTP API (`/kv/{key}`, `/status`) |

Design choices and the reasoning behind them are recorded in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0 — Single-node store + HTTP API + CI
- [x] M1 — Raft leader election (terms, RequestVote, randomized timeouts, heartbeats)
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
