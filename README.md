# kvraft

A replicated, fault-tolerant key-value store built on the [Raft consensus algorithm](https://raft.github.io/raft.pdf), written in Go from scratch (no Raft library).

A cluster of 3–5 nodes elects a leader, replicates every write to a majority before acknowledging it, and keeps serving reads and writes as long as a majority of nodes is alive.

## Status

✅ **Milestone 1 — leader election** is done. Nodes persist their term and vote, answer RequestVote, and elect a leader: a node that hears nothing for a randomized timeout becomes a candidate and wins with a majority of votes. The leader sends heartbeats (empty AppendEntries) to keep its followers from starting elections; if it is cut off, the majority elects a new leader in a higher term, and the old leader steps down as soon as it hears that term.

✅ **Milestone 2 — log replication** is done. The leader accepts commands (`Node.Propose`), sends each follower the entries it is missing, steps back through a diverged follower's log until the two agree, and commits an entry once a majority stores it, if the entry is from its own term (the Figure 8 rule). Followers check that the leader's entries follow on from a shared entry, delete a conflicting suffix, append what is new, and advance their commit index. Every node then applies committed entries to its state machine in log order, on a goroutine of its own. The store encodes puts and deletes as log commands and executes them in `Store.Apply`, which is its only writer. `PUT` and `DELETE` go through the log: the handler proposes the command to the leader and answers `204` once the command has been committed and applied, a follower answers `307` with the leader's address, and a write that cannot commit in time answers `504`. `GET` reads the node's own store, so on a follower it can be stale until M4. The binary runs a single-node Raft cluster; a test runs three nodes, with an HTTP server each, over an in-memory network.

✅ **Milestone 3 — persistence** is done. Each node saves its term, vote and log before it acts on them, and `-data-dir` keeps them in checksummed files, so a restarted process resumes where it stopped. Cluster tests replace followers and leaders with new nodes over the same storage, in memory and on disk, and check that no term gets two leaders and no committed entry changes. They stop nodes between steps; killing a node in the middle of a write is left to M6.

🚧 **Milestone 4 — linearizable client API** is in progress. The store applies a client request at most once: a command can carry a client ID and a request ID, and a repeat of one already applied changes nothing ([D020](DECISIONS.md)). The HTTP API does not send those IDs yet, so a retried `PUT` or `DELETE` is still a new command, and reads can still be stale.

See the [roadmap](#roadmap) and the open issues for what's next.

## Quick start

```bash
go run ./cmd/kvraft -addr :8080

curl -X PUT localhost:8080/kv/greeting -d 'hello'
curl localhost:8080/kv/greeting          # hello
curl -X DELETE localhost:8080/kv/greeting

curl localhost:8080/status
# once the first election timeout (150–300ms) has passed:
# {"id":"n1","role":"leader","term":1,"voted_for":"n1","leader_id":"n1","commit_index":1,...}
```

`commit_index` is 1 before any write because a new leader appends a no-op entry of its own term, which a single node commits at once (§8, [D018](DECISIONS.md)). A client's first write is therefore log index 2.

`-id` sets the node's Raft ID (default `n1`).

`-data-dir <dir>` keeps the node's term, vote and log in that directory (created if missing; its parent should already exist), so a restarted node resumes from them: it comes back as a follower in the same term with the same log and is elected again at its first timeout. Without it the node keeps everything in memory and a restart starts from nothing.

```bash
go run ./cmd/kvraft -addr :8080 -data-dir ./data
```

The key-value map itself is not stored: after a restart it is rebuilt by applying the log. The earlier entries are committed again once a leader of the new term has committed its no-op ([D018](DECISIONS.md), [D019](DECISIONS.md)), so earlier keys become readable shortly after startup without a new write.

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
| `internal/store` | Deterministic in-memory state machine (the thing being replicated), changed only by applying committed commands, the encoding of its put/delete commands, and the per-client session table that skips repeated requests |
| `internal/raft` | Leader election, log replication, persistence, snapshots *(in progress: leader election, log replication, applying committed entries and persistence are done, snapshots are not; the `Persister` stores the log as well as the term and vote, and restarted nodes restore all three; the file-backed persister keeps term and vote in one file and the log in an append-only, checksummed file of its own, and `-data-dir` gives the binary one)* |
| `internal/transport` | RPC between nodes: an in-memory network for tests that can partition, drop and delay messages *(a multi-process transport is planned)* |
| `internal/fakeclock` | Manually advanced clock, so tests fire election timeouts one at a time instead of sleeping |
| `cmd/kvraft` | Node binary + client-facing HTTP API (`/kv/{key}`, `/status`): writes are proposed to the leader's log and answered once applied |

Design choices and the reasoning behind them are recorded in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0 — Single-node store + HTTP API + CI
- [x] M1 — Raft leader election (terms, RequestVote, randomized timeouts, heartbeats)
- [x] M2 — Log replication (AppendEntries, commit index, apply loop)
- [x] M3 — Persistence (write-ahead log, crash recovery)
- [ ] M4 — Linearizable client API (leader redirect, dedup by client/request ID)
- [ ] M5 — Snapshots and log compaction
- [ ] M6 — Fault-injection test harness (partitions, crashes, message loss)
- [ ] M7 — Benchmarks, metrics, Docker Compose cluster

## Development

```bash
go test -race ./...
```

Development uses an AI-assisted workflow: a builder agent proposes changes as pull requests, a panel of reviewer agents critiques them, and I set direction, review the discussion, and own the design decisions. See [AGENTS.md](AGENTS.md).
