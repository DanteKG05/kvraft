# kvraft

A replicated, fault-tolerant key-value store built on the [Raft consensus algorithm](https://raft.github.io/raft.pdf), written in Go from scratch (no Raft library).

A cluster of 3–5 nodes elects a leader, replicates every write to a majority before acknowledging it, and keeps serving reads and writes as long as a majority of nodes is alive and connected. A leader that has heard from no majority for an election timeout steps down, so a network that fails in one direction only, such as one that loses every reply to the leader, ends with the others electing a leader that can commit ([D032](DECISIONS.md), [D041](DECISIONS.md)). A node that hears no leader asks its peers for pre-votes before it raises its term, so a node that is cut off, or that can send but not receive, does not depose a working leader ([D040](DECISIONS.md)).

## Status

✅ **Milestone 1 — leader election** is done. Nodes persist their term and vote, answer RequestVote, and elect a leader: a node that hears nothing for a randomized timeout becomes a candidate and wins with a majority of votes. The leader sends heartbeats (empty AppendEntries) to keep its followers from starting elections; if it is cut off, the majority elects a new leader in a higher term, and the old leader steps down, by itself after an election timeout without replies from a majority ([D041](DECISIONS.md)) or at once when it hears the higher term.

✅ **Milestone 2 — log replication** is done. The leader accepts commands (`Node.Propose`), sends each follower the entries it is missing, steps back through a diverged follower's log until the two agree, and commits an entry once a majority stores it, if the entry is from its own term (the Figure 8 rule). Followers check that the leader's entries follow on from a shared entry, delete a conflicting suffix, append what is new, and advance their commit index. Every node then applies committed entries to its state machine in log order, on a goroutine of its own. The store encodes puts and deletes as log commands and executes them in `Store.Apply`, which is its only writer. `PUT` and `DELETE` go through the log: the handler proposes the command to the leader and answers `204` once the command has been committed and applied, a follower answers `307` with the leader's address, and a write that cannot commit in time answers `504`. The binary runs a single-node Raft cluster; a test runs three nodes, with an HTTP server each, over an in-memory network.

✅ **Milestone 3 — persistence** is done. Each node saves its term, vote and log before it acts on them, and `-data-dir` keeps them in checksummed files, so a restarted process resumes where it stopped. Cluster tests replace followers and leaders with new nodes over the same storage, in memory and on disk, and check that no term gets two leaders and no committed entry changes. They stop nodes between steps, and further tests kill a node in the middle of a write to its log or state file and restart it over the torn files ([D044](DECISIONS.md)).

✅ **Milestone 4 — linearizable client API** is done. Reads are linearizable: before the leader answers a `GET` from its store, it commits and applies a no-op entry through the log, which a deposed leader cannot do, and a follower answers `307` as it does for writes ([D021](DECISIONS.md)). The store applies a client request at most once: a command can carry a client ID and a request ID, and a repeat of one already applied changes nothing ([D020](DECISIONS.md)). `PUT` and `DELETE` take those IDs as headers, so a write retried after a `504` changes the store once ([D022](DECISIONS.md), [usage](#retrying-a-write-safely)); without the headers a retry is still a new command. Expiring old client sessions (#67) and a canonical command encoding (#68) remain as follow-ups.

✅ **Milestone 5 — snapshots** is done. With `-snapshot-threshold` (or `raft.Config.SnapshotThreshold`) each node saves a snapshot of its store every so many log entries, discards the entries it covers, and restarts from it. A node keeps the last `-snapshot-threshold` entries behind its latest snapshot and discards the rest, so a log stays bounded whatever its peers do ([D030](DECISIONS.md)). A leader sends its snapshot to a follower that needs entries it has discarded (InstallSnapshot, [D029](DECISIONS.md), [D030](DECISIONS.md)), and AppendEntries carries on from there. Follow-up issues remain: [#89](https://github.com/DanteKG05/kvraft/issues/89) (a node applying a long backlog snapshots and rewrites its log every threshold), small cleanups from the reviews, and, for a multi-process transport, a timeout on the InstallSnapshot RPC ([#14](https://github.com/DanteKG05/kvraft/issues/14)). M7's benchmarks should measure how long installing a large snapshot stalls a follower.

See the [roadmap](#roadmap) and the open issues for what's next.

## Quick start

```bash
go run ./cmd/kvraft -addr :8080

# in another terminal. For the first 150-300ms, until the node has
# elected itself, requests on /kv/ answer 503.
curl -X PUT localhost:8080/kv/greeting -d 'hello'
curl localhost:8080/kv/greeting          # hello
curl -X DELETE localhost:8080/kv/greeting

curl localhost:8080/status
# {"id":"n1","role":"leader","term":1,"voted_for":"n1","leader_id":"n1","commit_index":4,...}
```

`commit_index` is 1 right after the election because a new leader appends a no-op entry of its own term, which a single node commits at once (§8, [D018](DECISIONS.md)). Every write and every `GET` then adds one entry ([D021](DECISIONS.md)), so after the three requests above it is 4.

`-id` sets the node's Raft ID (default `n1`).

`-data-dir <dir>` keeps the node's term, vote and log in that directory (created if missing; its parent should already exist), so a restarted node resumes from them: it comes back as a follower in the same term with the same log and is elected again at its first timeout. Without it the node keeps everything in memory and a restart starts from nothing.

```bash
go run ./cmd/kvraft -addr :8080 -data-dir ./data
```

`-snapshot-threshold <n>` saves a snapshot of the key-value map to the data directory every `n` log entries and compacts the log behind it (default 0: never). Without `-data-dir` the snapshot is kept in memory, which still bounds the log. A node whose log has been compacted cannot be opened by a build from before compaction.

```bash
go run ./cmd/kvraft -addr :8080 -data-dir ./data -snapshot-threshold 10000
```

A restart loads the snapshot, if there is one, and rebuilds the rest of the map by applying the log after it (all of the log without one). Those entries are committed again once a leader of the new term has committed its no-op ([D018](DECISIONS.md), [D019](DECISIONS.md)), and a `GET` waits for them to be applied ([D021](DECISIONS.md)), so the first read the restarted node serves already sees the earlier keys.

### Retrying a write safely

A `504` does not say whether the write was applied. To retry without applying it twice, send a client ID and a request ID on `PUT` and `DELETE`, and repeat the same two values on the retry:

```bash
curl -X PUT localhost:8080/kv/greeting -d 'hello' \
     -H 'Kvraft-Client-ID: client-7f3a' -H 'Kvraft-Request-ID: 1'
# 504? send the identical request again: it is applied once
curl -X PUT localhost:8080/kv/greeting -d 'hello' \
     -H 'Kvraft-Client-ID: client-7f3a' -H 'Kvraft-Request-ID: 1'
```

Send both headers or neither (one alone is a `400`). The client ID is 1 to 128 visible ASCII characters; the request ID is a decimal number from 1 to 2^64-1. `GET` ignores them. The rules for a client ([D020](DECISIONS.md)):

- Keep one request outstanding per client ID. A client that wants several writes in flight uses several client IDs.
- Number requests with increasing IDs (gaps are fine) and reuse an ID only to retry that same request, until you have an answer or give the request up for good. The store skips any request whose ID is not higher than the last one it applied for that client, and still answers `204`.
- After a client restarts, use a new client ID or a counter that survives the restart; counting from 1 again under the old ID would have its writes skipped.

If a write is redirected (`307`), a client must repeat it with the same body and both headers; Go's `net/http` and `curl -L` do. The server keeps every client ID it has seen for good until [#67](https://github.com/DanteKG05/kvraft/issues/67) expires sessions, so use a small, stable set of client IDs rather than a fresh one for every request.

A `204` on a retry means the request is applied, not that the value is current: if another client wrote the key in between, it keeps that client's value.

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
| `internal/store` | Deterministic in-memory state machine (the thing being replicated), changed only by applying committed commands, the encoding of its put/delete commands, the per-client session table that skips repeated requests, and `Snapshot`/`Restore` ([D023](DECISIONS.md)) |
| `internal/raft` | Leader election (with Pre-Vote, [D040](DECISIONS.md)), log replication, persistence, snapshots *(leader election, log replication, applying committed entries, persistence, taking snapshots and compacting the log, and sending and receiving InstallSnapshot are done; the `Persister` stores the log as well as the term and vote, and restarted nodes restore all three; the file-backed persister keeps term and vote in one file and the log in a checksummed file of its own, appended to and rewritten only by compaction, and `-data-dir` gives the binary one; a snapshot goes in a third file ([D025](DECISIONS.md)), and compaction discards a prefix of the log ([D026](DECISIONS.md), [D027](DECISIONS.md), [D030](DECISIONS.md)))* |
| `internal/transport` | RPC between nodes: an in-memory network for tests that can partition nodes, cut one direction of a link, drop, delay and duplicate messages, and remove a node to stand for a crash *(a multi-process transport is planned)* |
| `internal/fakeclock` | Manually advanced clock, so tests fire election timeouts one at a time instead of sleeping |
| `internal/linearize` | Decides whether a recorded history of puts, deletes and gets is linearizable, and if not, returns one key's operations up to the first answer that cannot be explained ([D035](DECISIONS.md)) *(fed by the randomized fault schedules ([D037](DECISIONS.md)), whose writes are retried under one client and request ID ([D042](DECISIONS.md)), and by a `cmd/kvraft` test with HTTP clients ([D038](DECISIONS.md)))* |
| `cmd/kvraft` | Node binary + client-facing HTTP API (`/kv/{key}`, `/status`): writes are proposed to the leader's log and answered once applied; reads are answered after a no-op has gone through the log |

Design choices and the reasoning behind them are recorded in [DECISIONS.md](DECISIONS.md).

## Roadmap

- [x] M0 — Single-node store + HTTP API + CI
- [x] M1 — Raft leader election (terms, RequestVote, randomized timeouts, heartbeats)
- [x] M2 — Log replication (AppendEntries, commit index, apply loop)
- [x] M3 — Persistence (write-ahead log, crash recovery)
- [x] M4 — Linearizable client API (leader redirect, dedup by client/request ID)
- [x] M5 — Snapshots and log compaction
- [ ] M6 — Fault-injection test harness (partitions, crashes, message loss)
- [ ] M7 — Benchmarks, metrics, Docker Compose cluster

## Development

```bash
go test -race ./...
```

Development uses an AI-assisted workflow: a builder agent proposes changes as pull requests, a panel of reviewer agents critiques them, and I set direction, review the discussion, and own the design decisions. See [AGENTS.md](AGENTS.md).
