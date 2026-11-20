# Design decisions

Short, append-only log of design choices. Each entry: context, decision, alternatives considered, consequences. Newest at the bottom. Reference the PR that made the decision.

---

## D001 — Implement Raft from scratch, no library

**Context:** The project exists to demonstrate understanding of distributed consensus.
**Decision:** Implement Raft directly from the paper (Ongaro & Ousterhout, 2014). No `hashicorp/raft` or `etcd/raft`.
**Alternatives:** Wrap an existing library and focus on the KV layer — faster, but hides the interesting part.
**Consequences:** Correctness depends on our own tests; a fault-injection harness (M6) is mandatory, not optional.

## D002 — Standard library first

**Context:** Fewer dependencies make the code easier to read and explain.
**Decision:** Prefer the Go standard library (`net/http`, `net/rpc` or `encoding/gob`, `log/slog`). Add a dependency only with a written justification here.
**Consequences:** Some boilerplate; easier to reason about.

## D003 — State machine is a plain in-memory map

**Context:** Raft replicates a log of commands applied to a deterministic state machine.
**Decision:** `internal/store` is a mutex-guarded `map[string]string`. Durability comes from the Raft log + snapshots, not from the store.
**Consequences:** Store stays trivial; all persistence complexity lives in `internal/raft`.

## D004 — Raft declares the interfaces it depends on

**Context:** A Raft node needs to send RPCs to peers, apply committed commands, and measure timeouts. Issue #2 originally placed the `Transport` interface in `internal/transport`. But a transport must carry `raft.RequestVoteArgs` etc., so `internal/transport` imports `internal/raft`; if `raft.Node` also held a `transport.Transport`, the two packages would import each other, which Go forbids.
**Decision:** `internal/raft` declares `Transport`, `StateMachine`, and `Clock` next to the code that consumes them (Go's "accept interfaces where they are used"). `internal/transport` implements `raft.Transport`; `internal/store` will implement `raft.StateMachine` (#8). `raft.SystemClock` is the production `Clock`; tests inject fakes. (PR for #1)
**Alternatives:** Move the RPC message types into a shared `internal/raftpb`-style package that both import — avoids the cycle but splits Figure 2 across two packages for no other benefit yet. Have Raft emit committed entries on a channel instead of calling a `StateMachine` (the MIT 6.824 style) — reasonable, but the issue specifies the store as a constructor dependency and a direct call is easier to trace.
**Consequences:** Dependencies point one way: `transport → raft`, `store` is independent of `raft`, and `cmd/kvraft` wires them together. Fakes for tests are trivial to write. The interfaces are intentionally minimal and expected to grow with the milestones that need them: `StateMachine.Apply` already takes the entry's log index (for M4 deduplication and M5 snapshots), and `Clock.After` is expected to become a resettable timer when the election timer lands (#4).

## D005 — Log representation: 1-indexed with a sentinel, `int` indices, opaque commands

**Context:** Figure 2 numbers log entries from 1 and uses index 0 to mean "before the first entry" (e.g. `prevLogIndex = 0`).
**Decision:** `Node.log[0]` is a sentinel entry with term 0 that is never applied, so `log[i]` is the entry at index `i`, the last index is `len(log)-1`, and the AppendEntries consistency check needs no special case for an empty prefix. Terms and indices are `int`, as in the paper. `LogEntry.Command` is `[]byte`: Raft replicates commands without interpreting them; the KV layer encodes and decodes them. (PR for #1)
**Alternatives:** A 0-indexed slice with `index-1` arithmetic everywhere (classic off-by-one source); `uint64` indices (subtracting 1 from 0 wraps silently instead of going negative); `Command any` (needs gob type registration and invites non-deterministic values).
**Consequences:** Snapshots (M5) will discard a log prefix, so the sentinel then becomes "last included index/term" and an offset is added to index lookups; the change is confined to the few helpers that map indices to slice positions (`lastLogIndex`, `lastLogTerm`, and the entry lookups added in M2).

## D006 — In-memory transport: synchronous delivery, fail-fast faults, seeded randomness

**Context:** Election and replication tests (M1, M2) and the fault-injection harness (M6) need a whole cluster in one process, with a network that can be partitioned, lose messages, and delay them, reproducibly. The sending side is `raft.Transport` (D004); the receiving side needs an interface too.
**Decision:** `internal/transport` declares `Handler` (`HandleRequestVote`, `HandleAppendEntries`), the receiving side it consumes; `raft.Node` will satisfy it when #3 and #6 add the receiver rules, so those PRs should use these method names. `transport.Network` delivers an RPC by calling the receiver's handler on the sender's goroutine. Partitions are undirected and accumulate until `Heal`. Requests and replies are each lost with the configured probability; a lost reply is lost *after* the receiver handled the request, which is how a node can grant a vote the candidate never hears about. Faults return `ErrUnreachable` / `ErrDropped` immediately instead of blocking until the caller's context expires. Drops and delays come from a `math/rand/v2` PCG generator seeded in `NewNetwork`. (PR for #2)
**Alternatives:** A goroutine and channel per node (the MIT 6.824 `labrpc` style) — closer to a real network, but adds goroutines and shutdown logic that tests then have to manage, for no extra fault coverage. Making dropped RPCs block until the caller's deadline, as a real lost packet would — more realistic, but every lossy test would then spend wall-clock time on timeouts; Raft's own timers already decide when to retry. Directed (one-way) partitions — useful for some M6 scenarios, but undirected cuts cover the M1/M2 tests and can be extended later.
**Consequences:** Because `transport` imports `raft`, multi-node tests that use `Network` must live outside package `raft` (an external `raft_test` package, or a dedicated test package). Senders must not hold a lock the receiver's handler needs across an RPC. Faults are reproducible for RPCs sent sequentially; concurrent senders (a candidate's parallel RequestVotes, a leader's parallel AppendEntries) draw from the shared generator in scheduling order, so for them the seed fixes fault rates, not which RPC gets which fault. If M6 needs exact replay of concurrent runs, one generator per link, each derived from the seed, would remove the dependence on goroutine scheduling across links. Only the receiver of an RPC must be registered; an endpoint with no handler can send and gets its reply. Delays wait in real time (`SetMaxDelay`); if M6 needs delays driven by a fake clock, `Network` can take a `raft.Clock` once #4 settles its shape.

## D007 — `raft.NewNode` takes a `Config` struct

**Context:** `NewNode(id, peers, transport, sm, clock)` was about to grow a `Persister` (#3), injectable randomness (#4) and a `*slog.Logger` (AGENTS.md). Positional arguments of which several are interfaces are easy to misorder at call sites, and every new dependency would change every caller. (Issue #10, raised in the PR #9 review.)
**Decision:** `NewNode(cfg Config) (*Node, error)`. `Config` has exported, documented fields; required ones (`ID`, `Transport`, `StateMachine`) are validated as before, and optional ones get their default when left zero, in one unexported helper (`Config.withDefaults`) that `NewNode` calls: `Clock` → `SystemClock{}`, `Logger` → `slog.Default()`. `NewNode` attaches a `node` attribute to the logger so every line the node logs is attributable. Later dependencies are added as new `Config` fields, each with its required/default rule documented on the field. (PR for #10)
**Alternatives:** Functional options (`NewNode(id, peers, WithClock(c), ...)`) — flexible, but spreads defaults across many small functions and is harder to read at a glance than one struct literal. Keep positional arguments and add a `NewNodeWithX` per new dependency — multiplies constructors. Store the whole `Config` on `Node` — tempting, but then `Node` has two copies of its identity and peers; copying fields out keeps `Node`'s state the Figure 2 list plus its dependencies.
**Consequences:** `Clock` is no longer required; tests that want deterministic time must set it explicitly, and leaving it nil in a test silently uses the wall clock. Zero-value defaults only work for fields whose zero value means "not set"; a future field where zero is a meaningful choice (e.g. a timeout of 0) needs an explicit sentinel or a pointer, documented on the field.

## D008 — Term and vote are persisted as one record, before replying, through a required `Persister`

**Context:** Figure 2 says currentTerm, votedFor and log[] must be on stable storage before a server responds to an RPC. The RequestVote receiver (#3) is the first code that changes currentTerm and votedFor, so it needs somewhere to save them. Durable storage and the log's write-ahead log are M3.
**Decision:** `internal/raft` declares `Persister` (as with D004, next to its consumer) with `SaveState(PersistentState) error` and `LoadState() (PersistentState, error)`, where `PersistentState` is `{CurrentTerm, VotedFor}`. `MemoryPersister` is the only implementation for now. `Config.Persister` is **required** (no default, unlike `Clock` and `Logger` in D007). `NewNode` loads the saved term and vote, so a node rebuilt over the same `Persister` resumes them. The node changes its in-memory term and vote only after `SaveState` succeeds (`Node.setTermAndVote`); if the save fails it changes nothing, not even its role, and denies the vote, which to the candidate looks like a lost RPC. Saves happen with the node's mutex held, and only when the term or vote actually changes. (PR for #3)
**Alternatives:** Default a nil `Persister` to `MemoryPersister`, like `Clock` — convenient, but a production node built without one would silently lose its vote on a crash and could vote twice in a term, which breaks election safety (§5.2); a required field makes that an explicit choice. One `Save` of all persistent state including the log, as in MIT 6.824's `persister.Save(raftstate, snapshot)` — simple, but rewrites the whole log on every term or vote change and on every appended entry; M3 will instead extend `Persister` with incremental log methods (append, truncate a suffix) next to `SaveState`. Panic on a failed save, as etcd/raft does — keeps the node from running with storage it can't trust, but turns a disk error inside an RPC handler into a process crash before M3 has decided how storage errors should surface. Persist outside the mutex — avoids holding the lock during I/O, but then two concurrent requests could save in one order and update memory in the other.
**Consequences:** In-memory currentTerm and votedFor always equal the last successfully saved `PersistentState`, which tests check after every RequestVote. Every caller of `NewNode` must pass a `Persister`; tests use `&raft.MemoryPersister{}`. Holding the mutex during `SaveState` means a slow disk stalls the node's other handlers; that is acceptable for the in-memory implementation and should be measured when M3 adds a real one. Code that later changes term or vote (the candidate in #4, the AppendEntries receiver in #6) must go through `setTermAndVote` so the invariant holds.
