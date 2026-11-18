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
