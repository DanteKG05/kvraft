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
