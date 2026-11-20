package raft

import "sync"

// This file holds the Persister dependency and its in-memory
// implementation. M3 adds the durable implementation and log persistence
// here (DECISIONS.md D008).

// PersistentState is the part of Figure 2's "persistent state on all
// servers" that is a small, fixed-size record: currentTerm and votedFor.
// Both must reach stable storage before the node answers an RPC, otherwise
// a node that crashes and restarts could vote twice in the same term
// (§5.2: "each server will vote for at most one candidate in a given term").
//
// The third piece of persistent state, the log, is not here. It grows
// entry by entry and is truncated on conflicts, so M3 will persist it
// incrementally rather than rewriting it with every term or vote change;
// see DECISIONS.md D008.
type PersistentState struct {
	// CurrentTerm is the node's currentTerm.
	CurrentTerm int
	// VotedFor is the node's votedFor in CurrentTerm, or "" if it has not
	// voted.
	VotedFor string
}

// Persister keeps a node's PersistentState on stable storage, so that a
// restarted node resumes from the term and vote it last saved.
//
// A Node calls SaveState with its mutex held, before it replies to the RPC
// that changed the state, and only changes its in-memory state if
// SaveState succeeded. Implementations must therefore be quick and must
// not call back into the Node.
type Persister interface {
	// SaveState replaces the stored state with s. When SaveState returns
	// nil, s must survive a crash of the process (for an on-disk
	// implementation: written and synced).
	SaveState(s PersistentState) error
	// LoadState returns the most recently saved state, or the zero
	// PersistentState (term 0, no vote) if nothing has been saved yet.
	LoadState() (PersistentState, error)
}

// MemoryPersister is a Persister that keeps the state in memory. It does
// not survive a process crash, so it is only for tests and for simulated
// restarts within one process (build a new Node with the same
// MemoryPersister). A durable implementation arrives with M3.
//
// The zero value is ready to use. A MemoryPersister is safe for concurrent
// use.
type MemoryPersister struct {
	mu    sync.Mutex
	state PersistentState
}

// SaveState stores s. It never fails.
func (p *MemoryPersister) SaveState(s PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = s
	return nil
}

// LoadState returns the last state passed to SaveState, or the zero
// PersistentState if SaveState has not been called.
func (p *MemoryPersister) LoadState() (PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, nil
}
