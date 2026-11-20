package raft

import (
	"context"
	"sync"
	"time"
)

// Transport sends RPCs to other nodes in the cluster. Implementations live
// outside this package (an in-memory, partitionable one for tests and a
// network one for real clusters).
//
// An error means the RPC did not complete (peer unreachable, message
// dropped, ctx cancelled); it says nothing about whether the peer granted a
// vote or accepted entries. Raft tolerates lost RPCs by retrying (§5.1).
//
// The receiving node must not share memory with the sender's args: an
// in-process implementation has to deep-copy Entries (including each
// Command), otherwise leader and follower would alias the same log slices.
type Transport interface {
	// RequestVote sends a RequestVote RPC to peer (§5.2).
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	// AppendEntries sends an AppendEntries RPC to peer (§5.3).
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// StateMachine is the deterministic service that Raft replicates, in this
// project the key-value store. Raft calls Apply once per committed entry,
// in log order, on every node (§5.3: "apply log[lastApplied] to state
// machine").
type StateMachine interface {
	// Apply executes the committed command at log index index. It must be
	// deterministic: every replica applies the same commands in the same
	// order and must end in the same state. The index lets the state
	// machine record how far it has applied, which snapshots (M5) and
	// client request deduplication (M4) need. Apply must not retain or
	// modify command after it returns.
	Apply(index int, command []byte)
}

// Clock abstracts time so election and heartbeat timeouts can be driven
// deterministically in tests instead of with real sleeps.
//
// This is the minimal shape needed to inject time. The election timer
// (#4) has to be reset on every valid heartbeat, so #4 is expected to
// replace After with a resettable timer (NewTimer returning a Timer with
// C, Stop and Reset) that a fake clock can track; see DECISIONS.md D004.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// After returns a channel that receives the time once d has elapsed,
	// like time.After.
	After(d time.Duration) <-chan time.Time
}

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

// SystemClock is the Clock backed by the real wall clock, for production
// use.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

// After returns time.After(d).
func (SystemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
