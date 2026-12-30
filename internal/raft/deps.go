package raft

import (
	"context"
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
// An RPC must return when its ctx is cancelled. A leader keeps one
// AppendEntries outstanding per peer and cancels it an election timeout after
// it was sent (DECISIONS.md D043); a transport that ignores ctx keeps that
// peer from being sent anything until the call returns.
//
// The receiving node must not share memory with the sender's args: an
// in-process implementation has to deep-copy Entries (including each
// Command) and a snapshot's Data, otherwise leader and follower would alias
// the same slices.
type Transport interface {
	// RequestVote sends a RequestVote RPC to peer (§5.2).
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	// PreVote sends a PreVote RPC to peer (§9.6 of the dissertation).
	PreVote(ctx context.Context, peer string, args PreVoteArgs) (PreVoteReply, error)
	// AppendEntries sends an AppendEntries RPC to peer (§5.3).
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
	// InstallSnapshot sends an InstallSnapshot RPC to peer (§7).
	InstallSnapshot(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error)
}

// StateMachine is the deterministic service that Raft replicates, in this
// project the key-value store. Raft calls Apply once per committed entry,
// in log order, on every node (§5.3: "apply log[lastApplied] to state
// machine"), except for the entries a snapshot brings in through Restore.
// Snapshot and Restore let a node keep the state in place of the entries
// that produced it (§7). Raft never runs two of the three at once.
type StateMachine interface {
	// Apply executes the committed command at log index index. It must be
	// deterministic: every replica applies the same commands in the same
	// order and must end in the same state. The index lets the state
	// machine record how far it has applied, which snapshots (M5) need.
	// Apply must not retain or modify command after it returns.
	//
	// An empty command is a no-op that a leader appends to its log when it
	// wins an election (§8, DECISIONS.md D018) and for each ReadBarrier
	// (D021). Apply must treat it as "nothing to execute" and still count
	// its index as applied, so that the state machine's view of the log has
	// no gaps. Raft produces an empty command only for these; callers of
	// Propose should not propose one.
	Apply(index int, command []byte)
	// Snapshot returns the whole state that the entries applied so far
	// produced, in a form Restore reads back. The node calls it only between
	// two calls to Apply, on the goroutine that calls Apply.
	Snapshot() []byte
	// Restore replaces the state with the one a Snapshot returned, on this
	// node or another, so that the next Apply is for the entry after the
	// last one that snapshot covers. It changes nothing and returns an error
	// if data is not a snapshot. NewNode calls it before the node applies
	// anything, and a running node calls it when it installs a snapshot
	// from the leader. That call is made with the node's mutex held, so
	// Restore must not call back into the node, and an error from it panics
	// the node, whose log has been replaced by then (DECISIONS.md D029). It
	// must not retain data.
	Restore(data []byte) error
}

// Clock abstracts time so election and heartbeat timeouts can be driven
// deterministically in tests instead of with real sleeps.
//
// Timers are callbacks (AfterFunc) rather than channels: the node resets
// its election timer from inside RPC handlers, and a callback needs no
// goroutine of its own waiting on a channel. A test clock can run callbacks
// synchronously when the test advances time (see internal/fakeclock), so a
// test knows exactly which timeouts have fired. See DECISIONS.md D009.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// AfterFunc arranges for f to be called once d has elapsed, like
	// time.AfterFunc. Calling stop cancels the call if it has not started
	// and reports whether it did. f may still run after stop returns
	// false, so callers must be prepared for a late call.
	AfterFunc(d time.Duration, f func()) (stop func() bool)
}

// SystemClock is the Clock backed by the real wall clock, for production
// use.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

// AfterFunc calls f in its own goroutine after d, using time.AfterFunc.
func (SystemClock) AfterFunc(d time.Duration, f func()) (stop func() bool) {
	return time.AfterFunc(d, f).Stop
}
