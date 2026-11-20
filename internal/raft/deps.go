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

// SystemClock is the Clock backed by the real wall clock, for production
// use.
type SystemClock struct{}

// Now returns time.Now().
func (SystemClock) Now() time.Time { return time.Now() }

// After returns time.After(d).
func (SystemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
