package raft

import (
	"context"
	"errors"
)

// This file holds the read barrier, which is how a read served from the
// state machine is made linearizable (§8, DECISIONS.md D021).

// ErrNotLeader is returned by ReadBarrier when the node did not accept the
// barrier's entry: it is not the running leader, or it could not save the
// entry (the cases in which Propose returns ok false).
var ErrNotLeader = errors.New("raft: node is not accepting entries as leader")

// ReadBarrier returns nil once a read of this node's state machine is
// current: the state machine then reflects every command that was
// committed, anywhere in the cluster, before ReadBarrier was called. The
// caller reads after it returns.
//
// It proposes an empty command (the no-op of D018) and waits for that entry
// to be applied here. Only a leader that a majority still follows can
// commit it, so a deposed leader that does not know it yet cannot pass.
// The entry is of the leader's current term, so committing it also commits
// everything before it (§5.4.2): a newly elected leader needs no separate
// check that it has committed an entry of its term.
//
// Any error means the state machine must not be treated as current.
// ReadBarrier returns ErrNotLeader if the node did not take the entry,
// ErrEntryReplaced if another leader's entry took its place,
// ErrEntryCompacted if a later leader's snapshot covered the entry before the
// node learned what was committed there, ctx.Err() if ctx ends first and
// ErrStopped if the node is stopped first (see WaitApplied). It is safe for
// concurrent use.
func (n *Node) ReadBarrier(ctx context.Context) error {
	index, term, ok := n.Propose(nil)
	if !ok {
		return ErrNotLeader
	}
	return n.WaitApplied(ctx, index, term)
}
