package raft

import (
	"context"
	"errors"
)

// This file holds the apply loop and WaitApplied. The loop is what turns a
// committed log entry into a change of the state machine (Figure 2, All
// Servers: "If commitIndex > lastApplied: increment lastApplied, apply
// log[lastApplied] to state machine", §5.3); WaitApplied is how a caller
// that proposed a command learns that it happened. See DECISIONS.md D014.

var (
	// ErrEntryReplaced is returned by WaitApplied when the entry at the
	// index it waited for is not the one that was proposed: the proposing
	// leader was deposed and a later leader's entry took the index (§5.4.2).
	// The proposed command was not applied on this node, and will not be
	// on any node, because only a committed entry is ever applied and the
	// proposed one was overwritten before it committed.
	ErrEntryReplaced = errors.New("raft: entry was replaced by another leader's before it committed")
	// ErrStopped is returned by WaitApplied when the node is stopped
	// before the entry has been applied.
	ErrStopped = errors.New("raft: node stopped")
)

// notifyProgress wakes everything waiting on n.progress: the apply loop
// and WaitApplied. It must be called, with n.mu held, whenever commitIndex
// or lastApplied rises.
func (n *Node) notifyProgress() {
	close(n.progress)
	n.progress = make(chan struct{})
}

// setCommitIndex raises commitIndex to index and wakes the apply loop. The
// caller must hold n.mu and must have checked that index > commitIndex.
func (n *Node) setCommitIndex(index int) {
	n.commitIndex = index
	n.notifyProgress()
}

// applyLoop applies committed entries to the state machine, one at a time
// and in log order, until the node is stopped. Start runs it on its own
// goroutine, counted in applyWG.
//
// It is the only code that writes lastApplied, so there is no second
// applier to race with, and an index is applied exactly once. It calls
// StateMachine.Apply without holding n.mu: Apply may take as long as it
// likes, and the node keeps answering RPCs and replicating meanwhile. The
// entry cannot change under it, because a committed entry is never
// deleted (D011). lastApplied rises only after Apply returns, so
// Status.LastApplied and WaitApplied never claim an entry whose effects
// are not yet visible.
func (n *Node) applyLoop() {
	defer n.applyWG.Done()
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if n.lastApplied >= n.commitIndex {
			wake := n.progress
			n.mu.Unlock()
			select {
			case <-wake:
			case <-n.ctx.Done(): // Stop
				return
			}
			continue
		}
		index := n.lastApplied + 1
		// Slicing at index works because log[i] is the entry at index i
		// (DECISIONS.md D005), and index <= commitIndex <= lastLogIndex.
		command := n.log[index].Command
		n.mu.Unlock()

		n.sm.Apply(index, command)

		n.mu.Lock()
		n.lastApplied = index
		n.notifyProgress()
		n.logger.Debug("applied entry",
			"term", n.currentTerm, "role", n.role.String(), "index", index)
		n.mu.Unlock()
	}
}

// WaitApplied blocks until the entry that Propose placed at index with
// term has been applied to this node's state machine, and returns nil. It
// is how a caller learns that a proposed command committed and took
// effect, which Propose alone does not tell it (see Propose).
//
// Whatever entry is at index once index has been applied here is a
// committed one, and all committed entries are the same on every node
// (§5.4.3). So if its term is not term, the proposed entry was replaced by
// a later leader's before it committed, and WaitApplied returns
// ErrEntryReplaced: the command was not and never will be applied. This is
// definite, unlike a timeout.
//
// WaitApplied returns ctx.Err() if ctx ends first, and ErrStopped if the
// node is stopped first. In both cases the outcome is unknown: the entry
// may still commit later. A node that lost leadership cannot tell
// earlier than this, because its entry commits if the new leader has it.
//
// index and term are what Propose returned: it must have placed the entry
// at index in this node's log with term, or the answer is meaningless. A
// follower may also wait for an entry of a leader it knows. WaitApplied is
// safe for concurrent use.
func (n *Node) WaitApplied(ctx context.Context, index, term int) error {
	for {
		n.mu.Lock()
		if n.lastApplied >= index {
			same := n.termAt(index) == term
			n.mu.Unlock()
			if !same {
				return ErrEntryReplaced
			}
			return nil
		}
		if n.stopped {
			n.mu.Unlock()
			return ErrStopped
		}
		wake := n.progress
		n.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
