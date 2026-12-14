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
	// ErrEntryCompacted is returned by WaitApplied when the node cannot tell
	// whether the entry at that index is the proposed one: it had been
	// discarded before the node was built, or a snapshot from a later leader
	// covered the index before the node learned what was committed there.
	// Like a timeout, it leaves the outcome unknown (DECISIONS.md D027,
	// D029).
	ErrEntryCompacted = errors.New("raft: entry was compacted before its outcome could be checked")
	// ErrStopped is returned by WaitApplied when the node is stopped
	// before the entry has been applied.
	ErrStopped = errors.New("raft: node stopped")
)

// notifyProgress wakes everything waiting on n.progress: the apply loop
// and WaitApplied. It must be called, with n.mu held, whenever commitIndex
// or lastApplied rises, and by Stop.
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
// It is the only caller of StateMachine.Apply, so an index is applied at
// most once; the entries a received snapshot covers are not applied at all,
// their effect arrives through Restore (installsnapshot.go). lastApplied
// rises only after the state holds the entry, so Status.LastApplied and
// WaitApplied never claim an entry whose effects are not yet visible.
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
			<-wake // Stop also closes it, and the check above then returns
			continue
		}
		n.mu.Unlock()
		n.applyNext()
	}
}

// applyNext applies the entry after lastApplied, if it is committed, and
// takes a snapshot if one is due. It holds smMu throughout, so no snapshot
// is installed between choosing the entry and applying it, and the state
// that is saved is that of exactly the entry's index. It calls
// StateMachine.Apply without holding n.mu: Apply may take as long as it
// likes, and the node keeps answering RPCs and replicating meanwhile
// (except InstallSnapshot, which waits). The entry cannot change under it,
// because a committed entry is never deleted (D011).
func (n *Node) applyNext() {
	n.smMu.Lock()
	defer n.smMu.Unlock()

	n.mu.Lock()
	// An installation may have moved lastApplied since the loop looked.
	if n.stopped || n.lastApplied >= n.commitIndex {
		n.mu.Unlock()
		return
	}
	index := n.lastApplied + 1
	// index <= commitIndex <= lastLogIndex, and index > lastApplied >=
	// baseIndex, so the entry is in the log.
	command := n.commandAt(index)
	n.mu.Unlock()

	n.sm.Apply(index, command)

	n.mu.Lock()
	n.lastApplied = index
	n.notifyProgress()
	term, role := n.currentTerm, n.role
	n.mu.Unlock()
	n.logger.Debug("applied entry", "term", term, "role", role.String(), "index", index)
	n.maybeSnapshot(index)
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
// node is stopped first (Stop wakes a waiter that is already blocked). In
// both cases the outcome is unknown: the entry may still commit later. A
// deposed leader cannot know sooner whether its entry survives, since it
// commits if the new leader happens to have it. It returns
// ErrEntryCompacted if it does not know the term of the entry that was
// committed at index (see the error); the outcome is unknown then too.
//
// index and term must be what Propose returned on this node (so index is
// at least 1). WaitApplied is safe for concurrent use.
func (n *Node) WaitApplied(ctx context.Context, index, term int) error {
	for {
		n.mu.Lock()
		if n.lastApplied >= index {
			t, known := n.committedTermAt(index)
			n.mu.Unlock()
			if !known {
				return ErrEntryCompacted
			}
			if t != term {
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
