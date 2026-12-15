package raft

// This file holds when a node takes a snapshot and compacts its log (§7).
// Every node does so on its own, leader or follower, as the paper has it. See
// DECISIONS.md D027 and D030.
//
// The order is what makes it safe: the snapshot is saved first, and only then
// are entries it covers discarded, so a crash in between leaves a snapshot
// that overlaps the log, which NewNode accepts. Snapshots are also received
// from a leader (installsnapshot.go). Both are saved with smMu held, so one
// at a time, and neither replaces a newer one with an older one.

// maybeSnapshot saves a snapshot of the state machine and compacts the log if
// snapshotThreshold entries have been applied since the last attempt. index
// is the entry the apply loop has just applied, so the state machine holds
// exactly the entries through it. A failure is logged and the next attempt is
// another snapshotThreshold entries later, rather than after every entry
// while the disk is failing. The log stays whole, except that a
// FilePersister which cannot tell whether a compaction is durable refuses
// every later write (D026).
//
// It must be called with smMu held and without n.mu: encoding and saving the
// state take time in proportion to its size, and the node keeps answering
// RPCs meanwhile.
func (n *Node) maybeSnapshot(index int) {
	n.mu.Lock()
	if n.snapshotThreshold == 0 || index-n.lastSnapshot < n.snapshotThreshold {
		n.mu.Unlock()
		return
	}
	n.lastSnapshot = index
	// index is lastApplied, which is at least baseIndex, so the term is held.
	snap := Snapshot{LastIncludedIndex: index, LastIncludedTerm: n.mustTermAt(index)}
	n.mu.Unlock()

	// smMu is held, so the state cannot change under Snapshot.
	snap.Data = n.sm.Snapshot()
	err := n.persister.SaveSnapshot(snap)

	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil {
		n.logger.Error("could not save snapshot",
			"term", n.currentTerm, "role", n.role.String(), "index", index, "err", err)
		return
	}
	n.compactLog(index)
}

// compactLog discards, from the Persister's log and then from the node's, the
// entries the snapshot just saved covers, except the last snapshotThreshold of
// them (§7, D030). The entries kept let a leader bring a peer that is a little
// behind up to date with AppendEntries instead of sending the whole state; a
// peer that needs older ones is sent the snapshot (sendsnapshot.go). The caller
// must hold n.mu.
func (n *Node) compactLog(snapshotIndex int) {
	index := snapshotIndex - n.snapshotThreshold
	if index <= n.baseIndex {
		return // the first snapshots, or a log that is already compacted this far
	}
	// Under n.mu, so that the two logs change together: see D016.
	if err := n.persister.CompactLog(index); err != nil {
		n.logger.Error("could not compact the log",
			"term", n.currentTerm, "role", n.role.String(), "index", index, "err", err)
		return
	}
	n.discardLogPrefix(index)
	// A leader's peer whose nextIndex is now at or below the base is sent the
	// snapshot by its next request (sendAppendEntriesTo).
	n.logger.Info("compacted the log",
		"term", n.currentTerm, "role", n.role.String(), "base_index", index, "snapshot_index", snapshotIndex)
}
