package raft

// This file holds when a node takes a snapshot and compacts its log (§7).
// Every node does so on its own, leader or follower, as the paper has it. See
// DECISIONS.md D027.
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
// entries through snapshotIndex that every node has stored: the snapshot just
// saved covers them, and no peer will need them from this node even if it
// leads later (§7, D027). While a peer is down or behind, the entries it
// lacks stay, until a later snapshot. The caller must hold n.mu.
func (n *Node) compactLog(snapshotIndex int) {
	index := min(snapshotIndex, n.storedOnAll)
	if index <= n.baseIndex {
		// Usually a peer that is down or far behind.
		n.logger.Info("saved a snapshot but kept the log: a node may still need the entries",
			"term", n.currentTerm, "role", n.role.String(), "snapshot_index", snapshotIndex,
			"stored_on_all", n.storedOnAll, "base_index", n.baseIndex)
		return
	}
	// Under n.mu, so that the two logs change together: see D016.
	if err := n.persister.CompactLog(index); err != nil {
		n.logger.Error("could not compact the log",
			"term", n.currentTerm, "role", n.role.String(), "index", index, "err", err)
		return
	}
	n.discardLogPrefix(index)
	// A peer that refused requests can have a nextIndex at or below the new
	// base, from where nothing could be sent to it, not even a heartbeat. It
	// has the entry at the base, so send from the one after.
	if n.role == Leader {
		for _, p := range n.peers {
			n.nextIndex[p] = max(n.nextIndex[p], n.baseIndex+1)
		}
	}
	n.logger.Info("compacted the log",
		"term", n.currentTerm, "role", n.role.String(), "base_index", index, "snapshot_index", snapshotIndex)
}
