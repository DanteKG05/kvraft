package raft

import "fmt"

// This file holds the follower side of InstallSnapshot (§7, Figure 13): how a
// node takes a snapshot from the leader in place of log entries the leader has
// discarded. The leader side is in sendsnapshot.go. See DECISIONS.md D029.
//
// A request is answered in one of two ways. If the node already has what the
// snapshot covers, it keeps its log and state, and at most learns that those
// entries are committed. Otherwise it installs the snapshot, in this order:
// save it, replace the log in the Persister and then in memory, restore the
// state machine. A crash after the save leaves what NewNode already knows how
// to finish (D028).

// HandleInstallSnapshot runs the InstallSnapshot receiver rules and returns
// the reply to send back to the leader.
//
//   - Receiver rule 1: reply false if args.Term < currentTerm (§5.1). The
//     rules for a leader's RPC are those of AppendEntries (acceptLeader), so
//     a newer term is saved before anything else is.
//   - A snapshot that ends at or below commitIndex covers only entries the
//     node has: nothing changes, and the node never moves backwards, however
//     late or often the request arrives.
//   - Receiver rule 6: if the log has the snapshot's last entry, the log
//     through it matches the leader's (§5.3), so it is committed. The log is
//     kept, with the entries after it, and the apply loop applies up to it.
//   - Receiver rules 5, 7 and 8: otherwise the snapshot is saved, the whole
//     log is discarded and the state machine is restored from the snapshot.
//     Success is true only if the save and the log change succeeded.
//
// Installing waits for an Apply or a snapshot in progress to finish, and then
// holds the node's mutex until it is done, so the node answers no other RPC
// meanwhile. The election timer is re-armed afterwards.
//
// If the state machine refuses the snapshot, HandleInstallSnapshot panics. By
// then the log is gone from under the state machine, so the node cannot go
// on; a restarted node tries the saved snapshot again, and succeeds if its
// build can read it.
//
// Malformed requests are rejected without any state change: an unknown
// leader, a Term below 1, a snapshot whose last included index or term is
// below 1, or whose term is above args.Term.
//
// A stopped node installs nothing. HandleInstallSnapshot is safe for
// concurrent use, and is the method transport.Handler expects (D006).
func (n *Node) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	if reply, done := n.answerWithoutInstalling(args); done {
		return reply
	}
	return n.installSnapshot(args)
}

// answerWithoutInstalling does the part of a request that leaves the state
// machine alone, without waiting for it. done is false if the snapshot has to
// be installed; the leader's term is then saved and the election timer reset.
// That reset buys one election timeout of waiting for smMu. If smMu is held
// longer and nothing else is heard from the leader, the node starts an
// election, and installSnapshot then refuses the request on its term.
func (n *Node) answerWithoutInstalling(args InstallSnapshotArgs) (reply InstallSnapshotReply, done bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if reason := n.malformedInstallSnapshot(args); reason != "" {
		n.logger.Warn("rejecting malformed InstallSnapshot",
			"term", n.currentTerm, "role", n.role.String(), "reason", reason,
			"leader", args.LeaderID, "args_term", args.Term)
		return InstallSnapshotReply{Term: n.currentTerm}, true
	}
	if !n.acceptLeader("InstallSnapshot", args.LeaderID, args.Term) {
		return InstallSnapshotReply{Term: n.currentTerm}, true
	}
	return n.answerFromLog(args.Snapshot)
}

// answerFromLog answers for a snapshot from the current leader if the node
// already has the entries it covers. done is false if it does not. The caller
// must hold n.mu.
func (n *Node) answerFromLog(snap Snapshot) (reply InstallSnapshotReply, done bool) {
	index, term := snap.LastIncludedIndex, snap.LastIncludedTerm
	if index <= n.commitIndex {
		// Committed entries are the same on every node (§5.4.3), so another
		// term here means a bug, as for AppendEntries (D011).
		if t, ok := n.committedTermAt(index); ok && t != term {
			n.logger.Error("rejecting InstallSnapshot: it conflicts with a committed entry",
				"term", n.currentTerm, "role", n.role.String(),
				"snapshot_index", index, "snapshot_term", term, "committed_term", t)
			return InstallSnapshotReply{Term: n.currentTerm}, true
		}
		return InstallSnapshotReply{Term: n.currentTerm, Success: true}, true
	}
	if t, ok := n.termAt(index); ok && t == term {
		// The entry is the leader's, so by Log Matching everything before it
		// is too, and a snapshot covers only committed entries.
		n.setCommitIndex(index)
		return InstallSnapshotReply{Term: n.currentTerm, Success: true}, true
	}
	return InstallSnapshotReply{}, false
}

// installSnapshot replaces the log and the state machine's state with the
// snapshot of a request that answerWithoutInstalling accepted.
func (n *Node) installSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	n.smMu.Lock()
	defer n.smMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()

	// The term, commitIndex and the log may have moved while the request
	// waited for smMu.
	if args.Term != n.currentTerm || n.stopped {
		return InstallSnapshotReply{Term: n.currentTerm}
	}
	snap := args.Snapshot
	if reply, done := n.answerFromLog(snap); done {
		return reply
	}
	// The election timer may run out while mu is held; re-arming before it is
	// released makes that timeout stale.
	defer n.resetElectionTimer()

	index, term := snap.LastIncludedIndex, snap.LastIncludedTerm
	refused := InstallSnapshotReply{Term: n.currentTerm}
	// Neither happens with a correct leader and a working disk. Saving such a
	// snapshot could leave a data directory that NewNode refuses: terms never
	// decrease along a log, and lastSnapshot is above commitIndex only after a
	// replacement of the log failed, which may have taken effect on disk.
	if committed := n.mustTermAt(n.commitIndex); term < committed || index < n.lastSnapshot {
		n.logger.Error("rejecting InstallSnapshot: cannot save it",
			"term", n.currentTerm, "role", n.role.String(), "snapshot_index", index, "snapshot_term", term,
			"committed_term", committed, "saved_snapshot_index", n.lastSnapshot)
		return refused
	}

	// Save before changing anything (Figure 2, D025).
	if err := n.persister.SaveSnapshot(snap); err != nil {
		n.logger.Error("rejecting InstallSnapshot: could not save the snapshot",
			"term", n.currentTerm, "role", n.role.String(), "snapshot_index", index, "err", err)
		return refused
	}
	// The apply loop's next snapshot must not replace this one with an older
	// one, even if the rest fails.
	n.lastSnapshot = index
	if err := n.persister.InstallLogBase(index, term); err != nil {
		n.logger.Error("rejecting InstallSnapshot: could not replace the log",
			"term", n.currentTerm, "role", n.role.String(), "snapshot_index", index, "err", err)
		return refused
	}
	n.replaceLog(index, term)

	if err := n.sm.Restore(snap.Data); err != nil {
		panic(fmt.Sprintf("raft: node %s: restoring the leader's snapshot at index %d: %v", n.id, index, err))
	}
	n.lastApplied = index
	n.setCommitIndex(index) // also wakes WaitApplied
	n.logger.Info("installed the leader's snapshot",
		"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
		"snapshot_index", index, "snapshot_term", term)
	return InstallSnapshotReply{Term: n.currentTerm, Success: true}
}

// malformedInstallSnapshot returns why args cannot come from a real leader in
// this cluster, or "" if it can. The caller must hold n.mu.
func (n *Node) malformedInstallSnapshot(args InstallSnapshotArgs) string {
	if reason := n.malformedLeader(args.LeaderID, args.Term); reason != "" {
		return reason
	}
	if err := checkSnapshot(args.Snapshot); err != nil {
		return err.Error()
	}
	// Every entry in a leader's log, and so every one it has snapshotted,
	// has at most its term.
	if args.Snapshot.LastIncludedTerm > args.Term {
		return "snapshot term above leader term"
	}
	return ""
}
