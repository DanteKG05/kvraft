package raft

import (
	"fmt"
	"slices"
)

// HandleAppendEntries runs the AppendEntries receiver rules from Figure 2
// and returns the reply to send back to the leader. The comments in the
// body use the same labels:
//
//   - Receiver rule 1: reply false if args.Term < currentTerm (§5.1).
//   - All Servers: if args.Term > currentTerm, adopt it, forget the vote
//     cast in the old term, and become a follower (§5.1).
//   - Candidates: an AppendEntries from a leader of the candidate's own
//     term means that leader won; the candidate becomes a follower (§5.2).
//   - Followers: an AppendEntries from the current leader resets the
//     election timer, which is what keeps followers from starting
//     elections while the leader is alive (§5.2).
//   - Receiver rule 2: reply false if the log has no entry at
//     args.PrevLogIndex whose term is args.PrevLogTerm (§5.3).
//   - Receiver rule 3: if an existing entry conflicts with a new one (same
//     index, different term), delete it and all that follow it (§5.3).
//   - Receiver rule 4: append any new entries not already in the log.
//   - Receiver rule 5: if args.LeaderCommit > commitIndex, set commitIndex
//     to min(args.LeaderCommit, index of the last new entry).
//
// Three invariants follow from these rules; DECISIONS.md D011 gives the
// reasoning for each:
//
//   - Only conflicting entries are deleted. A delayed or duplicated request
//     whose entries the log already has changes nothing, so it cannot cut
//     off entries a later request appended.
//   - commitIndex only covers what this request checked: rule 5's "last
//     new entry" is args.PrevLogIndex + len(args.Entries), not the end of
//     the log, which may hold entries left over from a deposed leader.
//     commitIndex never decreases.
//   - A committed entry is never deleted. A request that conflicts with one
//     is refused with Success false and logged as an error; Leader
//     Completeness (§5.4) rules it out, so it means a bug elsewhere.
//
// The entries are copied into the node's log, so the caller may reuse
// args.Entries (Command bytes are shared; commands are never modified).
// Raising commitIndex wakes the apply loop (apply.go), which applies the
// newly committed entries on its own goroutine, not under this call.
//
// A raised currentTerm is saved through the Persister before the reply is
// returned, as for RequestVote (DECISIONS.md D008). If the save fails the
// node changes nothing, does not reset its election timer, and replies
// with its old term and Success false; the leader ignores a reply with a
// lower term. Rules 3 and 4's change to the log is saved the same way,
// before the log changes and before the reply (D016): if that save fails
// the log and commitIndex are unchanged and the reply is Success false,
// which the leader treats like a log mismatch. The term is already saved by
// then, and stays.
//
// Malformed requests are rejected without any state change, not even
// adopting their term: an empty LeaderID, a LeaderID that is not one of
// this node's peers, a Term below 1 (no leader is elected in term 0), a
// negative PrevLogIndex, LeaderCommit or StoredOnAll, and a PrevLogTerm or
// entry terms that could not come from the leader's log (see
// malformedAppendEntries).
//
// HandleAppendEntries is safe for concurrent use. It holds the node's
// mutex for its whole duration, including the Persister call.
//
// It is the method transport.Handler expects (DECISIONS.md D006).
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if reason := n.malformedAppendEntries(args); reason != "" {
		n.logger.Warn("rejecting malformed AppendEntries",
			"term", n.currentTerm, "role", n.role.String(), "reason", reason,
			"leader", args.LeaderID, "args_term", args.Term)
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rule 1 and the rules about who leads this term.
	if !n.acceptLeader("AppendEntries", args.LeaderID, args.Term) {
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rule 2 (§5.3): the entries can only follow on from an entry
	// both logs share. The sentinel stands for the entry at baseIndex, so
	// with baseIndex 0 (term 0) it matches every leader's PrevLogIndex 0
	// (DECISIONS.md D005); what happens at and below it is in matchesAt.
	if !n.matchesAt(args.PrevLogIndex, args.PrevLogTerm) {
		n.logger.Debug("rejecting AppendEntries: log does not match",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"prev_log_index", args.PrevLogIndex, "prev_log_term", args.PrevLogTerm,
			"last_log_index", n.lastLogIndex())
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rules 3 and 4 (§5.3).
	if err := n.mergeEntries(args.PrevLogIndex, args.Entries); err != nil {
		n.logger.Error("rejecting AppendEntries: entries not stored",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"prev_log_index", args.PrevLogIndex, "entries", len(args.Entries), "err", err)
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rule 5 (§5.3): the log now matches the leader's up to
	// lastNew, so everything the leader has committed up to there is
	// committed here too.
	lastNew := args.PrevLogIndex + len(args.Entries)
	if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
		n.setCommitIndex(c)
	}
	// Remembered for the next snapshot, and in case this node is elected
	// (D027). Bounded by lastNew for the same reason as commitIndex.
	n.storedOnAll = max(n.storedOnAll, min(args.StoredOnAll, lastNew))
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// malformedLeader returns why an RPC naming leaderID as the leader of term
// cannot come from a real leader in this cluster, or "" if it can. The
// caller must hold n.mu.
func (n *Node) malformedLeader(leaderID string, term int) string {
	switch {
	case leaderID == "":
		// Also caught by the next case, since NewNode rejects an empty
		// peer ID; kept for the clearer log reason.
		return "empty leader ID"
	case !slices.Contains(n.peers, leaderID):
		return "leader is not a peer"
	case term < 1:
		return "term below 1"
	}
	return ""
}

// acceptLeader runs what AppendEntries and InstallSnapshot share: the rules
// for an RPC from leaderID as the leader of term. It reports whether the
// sender is the leader of the node's current term; if not, the caller rejects
// the request. rpc names the request in log lines. The request must have
// passed malformedLeader, and the caller must hold n.mu.
//
//   - Receiver rule 1: reject if term < currentTerm (§5.1).
//   - All Servers: if term > currentTerm, adopt it, saving it first, forget
//     the vote cast in the old term, and become a follower (§5.1). If the
//     save fails, reject.
//   - Candidates: an RPC from a leader of the candidate's own term means
//     that leader won; the candidate becomes a follower (§5.2).
//   - Followers: an RPC from the current leader resets the election timer
//     (§5.2).
func (n *Node) acceptLeader(rpc, leaderID string, term int) bool {
	// Receiver rule 1 (§5.1): the sender is a deposed leader. Telling it
	// our term makes it step down.
	if term < n.currentTerm {
		n.logger.Debug("rejecting "+rpc+": stale term",
			"term", n.currentTerm, "role", n.role.String(),
			"leader", leaderID, "args_term", term)
		return false
	}

	// All Servers (§5.1): adopt a newer term, with no vote cast in it yet.
	// In the same term the vote stays as it is.
	votedFor := n.votedFor
	if term > n.currentTerm {
		votedFor = ""
	}
	if err := n.updateTermAndVote(term, votedFor, "leader", leaderID); err != nil {
		n.logger.Error("rejecting "+rpc+": could not persist term",
			"term", n.currentTerm, "role", n.role.String(),
			"leader", leaderID, "args_term", term, "err", err)
		return false
	}

	// From here on term == n.currentTerm, so the sender is the leader of
	// this node's current term.
	switch n.role {
	case Leader:
		// Election Safety (§5.2) allows one leader per term, and this node
		// is it. Another leader of the same term means a bug elsewhere;
		// refuse rather than follow it.
		n.logger.Error("rejecting "+rpc+" from a second leader of this term",
			"term", n.currentTerm, "role", n.role.String(), "leader", leaderID)
		return false
	case Candidate:
		// Candidates (§5.2): "If AppendEntries RPC received from new
		// leader: convert to follower."
		n.becomeFollower()
		n.logger.Info("following the leader of this term",
			"term", n.currentTerm, "role", n.role.String(), "leader", leaderID)
	}

	n.leaderID = leaderID

	// Followers (Figure 2): the leader of the current term is alive, so do
	// not start an election. This happens before the caller looks at its
	// log: a follower whose log does not match is still hearing from a live
	// leader, which will repair the log by stepping nextIndex back
	// (replication.go).
	n.resetElectionTimer()
	return true
}

// matchesAt reports whether the log has the entry that an AppendEntries
// names with prevIndex and prevTerm (receiver rule 2, §5.3). An index below
// baseIndex has been compacted, so its term is not known, but it is
// covered by a snapshot, which holds only applied and so committed entries.
// A leader's log contains every committed entry (§5.4.3) and the request
// comes from a leader of the current term, so its entry at that index is
// the one this node had: it matches. The caller must hold n.mu.
func (n *Node) matchesAt(prevIndex, prevTerm int) bool {
	if prevIndex < n.baseIndex {
		return true
	}
	term, ok := n.termAt(prevIndex)
	return ok && term == prevTerm
}

// mergeEntries stores entries, which follow on from the entry at
// prevIndex, in the log (receiver rules 3 and 4, §5.3). It skips the
// entries the log already has with the same term, and those below
// baseIndex, which are committed and so already agree with the leader's
// (see matchesAt); an entry at baseIndex is compared with the sentinel's
// term like any other. At the first one that is missing or conflicts, it
// deletes that index and everything after it and appends the rest. A log
// that already holds every entry is left unchanged, including any entries
// after them.
//
// If the first conflict is at or below commitIndex, mergeEntries changes
// nothing and returns an error: a committed entry is never deleted.
//
// The change is saved through the Persister before n.log is touched; if
// the save fails, mergeEntries changes nothing and returns the error
// (D016).
//
// The caller must have checked that the log matches at prevIndex (receiver
// rule 2) and must hold n.mu.
func (n *Node) mergeEntries(prevIndex int, entries []LogEntry) error {
	// Find the first entry the log does not already have.
	i := 0
	for ; i < len(entries); i++ {
		index := prevIndex + 1 + i
		if index < n.baseIndex {
			continue // compacted, so committed: the leader has the same entry
		}
		// At baseIndex the sentinel's term is compared like any other, and
		// a difference there is a conflict with a committed entry, which
		// is refused below.
		if term, ok := n.termAt(index); !ok || term != entries[i].Term {
			break
		}
	}
	if i == len(entries) {
		return nil // every entry is already in the log
	}

	index := prevIndex + 1 + i
	conflict := index <= n.lastLogIndex()
	if conflict && index <= n.commitIndex {
		// Rule 3: a conflict, which by the Log Matching Property (§5.3) means
		// this entry and everything after it differ from the leader's log,
		// but a committed entry is never deleted.
		return fmt.Errorf("entry %d has term %d but the leader sent term %d, and commitIndex is %d",
			index, n.mustTermAt(index), entries[i].Term, n.commitIndex)
	}
	// Save before changing n.log: the reply that follows tells the leader
	// this node holds the entries (Figure 2: persistent state is on stable
	// storage before responding to RPCs). The Persister deletes everything
	// from index on and stores the entries there, which for a pure append
	// deletes nothing.
	if err := n.persister.AppendEntries(index, entries[i:]); err != nil {
		return fmt.Errorf("saving entries from index %d: %w", index, err)
	}

	if conflict {
		n.logger.Info("deleting conflicting log entries",
			"term", n.currentTerm, "role", n.role.String(),
			"from_index", index, "last_log_index", n.lastLogIndex(),
			"old_term", n.mustTermAt(index), "new_term", entries[i].Term)
		// truncateLog keeps the deleted entries from being overwritten in
		// place, so a slice of the old log still held elsewhere, such as
		// the Entries of an AppendEntries a deposed leader has in flight
		// (sendAppendEntriesTo), keeps its contents.
		n.truncateLog(index)
	}
	// Rule 4. appendToLog copies the entries into n.log's own array, so
	// n.log never aliases the caller's slice.
	n.appendToLog(entries[i:]...)
	return nil
}

// malformedAppendEntries returns why args cannot come from a real leader
// in this cluster, or "" if it can. See HandleAppendEntries for the rules.
// The caller must hold n.mu.
func (n *Node) malformedAppendEntries(args AppendEntriesArgs) string {
	if reason := n.malformedLeader(args.LeaderID, args.Term); reason != "" {
		return reason
	}
	switch {
	case args.PrevLogIndex < 0:
		return "negative prev log index"
	case args.LeaderCommit < 0:
		return "negative leader commit"
	case args.StoredOnAll < 0:
		return "negative stored-on-all index"
	case args.PrevLogTerm < 0 || args.PrevLogTerm > args.Term:
		// Every term in a leader's log is at most its own term.
		return "prev log term out of range"
	case args.PrevLogIndex == 0 && args.PrevLogTerm != 0:
		// Index 0 is the sentinel, whose term is 0 (D005).
		return "prev log term for index 0 is not 0"
	}
	// A leader's log has non-decreasing terms, none above the leader's
	// own (it appends entries in its current term, §5.3, after a prefix
	// from earlier leaders). Entries that break this would also break the
	// follower's log, which the election restriction (§5.4.1) relies on
	// ending in its highest term.
	prev := args.PrevLogTerm
	for _, e := range args.Entries {
		switch {
		case e.Term < 1:
			return "entry term below 1"
		case e.Term > args.Term:
			return "entry term above leader term"
		case e.Term < prev:
			return "entry terms decrease"
		}
		prev = e.Term
	}
	return ""
}
