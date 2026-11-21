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
// Rules 3 and 4 only ever remove entries that conflict with the leader's.
// Entries that match are kept, and so is anything after them: a delayed or
// duplicated request carrying a prefix of what the follower already has
// must not cut off entries a later request appended (§5.3, "the follower
// ... removes any conflicting entries"). For the same reason rule 5 uses
// the index of the last entry the request carried (args.PrevLogIndex +
// len(args.Entries)), not the end of the follower's log: entries past that
// point have not been checked against the leader's log in this request and
// may be left over from a deposed leader. commitIndex never decreases.
//
// The entries are copied into the node's log, so the caller may reuse
// args.Entries; their Command bytes are shared, not copied, since commands
// are never modified once created. Nothing is applied to the state machine
// yet: lastApplied stays where it is until the apply loop (#8).
//
// A request whose entries conflict with an entry this node already knows
// is committed is refused with Success false and logged as an error, and
// the log is left as it is. Leader Completeness (§5.4) rules that out, so
// it means a bug elsewhere; deleting a committed entry could let the state
// machine apply a different command at that index (DECISIONS.md D011).
//
// A raised currentTerm is saved through the Persister before the reply is
// returned, as for RequestVote (DECISIONS.md D008). If the save fails the
// node changes nothing, does not reset its election timer, and replies
// with its old term and Success false; the leader ignores a reply with a
// lower term. The log itself is kept in memory only until M3, so a change
// to it is not yet on stable storage when the reply goes out (D011).
//
// Malformed requests are rejected without any state change, not even
// adopting their term: an empty LeaderID, a LeaderID that is not one of
// this node's peers, a Term below 1 (no leader is elected in term 0), a
// negative PrevLogIndex or LeaderCommit, and entries whose terms could not
// come from the leader's log (see malformedAppendEntries).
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

	// Receiver rule 1 (§5.1): the sender is a deposed leader. Telling it
	// our term makes it step down.
	if args.Term < n.currentTerm {
		n.logger.Debug("rejecting AppendEntries: stale term",
			"term", n.currentTerm, "role", n.role.String(),
			"leader", args.LeaderID, "args_term", args.Term)
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// All Servers (§5.1): adopt a newer term, with no vote cast in it yet.
	// In the same term the vote stays as it is.
	votedFor := n.votedFor
	if args.Term > n.currentTerm {
		votedFor = ""
	}
	if err := n.updateTermAndVote(args.Term, votedFor, "leader", args.LeaderID); err != nil {
		n.logger.Error("rejecting AppendEntries: could not persist term",
			"term", n.currentTerm, "role", n.role.String(),
			"leader", args.LeaderID, "args_term", args.Term, "err", err)
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// From here on args.Term == n.currentTerm, so the sender is the leader
	// of this node's current term.
	switch n.role {
	case Leader:
		// Election Safety (§5.2) allows one leader per term, and this node
		// is it. Another leader of the same term means a bug elsewhere;
		// refuse rather than follow it.
		n.logger.Error("rejecting AppendEntries from a second leader of this term",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID)
		return AppendEntriesReply{Term: n.currentTerm}
	case Candidate:
		// Candidates (§5.2): "If AppendEntries RPC received from new
		// leader: convert to follower."
		n.becomeFollower()
		n.logger.Info("following the leader of this term",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID)
	}

	// Followers (Figure 2): the leader of the current term is alive, so do
	// not start an election. This happens before the log check below: a
	// follower whose log does not match is still hearing from a live
	// leader, which will repair the log (#7).
	n.resetElectionTimer()

	// Receiver rule 2 (§5.3): the entries can only follow on from an entry
	// both logs share. The sentinel at index 0 (term 0) matches every
	// leader's PrevLogIndex 0 (DECISIONS.md D005).
	if args.PrevLogIndex > n.lastLogIndex() || n.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		n.logger.Debug("rejecting AppendEntries: log does not match",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"prev_log_index", args.PrevLogIndex, "prev_log_term", args.PrevLogTerm,
			"last_log_index", n.lastLogIndex())
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rules 3 and 4 (§5.3).
	if err := n.mergeEntries(args.PrevLogIndex, args.Entries); err != nil {
		n.logger.Error("rejecting AppendEntries: entries conflict with a committed entry",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"prev_log_index", args.PrevLogIndex, "entries", len(args.Entries),
			"commit_index", n.commitIndex, "err", err)
		return AppendEntriesReply{Term: n.currentTerm}
	}

	// Receiver rule 5 (§5.3): the log now matches the leader's up to
	// lastNew, so everything the leader has committed up to there is
	// committed here too.
	lastNew := args.PrevLogIndex + len(args.Entries)
	if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
		n.commitIndex = c
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// mergeEntries stores entries, which follow on from the entry at
// prevIndex, in the log (receiver rules 3 and 4, §5.3). Walking the
// entries in order, it skips each one the log already has with the same
// term; at the first that is missing or conflicts, it deletes that index
// and everything after it and appends the rest of entries. A log that
// already holds every entry is left unchanged, including any entries after
// them.
//
// If the first conflict is at or below commitIndex, mergeEntries changes
// nothing and returns an error: a committed entry is never deleted. The
// caller must have checked that the log matches at prevIndex (receiver
// rule 2) and must hold n.mu.
func (n *Node) mergeEntries(prevIndex int, entries []LogEntry) error {
	for i, e := range entries {
		index := prevIndex + 1 + i
		if index <= n.lastLogIndex() && n.termAt(index) == e.Term {
			continue // already in the log
		}
		if index <= n.lastLogIndex() {
			// Rule 3: a conflict. By the Log Matching Property (§5.3) the
			// entry and everything after it differ from the leader's log.
			if index <= n.commitIndex {
				return fmt.Errorf("entry %d has term %d, leader sent term %d, but commitIndex is %d",
					index, n.termAt(index), e.Term, n.commitIndex)
			}
			n.logger.Info("deleting conflicting log entries",
				"term", n.currentTerm, "role", n.role.String(),
				"from_index", index, "last_log_index", n.lastLogIndex())
		}
		// Rule 4. Slicing to index works because log[i] is the entry at
		// index i (DECISIONS.md D005). append copies the entries into
		// n.log's own array, so n.log never aliases the caller's slice.
		n.log = append(n.log[:index], entries[i:]...)
		return nil
	}
	return nil
}

// malformedAppendEntries returns why args cannot come from a real leader
// in this cluster, or "" if it can. See HandleAppendEntries for the rules.
// The caller must hold n.mu.
func (n *Node) malformedAppendEntries(args AppendEntriesArgs) string {
	switch {
	case args.LeaderID == "":
		// Also caught by the next case, since NewNode rejects an empty
		// peer ID; kept for the clearer log reason.
		return "empty leader ID"
	case !slices.Contains(n.peers, args.LeaderID):
		return "leader is not a peer"
	case args.Term < 1:
		return "term below 1"
	case args.PrevLogIndex < 0:
		return "negative prev log index"
	case args.LeaderCommit < 0:
		return "negative leader commit"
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
