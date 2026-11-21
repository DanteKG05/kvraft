package raft

import "slices"

// HandleAppendEntries runs the AppendEntries receiver rules from Figure 2
// that a heartbeat needs, and returns the reply to send back to the leader.
// The comments in the body use the same labels:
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
//
// Receiver rules 3–5 (truncate a conflicting suffix, append new entries,
// advance commitIndex from args.LeaderCommit) arrive with #6. Until then a
// request that carries entries is answered with Success false, which is
// always safe: the leader keeps the entries and tries again, exactly as it
// would after a lost reply. No leader sends entries before #7.
//
// A raised currentTerm is saved through the Persister before the reply is
// returned, as for RequestVote (DECISIONS.md D008). If the save fails the
// node changes nothing, does not reset its election timer, and replies
// with its old term and Success false; the leader ignores a reply with a
// lower term.
//
// Malformed requests are rejected without any state change, not even
// adopting their term: an empty LeaderID, a LeaderID that is not one of
// this node's peers, a Term below 1 (no leader is elected in term 0), and a
// negative PrevLogIndex.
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
	if args.PrevLogIndex > n.lastLogIndex() || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		n.logger.Debug("rejecting AppendEntries: log does not match",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"prev_log_index", args.PrevLogIndex, "prev_log_term", args.PrevLogTerm,
			"last_log_index", n.lastLogIndex())
		return AppendEntriesReply{Term: n.currentTerm}
	}

	if len(args.Entries) > 0 {
		// Receiver rules 3–5 are #6; see the doc comment.
		n.logger.Warn("rejecting AppendEntries with entries: not implemented until #6",
			"term", n.currentTerm, "role", n.role.String(), "leader", args.LeaderID,
			"entries", len(args.Entries))
		return AppendEntriesReply{Term: n.currentTerm}
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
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
	}
	return ""
}
