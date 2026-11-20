package raft

import "fmt"

// HandleRequestVote runs the RequestVote receiver rules from Figure 2 and
// returns the reply to send back to the candidate:
//
//  1. Reply false if args.Term < currentTerm (§5.1).
//  2. If args.Term > currentTerm, adopt it, forget the vote cast in the old
//     term, and become a follower (Figure 2, "Rules for Servers: All
//     Servers"; §5.1).
//  3. Grant the vote if this node has not voted in the current term, or has
//     already voted for this candidate, and the candidate's log is at least
//     as up-to-date as this node's (§5.2, §5.4.1).
//
// A changed currentTerm or votedFor is saved through the Persister before
// the reply is returned, as Figure 2 requires. If the save fails, the node
// keeps its previous state and answers as if it had denied the vote: from
// the candidate's point of view the request was lost, which Raft already
// tolerates (§5.1). Granting a vote the node cannot remember would let it
// vote twice in one term after a restart.
//
// Asking again for a vote already granted in the same term is granted
// again, so a candidate whose first reply was lost can retry.
//
// A request with an empty CandidateID is malformed (the empty string is how
// votedFor records "no vote") and is denied without any state change.
//
// HandleRequestVote is safe for concurrent use. It holds the node's mutex
// for its whole duration, including the Persister call, so two candidates
// asking at once cannot both get this node's vote for the same term.
//
// It is the method transport.Handler expects (DECISIONS.md D006).
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.CandidateID == "" {
		n.logger.Warn("denying RequestVote with empty candidate ID",
			"term", n.currentTerm, "role", n.role.String(), "args_term", args.Term)
		return RequestVoteReply{Term: n.currentTerm}
	}

	// Rule 1 (§5.1): a candidate from an older term cannot win; telling it
	// our term lets it step down.
	if args.Term < n.currentTerm {
		n.logger.Debug("denying vote: stale term",
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term)
		return RequestVoteReply{Term: n.currentTerm}
	}

	// Work out the new term, vote and role first, then persist them, and
	// only then change the node, so a failed save changes nothing.
	term, votedFor, role := n.currentTerm, n.votedFor, n.role

	// Rule 2 (All Servers, §5.1): a newer term makes us a follower with no
	// vote in that term yet.
	if args.Term > term {
		term, votedFor, role = args.Term, "", Follower
	}

	// Rule 3 (§5.2, §5.4.1): at most one vote per term, and only for a
	// candidate whose log holds every entry that could be committed.
	upToDate := n.candidateUpToDate(args.LastLogIndex, args.LastLogTerm)
	grant := (votedFor == "" || votedFor == args.CandidateID) && upToDate
	if grant {
		votedFor = args.CandidateID
	}

	if err := n.setTermAndVote(term, votedFor); err != nil {
		n.logger.Error("denying vote: could not persist term and vote",
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term, "err", err)
		return RequestVoteReply{Term: n.currentTerm}
	}
	if role != n.role {
		n.logger.Info("stepping down: saw higher term",
			"term", term, "role", role.String(), "old_role", n.role.String(), "candidate", args.CandidateID)
		n.role = role
	}

	if grant {
		// Figure 2 (Followers): granting a vote also resets the election
		// timer. The timer arrives with #4.
		n.logger.Info("granted vote",
			"term", n.currentTerm, "role", n.role.String(), "candidate", args.CandidateID)
	} else {
		n.logger.Debug("denying vote",
			"term", n.currentTerm, "role", n.role.String(), "candidate", args.CandidateID,
			"voted_for", n.votedFor, "candidate_up_to_date", upToDate)
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: grant}
}

// candidateUpToDate reports whether a candidate whose last log entry has
// index lastIndex and term lastTerm has a log at least as up-to-date as
// this node's (§5.4.1): "If the logs have last entries with different
// terms, then the log with the later term is more up-to-date. If the logs
// end with the same term, then whichever log is longer is more
// up-to-date." Equal logs count as up-to-date. The caller must hold n.mu.
func (n *Node) candidateUpToDate(lastIndex, lastTerm int) bool {
	if myTerm := n.lastLogTerm(); lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= n.lastLogIndex()
}

// setTermAndVote makes term and votedFor the node's currentTerm and
// votedFor, saving them through the Persister first (Figure 2: persistent
// state is updated on stable storage before responding to RPCs). If the
// save fails, the node's state is left unchanged and the error is returned.
// If neither value changes, nothing is saved.
//
// term must not be lower than n.currentTerm (§5.1: terms only increase);
// setTermAndVote panics if it is, since that is a bug in the caller. The
// caller must hold n.mu.
func (n *Node) setTermAndVote(term int, votedFor string) error {
	if term < n.currentTerm {
		panic(fmt.Sprintf("raft: setTermAndVote(%d) would lower currentTerm %d", term, n.currentTerm))
	}
	if term == n.currentTerm && votedFor == n.votedFor {
		return nil
	}
	if err := n.persister.SaveState(PersistentState{CurrentTerm: term, VotedFor: votedFor}); err != nil {
		return err
	}
	n.currentTerm, n.votedFor = term, votedFor
	return nil
}
