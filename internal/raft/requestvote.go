package raft

import (
	"fmt"
	"slices"
)

// HandleRequestVote runs the RequestVote receiver rules from Figure 2 and
// returns the reply to send back to the candidate. The comments in the body
// use the same labels:
//
//   - Receiver rule 1: reply false if args.Term < currentTerm (§5.1).
//   - All Servers: if args.Term > currentTerm, adopt it, forget the vote
//     cast in the old term, and become a follower (Figure 2, "Rules for
//     Servers"; §5.1).
//   - Receiver rule 2: grant the vote if this node has not voted in the
//     current term, or has already voted for this candidate, and the
//     candidate's log is at least as up-to-date as this node's (§5.2,
//     §5.4.1).
//
// A changed currentTerm or votedFor is saved through the Persister before
// the reply is returned, as Figure 2 requires. If the save fails, the node
// keeps its previous state and denies the vote. A denial is always safe:
// the candidate does not count this vote, just as if the reply had been
// lost (§5.1). Granting a vote the node cannot remember would let it vote
// twice in one term after a restart.
//
// Asking again for a vote already granted in the same term is granted
// again, so a candidate whose first reply was lost can retry.
//
// Granting a vote resets the node's election timer (Figure 2, Followers);
// denying one does not.
//
// Malformed requests are denied without any state change, not even
// adopting their term: an empty CandidateID (the empty string is how
// votedFor records "no vote"), a CandidateID that is not one of this node's
// peers (membership is fixed, so such a vote could never help elect a
// leader), and a Term below 1 (a candidate increments its term before
// asking, so no election happens in term 0).
//
// HandleRequestVote is safe for concurrent use. It holds the node's mutex
// for its whole duration, including the Persister call, so two candidates
// asking at once cannot both get this node's vote for the same term.
//
// It is the method transport.Handler expects (DECISIONS.md D006).
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if reason := n.malformedRequestVote(args); reason != "" {
		n.logger.Warn("denying malformed RequestVote: "+reason,
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term)
		return RequestVoteReply{Term: n.currentTerm}
	}

	// Receiver rule 1 (§5.1): a candidate from an older term cannot win;
	// telling it our term lets it step down.
	if args.Term < n.currentTerm {
		n.logger.Debug("denying vote: stale term",
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term)
		return RequestVoteReply{Term: n.currentTerm}
	}

	// Work out the new term and vote first, then persist them, and only
	// then change the node, so a failed save changes nothing.
	term, votedFor := n.currentTerm, n.votedFor

	// All Servers (§5.1): a newer term means no vote has been cast in it
	// yet, and (below, after the save) that this node is a follower.
	if args.Term > term {
		term, votedFor = args.Term, ""
	}

	// Receiver rule 2 (§5.2, §5.4.1): at most one vote per term, and only
	// for a candidate whose log holds every entry that could be committed.
	upToDate := n.candidateUpToDate(args.LastLogIndex, args.LastLogTerm)
	grant := (votedFor == "" || votedFor == args.CandidateID) && upToDate
	if grant {
		votedFor = args.CandidateID
	}

	if err := n.updateTermAndVote(term, votedFor, "candidate", args.CandidateID); err != nil {
		n.logger.Error("denying vote: could not persist term and vote",
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term, "err", err)
		return RequestVoteReply{Term: n.currentTerm}
	}

	if grant {
		// Figure 2 (Followers): granting a vote resets the election timer,
		// so a node that just voted gives that candidate time to win
		// before starting an election of its own. Denying a vote does not.
		n.resetElectionTimer()
		n.logger.Info("granted vote",
			"term", n.currentTerm, "role", n.role.String(), "candidate", args.CandidateID)
	} else {
		n.logger.Debug("denying vote",
			"term", n.currentTerm, "role", n.role.String(), "candidate", args.CandidateID,
			"voted_for", n.votedFor, "candidate_up_to_date", upToDate)
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: grant}
}

// malformedRequestVote returns why args cannot come from a real candidate
// in this cluster, or "" if it can. See HandleRequestVote for the rules.
// The caller must hold n.mu.
func (n *Node) malformedRequestVote(args RequestVoteArgs) string {
	switch {
	case args.CandidateID == "":
		return "empty candidate ID"
	case !slices.Contains(n.peers, args.CandidateID):
		return "candidate is not a peer"
	case args.Term < 1:
		return "term below 1"
	}
	return ""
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
// It changes only persistent state. A caller that raises the term must
// call becomeFollower afterwards, and only if setTermAndVote succeeded, so
// that a failed save leaves the role unchanged too (DECISIONS.md D008);
// updateTermAndVote does both.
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

// updateTermAndVote saves term and votedFor through setTermAndVote and,
// if that raised currentTerm, makes the node a follower (Figure 2, All
// Servers: "If RPC request or response contains term T > currentTerm: set
// currentTerm = T, convert to follower", §5.1) and logs the change. attrs
// are extra log attributes naming who reported the term, e.g. "candidate"
// or "peer". If the save fails, nothing changes, not even the role, and
// the error is returned (DECISIONS.md D008). The caller must hold n.mu.
func (n *Node) updateTermAndVote(term int, votedFor string, attrs ...any) error {
	oldTerm, oldRole := n.currentTerm, n.role
	if err := n.setTermAndVote(term, votedFor); err != nil {
		return err
	}
	if term > oldTerm {
		n.becomeFollower()
		n.logger.Info("adopted higher term", append([]any{
			"term", n.currentTerm, "role", n.role.String(),
			"old_term", oldTerm, "old_role", oldRole.String(),
		}, attrs...)...)
	}
	return nil
}
