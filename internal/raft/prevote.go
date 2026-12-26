package raft

import (
	"context"
	"slices"
)

// This file holds Pre-Vote (§9.6 of Ongaro's dissertation, DECISIONS.md
// D040): the round of questions a node asks before it starts an election,
// and the receiver that answers them.
//
// Why: an election raises the candidate's term, and every peer that hears
// the new term adopts it and drops its leader (§5.1). A node that hears
// nothing, because it is cut off or because it only cannot receive, would
// do that at every timeout. So a node that times out first asks its peers
// whether they would vote for it, with nothing changed on either side, and
// starts a real election only if a majority would.

// preElection is the state of one round of PreVote questions this node
// asked. Like election, each round gets a new *preElection, so a reply can
// tell whether the round it was sent for is still the current one.
type preElection struct {
	// term is the term the node would run in: currentTerm+1 when the round
	// began. The node has not adopted it.
	term int
	// grants counts the peers that would vote, including this node itself.
	grants int
	// pending counts the PreVote RPCs that have not returned yet.
	pending int
	// cancel cancels the context of this round's RPCs, when a newer round
	// starts and when the last RPC returns.
	cancel context.CancelFunc
}

// startPreVote asks every peer whether it would vote for this node in the
// next term (§9.6), and starts the election when a majority would, itself
// included. The node's term, vote and role stay as they are meanwhile. The
// replies are counted by handlePreVoteReply. The caller must hold n.mu and
// the node must be running.
//
// A round that does not reach a majority is not retried: the election timer,
// re-armed here, fires again and starts another. Without peers the node's own
// vote is a majority and the election starts at once.
func (n *Node) startPreVote() {
	if n.preElection != nil {
		n.preElection.cancel() // superseded
		n.preElection = nil
	}
	n.armElectionTimer()
	if n.quorum() <= 1 {
		n.startElection()
		return
	}
	ctx, cancel := context.WithCancel(n.ctx)
	pe := &preElection{term: n.currentTerm + 1, grants: 1, pending: len(n.peers), cancel: cancel}
	n.preElection = pe
	n.logger.Info("asking for pre-votes", "term", n.currentTerm, "role", n.role.String(), "pre_vote_term", pe.term)

	args := PreVoteArgs{
		Term:         pe.term,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	for _, peer := range n.peers {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			reply, err := n.transport.PreVote(ctx, peer, args)
			n.handlePreVoteReply(pe, peer, reply, err)
		}()
	}
}

// handlePreVoteReply processes the result of a PreVote sent for round pe,
// and starts the election when it brings the grants to a majority. It
// acquires n.mu itself, and follows handleVoteReply (election.go) step by
// step: the pending count, the log of a failed RPC, adopting a higher term, and
// ignoring a reply whose round is over.
func (n *Node) handlePreVoteReply(pe *preElection, peer string, reply PreVoteReply, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if pe.pending--; pe.pending == 0 {
		pe.cancel()
	}
	if err != nil {
		n.logger.Debug("PreVote failed",
			"term", n.currentTerm, "role", n.role.String(), "peer", peer, "pre_vote_term", pe.term, "err", err)
		return
	}

	// All Servers (§5.1): a reply with a newer term means this node is out
	// of date. That is the one thing a pre-vote can change here, and it
	// is the true term, not a made-up one.
	if reply.Term > n.currentTerm {
		if err := n.updateTermAndVote(reply.Term, "", "peer", peer); err != nil {
			n.logger.Error("could not persist higher term from pre-vote reply",
				"term", n.currentTerm, "role", n.role.String(), "peer", peer, "reply_term", reply.Term, "err", err)
		}
		return
	}

	// A reply for a round that is over must not count: another round began,
	// the node heard from a leader (acceptLeader) or became leader (both
	// drop the round), or its term moved, so that pe.term is no longer the
	// next one. After Stop it must not start an election either.
	if !n.running() || n.preElection != pe || pe.term != n.currentTerm+1 || !reply.VoteGranted {
		return
	}
	pe.grants++
	if pe.grants >= n.quorum() {
		n.preElection = nil
		n.startElection()
	}
}

// HandlePreVote answers a PreVote: would this node vote for the candidate in
// args.Term? It grants if all of these hold (§9.6):
//
//   - args.Term is above currentTerm. A candidate can only be asking for the
//     term after its own, so one that is not above ours is behind, and the
//     reply's Term tells it so.
//   - this node has not heard from a leader within the minimum election
//     timeout, and is not a leader itself. A node that hears a live leader
//     tells a candidate no, which is what stops a node that merely lost its
//     connection from deposing it.
//   - the candidate's log is at least as up-to-date as this node's (§5.4.1).
//
// It changes nothing: not currentTerm, not votedFor (nothing is promised, and
// the vote of a real election is separate), not the election timer, not the
// role. Malformed requests are denied as in HandleRequestVote.
//
// HandlePreVote is safe for concurrent use.
func (n *Node) HandlePreVote(args PreVoteArgs) PreVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	deny := func(reason string) PreVoteReply {
		n.logger.Debug("denying pre-vote: "+reason,
			"term", n.currentTerm, "role", n.role.String(),
			"candidate", args.CandidateID, "args_term", args.Term)
		return PreVoteReply{Term: n.currentTerm}
	}
	switch {
	case args.CandidateID == "" || !slices.Contains(n.peers, args.CandidateID) || args.Term < 1:
		return deny("malformed")
	case args.Term <= n.currentTerm:
		return deny("candidate's term is not ahead")
	case n.hearingLeader():
		return deny("a leader is alive")
	case !n.candidateUpToDate(args.LastLogIndex, args.LastLogTerm):
		return deny("candidate's log is behind")
	}
	n.logger.Debug("granting pre-vote",
		"term", n.currentTerm, "role", n.role.String(), "candidate", args.CandidateID, "args_term", args.Term)
	return PreVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// hearingLeader reports whether this node leads or has heard from a leader
// less than the minimum election timeout ago, which is when it refuses to
// help depose it (§9.6). The caller must hold n.mu.
func (n *Node) hearingLeader() bool {
	if n.role == Leader {
		return true
	}
	return !n.lastLeaderContact.IsZero() && n.clock.Now().Sub(n.lastLeaderContact) < n.electionTimeout
}
