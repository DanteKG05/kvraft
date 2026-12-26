package raft

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Single-node tests of Pre-Vote (prevote.go, DECISIONS.md D040): the receiver,
// and the round a node that times out runs before it starts an election. The
// multi-node effects, a leader that stays and a term that does not move, are in
// election_cluster_test.go and oneway_cluster_test.go.

func TestHandlePreVote(t *testing.T) {
	const timeout = 100 * time.Millisecond // newTimedNode's election timeout
	tests := []struct {
		name string
		// setup runs before the request, with the node's clock at epoch.
		setup func(t *testing.T, n *Node, advance func(time.Duration))
		args  PreVoteArgs
		want  bool
	}{
		{
			name: "fresh follower grants a candidate that is a term ahead",
			args: PreVoteArgs{Term: 1, CandidateID: "n2"},
			want: true,
		},
		{
			name: "candidate two terms ahead",
			args: PreVoteArgs{Term: 3, CandidateID: "n2"},
			want: true,
		},
		{
			name: "candidate's term equal to ours",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				if err := n.setTermAndVote(2, ""); err != nil {
					t.Fatal(err)
				}
			},
			args: PreVoteArgs{Term: 2, CandidateID: "n2"},
			want: false,
		},
		{
			name: "candidate's term below ours",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				if err := n.setTermAndVote(5, ""); err != nil {
					t.Fatal(err)
				}
			},
			args: PreVoteArgs{Term: 3, CandidateID: "n2"},
			want: false,
		},
		{
			name: "a leader was heard just now",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n3"}); !r.Success {
					t.Fatalf("AppendEntries refused: %+v", r)
				}
			},
			args: PreVoteArgs{Term: 2, CandidateID: "n2"},
			want: false,
		},
		{
			name: "a leader was heard just under the election timeout ago",
			setup: func(t *testing.T, n *Node, advance func(time.Duration)) {
				n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n3"})
				advance(timeout - time.Nanosecond)
			},
			args: PreVoteArgs{Term: 2, CandidateID: "n2"},
			want: false,
		},
		{
			name: "a leader was heard exactly the election timeout ago",
			setup: func(t *testing.T, n *Node, advance func(time.Duration)) {
				n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n3"})
				advance(timeout)
			},
			args: PreVoteArgs{Term: 2, CandidateID: "n2"},
			want: true,
		},
		{
			name: "an InstallSnapshot from a leader counts as hearing it",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.HandleInstallSnapshot(InstallSnapshotArgs{Term: 1, LeaderID: "n3", Snapshot: Snapshot{LastIncludedIndex: 1, LastIncludedTerm: 1}})
			},
			// The log is as up to date as the snapshot's, so only the
			// leader contact can make the answer no.
			args: PreVoteArgs{Term: 2, CandidateID: "n2", LastLogIndex: 1, LastLogTerm: 1},
			want: false,
		},
		{
			name: "a stale leader's AppendEntries does not count as hearing a leader",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				if err := n.setTermAndVote(4, ""); err != nil {
					t.Fatal(err)
				}
				n.mu.Unlock()
				n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "n3"}) // refused: stale
				n.mu.Lock()
			},
			args: PreVoteArgs{Term: 5, CandidateID: "n2"},
			want: true,
		},
		{
			name: "a leader refuses",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				n.role = Leader
			},
			args: PreVoteArgs{Term: 1, CandidateID: "n2"},
			want: false,
		},
		{
			name: "a candidate that has not heard a leader grants",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				n.role = Candidate
			},
			args: PreVoteArgs{Term: 1, CandidateID: "n2"},
			want: true,
		},
		{
			name: "candidate's log ends in an older term",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				seedLog(t, n, LogEntry{Term: 2})
			},
			args: PreVoteArgs{Term: 3, CandidateID: "n2", LastLogIndex: 5, LastLogTerm: 1},
			want: false,
		},
		{
			name: "candidate's log is the same term but shorter",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				seedLog(t, n, LogEntry{Term: 2}, LogEntry{Term: 2})
			},
			args: PreVoteArgs{Term: 3, CandidateID: "n2", LastLogIndex: 1, LastLogTerm: 2},
			want: false,
		},
		{
			name: "candidate's log is as up to date as ours",
			setup: func(t *testing.T, n *Node, _ func(time.Duration)) {
				n.mu.Lock()
				defer n.mu.Unlock()
				seedLog(t, n, LogEntry{Term: 2}, LogEntry{Term: 2})
			},
			args: PreVoteArgs{Term: 3, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 2},
			want: true,
		},
		{
			name: "empty candidate ID",
			args: PreVoteArgs{Term: 1},
			want: false,
		},
		{
			name: "candidate that is not a peer",
			args: PreVoteArgs{Term: 1, CandidateID: "n9"},
			want: false,
		},
		{
			name: "candidate that is this node",
			args: PreVoteArgs{Term: 1, CandidateID: "n1"},
			want: false,
		},
		{
			name: "term below 1",
			args: PreVoteArgs{Term: 0, CandidateID: "n2"},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &MemoryPersister{}
			n, clock := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: denyAll}, p)
			if tt.setup != nil {
				tt.setup(t, n, func(d time.Duration) { clock.Advance(d) })
			}
			// What a pre-vote must leave alone: the term, the vote, the saved
			// state, the role, and when the election timer fires.
			before := n.Status()
			savedBefore, _ := p.LoadState()
			timerBefore, _ := clock.Next()

			got := n.HandlePreVote(tt.args)

			if got.VoteGranted != tt.want {
				t.Errorf("HandlePreVote(%+v) = %+v, want granted %v", tt.args, got, tt.want)
			}
			if got.Term != before.Term {
				t.Errorf("reply Term = %d, want the node's term %d", got.Term, before.Term)
			}
			if after := n.Status(); after != before {
				t.Errorf("Status changed from %+v to %+v", before, after)
			}
			if saved, _ := p.LoadState(); saved != savedBefore {
				t.Errorf("saved state changed from %+v to %+v", savedBefore, saved)
			}
			if timerAfter, _ := clock.Next(); !timerAfter.Equal(timerBefore) {
				t.Errorf("election timer moved from %v to %v", timerBefore, timerAfter)
			}
		})
	}
}

// A grant reserves nothing: the node can grant the same pre-vote to two
// candidates, and a real vote after it.
func TestPreVoteDoesNotUseUpTheVote(t *testing.T) {
	n, _ := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: denyAll}, &MemoryPersister{})
	for _, id := range []string{"n2", "n3", "n2"} {
		if r := n.HandlePreVote(PreVoteArgs{Term: 1, CandidateID: id}); !r.VoteGranted {
			t.Fatalf("pre-vote for %s: %+v, want granted", id, r)
		}
	}
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "n3"}); !r.VoteGranted {
		t.Errorf("vote for n3 after the pre-votes: %+v, want granted", r)
	}
}

func TestTimeoutAsksForPreVotesBeforeStartingAnElection(t *testing.T) {
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			return PreVoteReply{Term: args.Term - 1}, nil // refused
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock)

	want := PreVoteArgs{Term: 1, CandidateID: "n1"}
	got := tr.preVotesSent()
	if len(got) != 2 || got[0] != want || got[1] != want {
		t.Errorf("PreVotes sent = %+v, want two copies of %+v", got, want)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent after refused pre-votes, want none", tr.callCount())
	}
	if s := n.Status(); s.Role != Follower || s.Term != 0 || s.VotedFor != "" {
		t.Errorf("Status = %+v, want the follower in term 0 that has not voted", s)
	}
}

func TestPreVoteArgsCarryTheLog(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	n.mu.Lock()
	if err := n.setTermAndVote(4, ""); err != nil {
		t.Fatal(err)
	}
	seedLog(t, n, LogEntry{Term: 2}, LogEntry{Term: 3})
	n.mu.Unlock()
	fire(t, n, clock)

	want := PreVoteArgs{Term: 5, CandidateID: "n1", LastLogIndex: 2, LastLogTerm: 3}
	for _, got := range tr.preVotesSent() {
		if got != want {
			t.Errorf("PreVote args = %+v, want %+v", got, want)
		}
	}
	// The election that followed was for the same term the pre-vote named.
	for _, got := range tr.argsSent() {
		if got.Term != 5 || got.LastLogIndex != 2 || got.LastLogTerm != 3 {
			t.Errorf("RequestVote args = %+v, want term 5 and the same log position", got)
		}
	}
}

func TestPreVoteMajorityStartsElection(t *testing.T) {
	tests := []struct {
		name         string
		peers        []string
		grants       map[string]bool
		wantElection bool
	}{
		{"3 nodes, both grant", []string{"n2", "n3"}, map[string]bool{"n2": true, "n3": true}, true},
		{"3 nodes, one grant is a majority", []string{"n2", "n3"}, map[string]bool{"n3": true}, true},
		{"3 nodes, no grant", []string{"n2", "n3"}, nil, false},
		{"5 nodes, two grants is a majority", []string{"n2", "n3", "n4", "n5"}, map[string]bool{"n2": true, "n5": true}, true},
		{"5 nodes, one grant is not", []string{"n2", "n3", "n4", "n5"}, map[string]bool{"n4": true}, false},
		{"4 nodes, one grant is not", []string{"n2", "n3", "n4"}, map[string]bool{"n2": true}, false},
		{"4 nodes, two grants is a majority", []string{"n2", "n3", "n4"}, map[string]bool{"n2": true, "n3": true}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &scriptedTransport{
				preVote: func(_ context.Context, peer string, args PreVoteArgs) (PreVoteReply, error) {
					return PreVoteReply{Term: args.Term - 1, VoteGranted: tt.grants[peer]}, nil
				},
				vote: denyAll,
			}
			n, clock := newTimedNode(t, tt.peers, tr, &MemoryPersister{})
			fire(t, n, clock)
			s := n.Status()
			if tt.wantElection {
				if s.Role != Candidate || s.Term != 1 || s.VotedFor != "n1" {
					t.Errorf("Status = %+v, want a candidate in term 1", s)
				}
				if got := tr.callCount(); got != len(tt.peers) {
					t.Errorf("%d RequestVotes sent, want %d", got, len(tt.peers))
				}
			} else if s.Role != Follower || s.Term != 0 || tr.callCount() != 0 {
				t.Errorf("Status = %+v with %d RequestVotes sent, want an idle follower in term 0", s, tr.callCount())
			}
		})
	}
}

func TestFailedPreVotesDoNotCount(t *testing.T) {
	tr := &scriptedTransport{
		preVote: func(context.Context, string, PreVoteArgs) (PreVoteReply, error) {
			return PreVoteReply{}, errors.New("unreachable")
		},
		vote: grantAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	for range 3 {
		fire(t, n, clock)
	}
	if s := n.Status(); s.Role != Follower || s.Term != 0 {
		t.Errorf("Status = %+v after three timeouts with every PreVote lost, want the follower in term 0", s)
	}
	if got := len(tr.preVotesSent()); got != 6 {
		t.Errorf("%d PreVotes sent over three timeouts, want 6: a new round at each", got)
	}
}

func TestPreVoteRetriesAtNextTimeout(t *testing.T) {
	var refuse atomic.Bool
	refuse.Store(true)
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			return PreVoteReply{Term: args.Term - 1, VoteGranted: !refuse.Load()}, nil
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock)
	if s := n.Status(); s.Term != 0 {
		t.Fatalf("Status = %+v after a refused round, want term 0", s)
	}
	refuse.Store(false)
	fire(t, n, clock)
	if s := n.Status(); s.Role != Candidate || s.Term != 1 {
		t.Errorf("Status = %+v after the next timeout, want a candidate in term 1", s)
	}
}

func TestPreVoteReplyWithHigherTermIsAdopted(t *testing.T) {
	tr := &scriptedTransport{
		preVote: func(_ context.Context, peer string, args PreVoteArgs) (PreVoteReply, error) {
			if peer == "n2" {
				return PreVoteReply{Term: 7}, nil // n2 is far ahead
			}
			return PreVoteReply{}, errors.New("unreachable")
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock)
	s := n.Status()
	if s.Term != 7 || s.Role != Follower || s.VotedFor != "" {
		t.Errorf("Status = %+v, want a follower that adopted term 7 and voted for no one", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent for a term the node found out of date, want none", tr.callCount())
	}
}

// Once a reply has moved the node's term, a grant for the round that asked
// about the old next term must not start an election, whichever order the
// replies arrive in. The order is set by calling handlePreVoteReply directly.
func TestPreVoteGrantAfterHigherTermDoesNotStartElection(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, _ := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	pe := &preElection{term: 1, grants: 1, pending: 2, cancel: func() {}}
	n.mu.Lock()
	n.preElection = pe
	n.mu.Unlock()

	n.handlePreVoteReply(pe, "n2", PreVoteReply{Term: 7}, nil)
	n.handlePreVoteReply(pe, "n3", PreVoteReply{Term: 0, VoteGranted: true}, nil)
	n.WaitForRPCs()

	if s := n.Status(); s.Role != Follower || s.Term != 7 || s.VotedFor != "" {
		t.Errorf("Status = %+v, want a follower in term 7 that has not voted", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent, want none", tr.callCount())
	}
}

// A node that hears from a leader while its round is outstanding must not
// start an election when the grants arrive: the leader answers the round's
// question.
func TestPreVoteIgnoredOnceALeaderIsHeard(t *testing.T) {
	release := make(chan struct{})
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			<-release
			return PreVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	clock.AdvanceToNext() // round started: both PreVotes block
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2"}); !r.Success {
		t.Fatalf("AppendEntries refused: %+v", r)
	}
	close(release)
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Follower || s.Term != 1 || s.LeaderID != "n2" || s.VotedFor != "" {
		t.Errorf("Status = %+v, want a follower of n2 in term 1 that did not campaign", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent after hearing a leader, want none", tr.callCount())
	}
}

// The same, when the leader is of the node's current term, so that the term
// does not move and only the round's being dropped stops the election: a
// heartbeat that was delayed past the timeout arrives while the round is out.
func TestPreVoteIgnoredOnceTheLeaderOfThisTermIsHeard(t *testing.T) {
	release := make(chan struct{})
	arrived := make(chan struct{}, 2)
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			arrived <- struct{}{}
			<-release
			return PreVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	n.mu.Lock()
	if err := n.setTermAndVote(1, ""); err != nil {
		t.Fatal(err)
	}
	n.mu.Unlock()
	clock.AdvanceToNext() // round for term 2: both PreVotes block
	waitSignals(t, arrived, 2)
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2"}); !r.Success {
		t.Fatalf("AppendEntries refused: %+v", r)
	}
	close(release)
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Follower || s.Term != 1 || s.LeaderID != "n2" {
		t.Errorf("Status = %+v, want a follower of n2 in term 1 that did not campaign", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent after hearing the leader of this term, want none", tr.callCount())
	}
}

// A node that becomes leader while a newer round is still out must not start
// another election when that round's grants arrive. The first round is won, and
// its election's votes are held; the timer fires again, and the second round's
// PreVotes are held; then the votes arrive and the node wins.
func TestPreVoteGrantsAfterWinningTheElectionAreIgnored(t *testing.T) {
	releaseVotes := make(chan struct{})
	releasePre := make(chan struct{})
	votes := make(chan struct{}, 2)
	asked := make(chan struct{}, 2)
	var rounds atomic.Int32
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			if rounds.Add(1) > 2 { // the second round
				asked <- struct{}{}
				<-releasePre
			}
			return PreVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
		},
		vote: func(_ context.Context, _ string, args RequestVoteArgs) (RequestVoteReply, error) {
			votes <- struct{}{}
			<-releaseVotes
			return RequestVoteReply{Term: args.Term, VoteGranted: true}, nil
		},
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	clock.AdvanceToNext() // round 1 is won; the election for term 1 starts
	waitSignals(t, votes, 2)
	clock.AdvanceToNext() // round 2: both PreVotes block
	waitSignals(t, asked, 2)
	close(releaseVotes)
	for n.Status().Role != Leader { // the votes' replies are handled on goroutines of their own
		time.Sleep(time.Millisecond)
	}
	close(releasePre)
	n.WaitForRPCs()

	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("Status = %+v, want still the leader of term 1: round 2's grants must not start an election", s)
	}
}

// Grants for an old round must not count towards a newer one, as vote replies
// for an old election do not (TestStaleVoteRepliesAreNotCounted).
func TestStalePreVoteRepliesAreNotCounted(t *testing.T) {
	release := make(chan struct{})
	first := make(chan struct{}, 4)
	second := make(chan struct{}, 4)
	var calls atomic.Int32
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			if calls.Add(1) <= 4 { // the four requests of the first round
				first <- struct{}{}
				<-release // a grant still in flight, ignoring cancellation
				return PreVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
			}
			second <- struct{}{}
			return PreVoteReply{}, errors.New("unreachable")
		},
		vote: denyAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3", "n4", "n5"}, tr, &MemoryPersister{})

	clock.AdvanceToNext() // round 1: four PreVotes block
	waitSignals(t, first, 4)
	clock.AdvanceToNext() // round 2: four PreVotes fail
	waitSignals(t, second, 4)
	close(release)
	n.WaitForRPCs()

	if s := n.Status(); s.Role != Follower || s.Term != 0 {
		t.Errorf("Status = %+v, want the follower in term 0 (round 1's grants must not count)", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent, want none", tr.callCount())
	}
}

func TestPreVoteWithoutPeersElectsAtOnce(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll, preVote: func(context.Context, string, PreVoteArgs) (PreVoteReply, error) {
		return PreVoteReply{}, errors.New("a node without peers must not send")
	}}
	n, clock := newTimedNode(t, nil, tr, &MemoryPersister{})
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("Status = %+v, want the only node to lead term 1", s)
	}
	if got := len(tr.preVotesSent()); got != 0 {
		t.Errorf("%d PreVotes sent by a node without peers, want none", got)
	}
}

// The election that follows a won round still persists the term and vote
// before sending, and a failed save leaves the node as it was (D008).
func TestPreVoteWonButTermCannotBeSaved(t *testing.T) {
	p := &recordingPersister{}
	tr := &scriptedTransport{vote: grantAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	p.fail = errors.New("disk full")
	fire(t, n, clock)
	if s := n.Status(); s.Role != Follower || s.Term != 0 || tr.callCount() != 0 {
		t.Errorf("Status = %+v, %d RequestVotes; want the follower in term 0 that sent none", s, tr.callCount())
	}
	p.fail = nil
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("Status = %+v after the disk recovered, want the leader of term 1", s)
	}
}

// A grant that arrives after Stop must not start an election on a stopped node.
func TestPreVoteReplyAfterStopIsIgnored(t *testing.T) {
	release := make(chan struct{})
	arrived := make(chan struct{}, 2)
	tr := &scriptedTransport{
		preVote: func(_ context.Context, _ string, args PreVoteArgs) (PreVoteReply, error) {
			arrived <- struct{}{}
			<-release // the peer granted before Stop; the reply arrives after
			return PreVoteReply{Term: args.Term - 1, VoteGranted: true}, nil
		},
		vote: grantAll,
	}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	clock.AdvanceToNext()
	waitSignals(t, arrived, 2)

	stopped := make(chan struct{})
	go func() {
		n.Stop()
		close(stopped)
	}()
	for {
		n.mu.Lock()
		s := n.stopped
		n.mu.Unlock()
		if s {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	<-stopped

	if s := n.Status(); s.Role != Follower || s.Term != 0 {
		t.Errorf("Status = %+v, want the follower in term 0: a stopped node must not start an election", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("%d RequestVotes sent by a stopped node, want none", tr.callCount())
	}
}
