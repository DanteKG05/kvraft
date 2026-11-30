package raft

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// Tests of the no-op entry a leader appends when it wins (§8, DECISIONS.md
// D018). The multi-node behaviour is in noop_cluster_test.go.

// TestLeaderAppendsNoOpOnWinning checks what winning does to the log: one
// empty entry of the new term after the entries the node already had,
// saved through the Persister before any peer is sent it, and carried by
// the first AppendEntries to every peer, with PrevLogIndex just before it.
func TestLeaderAppendsNoOpOnWinning(t *testing.T) {
	tests := []struct {
		name     string
		term     int
		logTerms []int // the log the node wins with
	}{
		{name: "empty log", term: 1},
		{name: "after entries of earlier terms", term: 4, logTerms: []int{1, 1, 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &scriptedTransport{vote: grantAll, appendEntries: acceptAll}
			n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, tt.term, 0, tt.logTerms...)

			last := len(tt.logTerms)
			wantTerms := append(slices.Clone(tt.logTerms), tt.term)
			if got := logTerms(n); !slices.Equal(got, wantTerms) {
				t.Fatalf("log terms = %v, want %v: the old entries and one of term %d", got, wantTerms, tt.term)
			}
			if got := n.Log()[last]; len(got.Command) != 0 {
				t.Errorf("entry %d = %+v, want an empty command", last+1, got)
			}
			checkStoredEqualsLog(t, n)

			sent := tr.appendEntriesSent()
			if len(sent) != 2 {
				t.Fatalf("sent %d AppendEntries on winning, want 2", len(sent))
			}
			for _, args := range sent {
				if args.PrevLogIndex != last || len(args.Entries) != 1 || args.Entries[0].Term != tt.term || len(args.Entries[0].Command) != 0 {
					t.Errorf("first AppendEntries = %+v, want PrevLogIndex %d carrying only the no-op of term %d", args, last, tt.term)
				}
			}
		})
	}
}

// TestNoOpIsSavedBeforeItIsSent: the leader's own copy counts towards the
// majority, so the Persister must hold the no-op before a peer can be told
// about it (D016), as for any proposal.
func TestNoOpIsSavedBeforeItIsSent(t *testing.T) {
	p := &recordingPersister{}
	saved := func() int { stored, _ := p.MemoryPersister.LoadLog(); return len(stored) }
	check := func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if got, want := saved(), args.PrevLogIndex+len(args.Entries); got < want {
			t.Errorf("AppendEntries up to index %d was sent while the Persister held %d entries", want, got)
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
	tr := &scriptedTransport{vote: grantAll, appendEntries: check}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	fire(t, n, clock)
	if len(p.logSaves) != 1 || p.logSaves[0].from != 1 || len(p.logSaves[0].entries) != 1 {
		t.Errorf("log saves = %+v, want one save of the no-op at index 1", p.logSaves)
	}
}

// TestBecomeLeaderRetriesOnALaterVoteReply: in a 5-node cluster (quorum 3)
// the vote that completes the majority arrives while the no-op cannot be
// saved, so the node stays a candidate; a further granted reply after the
// disk has recovered completes the election, and the no-op is saved once.
// The RPCs deny every vote, and the replies are handed to handleVoteReply
// directly, so the test controls which reply is the quorum-completing one.
func TestBecomeLeaderRetriesOnALaterVoteReply(t *testing.T) {
	p := &recordingPersister{}
	tr := &scriptedTransport{vote: denyAll, appendEntries: acceptAll}
	n, clock := newTimedNode(t, []string{"n2", "n3", "n4", "n5"}, tr, p)
	fire(t, n, clock)
	n.WaitForRPCs()
	n.mu.Lock()
	e := n.election
	n.mu.Unlock()
	if s := n.Status(); s.Role != Candidate || s.Term != 1 {
		t.Fatalf("Status = %+v, want a candidate of term 1 (every vote was denied)", s)
	}
	grant := RequestVoteReply{Term: 1, VoteGranted: true}

	p.failLog = errors.New("disk full")
	n.handleVoteReply(e, "n2", grant, nil) // 2 votes of 3 needed
	n.handleVoteReply(e, "n3", grant, nil) // 3 votes: the majority, but the no-op cannot be saved
	if s := n.Status(); s.Role != Candidate || s.LastLogIndex != 0 {
		t.Fatalf("Status = %+v, want a candidate with an empty log after the failed save", s)
	}
	if len(p.logSaves) != 0 {
		t.Fatalf("log saves = %+v, want none while the disk fails", p.logSaves)
	}

	p.failLog = nil
	n.handleVoteReply(e, "n4", grant, nil) // a later reply retries
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Leader || s.Term != 1 || s.LastLogIndex != 1 {
		t.Fatalf("Status = %+v, want leader of term 1 with its no-op", s)
	}
	if len(p.logSaves) != 1 {
		t.Errorf("log saves = %+v, want the no-op saved exactly once", p.logSaves)
	}
}

// TestNoOpCommitsAlone: in a single-node cluster the node's own copy is a
// majority, so the no-op is committed, and applied, as soon as the node
// wins, without a Propose and without any RPC.
func TestNoOpCommitsAlone(t *testing.T) {
	sm := &recordingSM{}
	n := startSingleNodeLeader(t, sm)
	if s := n.Status(); s.Role != Leader || s.LastLogIndex != 1 || s.CommitIndex != 1 {
		t.Fatalf("Status = %+v, want leader with the no-op at index 1 committed", s)
	}
	if err := waitFor(t, n, 1, 1); err != nil {
		t.Fatalf("WaitApplied(1, 1): %v", err)
	}
	indices, cmds := sm.applied()
	if !slices.Equal(indices, []int{1}) || len(cmds) != 1 || cmds[0] != "" {
		t.Errorf("applied indices %v commands %q, want only the empty no-op at index 1", indices, cmds)
	}
}

// TestNoOpCommitsEarlierTermEntriesOnceItIsOnAMajority: a leader whose log
// ends with entries of earlier terms commits them, with its no-op, as soon
// as a majority acknowledges the first AppendEntries, with no Propose. This
// is the case of Figure 8 (e), reached without a client write (§8).
func TestNoOpCommitsEarlierTermEntriesOnceItIsOnAMajority(t *testing.T) {
	var peerHolds []int // what each reply to n2 reported
	reply := func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer != "n2" {
			return AppendEntriesReply{Term: args.Term}, errors.New("unreachable")
		}
		peerHolds = append(peerHolds, args.PrevLogIndex+len(args.Entries))
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
	tr := &scriptedTransport{vote: grantAll, appendEntries: reply}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 3, 0, 1, 2)
	n.WaitForRPCs()
	// n2 holds the two old entries and the no-op, n1 holds them: two of three.
	if s := n.Status(); s.CommitIndex != 3 {
		t.Errorf("CommitIndex = %d, want 3: the no-op of term 3 is on a majority and commits the entries of terms 1 and 2 before it (peers reported %v)", s.CommitIndex, peerHolds)
	}
}

// TestBecomeLeaderRefusesWhenNoOpCannotBeSaved: a node that wins the vote
// but cannot store its own first entry does not become leader. It stays a
// candidate, keeps sending nothing as leader, and a later election can
// try again.
func TestBecomeLeaderRefusesWhenNoOpCannotBeSaved(t *testing.T) {
	p := &recordingPersister{failLog: errors.New("disk full")}
	tr := &scriptedTransport{vote: grantAll, appendEntries: acceptAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	fire(t, n, clock)
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Candidate || s.Term != 1 || s.LastLogIndex != 0 {
		t.Fatalf("Status = %+v, want a candidate of term 1 with an empty log", s)
	}
	if got := len(tr.appendEntriesSent()); got != 0 {
		t.Errorf("a node that could not save its no-op sent %d AppendEntries", got)
	}
	if got := n.leaderStateForTest(); got.next != nil || got.match != nil {
		t.Errorf("leader state nextIndex %v, matchIndex %v, want none", got.next, got.match)
	}

	// The disk recovers; the next election timeout wins term 2.
	p.failLog = nil
	fire(t, n, clock)
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Leader || s.Term != 2 || s.LastLogIndex != 1 {
		t.Errorf("Status = %+v, want leader of term 2 with its no-op", s)
	}
}
