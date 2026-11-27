package raft

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestHandleAppendEntries covers the receiver rules that decide whether a
// request is accepted at all: rule 1 (stale term), the All Servers rule
// for a higher term, a candidate stepping down for the leader of its term,
// rule 2 (the log consistency check), and malformed requests. None of its
// cases changes the log; rules 3–5 are in TestAppendEntriesLogRules.
func TestHandleAppendEntries(t *testing.T) {
	// Every case's node has logTerms [1 1 2] (last index 3, last term 2).
	log112 := []int{1, 1, 2}
	tests := []struct {
		name string
		node nodeState
		args AppendEntriesArgs

		want         AppendEntriesReply
		wantVotedFor string
		wantRole     Role
		wantSaved    bool
	}{
		{
			name:         "rule 1: stale term is rejected, nothing changes",
			node:         nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 4, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Follower,
		},
		{
			name:     "rule 1: a stale leader does not depose the current one",
			node:     nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:     AppendEntriesArgs{Term: 4, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Leader, wantVotedFor: "n1",
		},
		{
			name:         "same term heartbeat from the leader succeeds and keeps the vote",
			node:         nodeState{term: 5, votedFor: "n2", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n2",
			wantRole:     Follower,
		},
		{
			name:         "same term: a vote for another candidate is kept too",
			node:         nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n3",
			wantRole:     Follower,
		},
		{
			name:      "higher term is adopted with no vote",
			node:      nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:      AppendEntriesArgs{Term: 7, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 7, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:         "candidate: the leader of its own term wins, candidate steps down",
			node:         nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n1",
			wantRole:     Follower,
		},
		{
			name:      "candidate: a leader of a higher term",
			node:      nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 6, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:      "leader: a leader of a higher term deposes it",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 6, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:         "leader: a second leader of the same term is refused",
			node:         nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n1",
			wantRole:     Leader,
		},
		{
			name:     "rule 2: prev log index 0 matches the sentinel of an empty log",
			node:     nodeState{term: 1, role: Follower},
			args:     AppendEntriesArgs{Term: 1, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0},
			want:     AppendEntriesReply{Term: 1, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log index 0 matches the sentinel of a longer log",
			node:     nodeState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0},
			want:     AppendEntriesReply{Term: 5, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: a match before the last entry",
			node:     nodeState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 2, PrevLogTerm: 1},
			want:     AppendEntriesReply{Term: 5, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log index past the end of the log",
			node:     nodeState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 4, PrevLogTerm: 2},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log term differs",
			node:     nodeState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 3},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:      "rule 2: a mismatch still adopts the higher term",
			node:      nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 9, PrevLogTerm: 6},
			want:      AppendEntriesReply{Term: 6},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name: "rule 2: a mismatch appends none of the entries",
			node: nodeState{term: 5, role: Follower, logTerms: log112},
			args: AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 3,
				Entries: []LogEntry{{Term: 5, Command: []byte("x")}}, LeaderCommit: 4},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:         "malformed: empty leader ID, higher term not adopted",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: ""},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: leader is not a peer",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n9"},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: leader is this node",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n1"},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:     "malformed: term 0",
			node:     nodeState{role: Follower},
			args:     AppendEntriesArgs{Term: 0, LeaderID: "n2"},
			want:     AppendEntriesReply{Term: 0},
			wantRole: Follower,
		},
		{
			name:         "malformed: negative prev log index",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: -1},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: negative leader commit",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", LeaderCommit: -1},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: negative prev log term",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: -1},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: prev log term above the leader's term",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 10},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: non-zero prev log term for the sentinel",
			node:         nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 1},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name: "malformed: entry term 0",
			node: nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args: AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []LogEntry{{Term: 0}}},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name: "malformed: entry term above the leader's term",
			node: nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args: AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []LogEntry{{Term: 9}, {Term: 10}}},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name: "malformed: entry terms decrease",
			node: nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args: AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []LogEntry{{Term: 8}, {Term: 7}}},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name: "malformed: first entry term below prev log term",
			node: nodeState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args: AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []LogEntry{{Term: 1}}},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newNodeWithState(t, tt.node)
			if got := n.HandleAppendEntries(tt.args); got != tt.want {
				t.Errorf("reply = %+v, want %+v", got, tt.want)
			}
			s := n.Status()
			if s.Term != tt.want.Term || s.VotedFor != tt.wantVotedFor || s.Role != tt.wantRole {
				t.Errorf("after: (term, votedFor, role) = (%d, %q, %v), want (%d, %q, %v)",
					s.Term, s.VotedFor, s.Role, tt.want.Term, tt.wantVotedFor, tt.wantRole)
			}
			if got := logTerms(n); !slices.Equal(got, tt.node.logTerms) {
				t.Errorf("log terms = %v, want unchanged %v", got, tt.node.logTerms)
			}
			if s.CommitIndex != tt.node.commitIndex {
				t.Errorf("CommitIndex = %d, want unchanged %d", s.CommitIndex, tt.node.commitIndex)
			}
			n.mu.Lock()
			if leaderState := n.nextIndex != nil || n.matchIndex != nil; leaderState != (s.Role == Leader) {
				t.Errorf("role %v with nextIndex %v, matchIndex %v: leader state must exist exactly while leader",
					s.Role, n.nextIndex, n.matchIndex)
			}
			n.mu.Unlock()

			wantSaves := 0
			if tt.wantSaved {
				wantSaves = 1
			}
			if p.saves != wantSaves {
				t.Errorf("SaveState called %d times, want %d", p.saves, wantSaves)
			}
			stored, _ := p.LoadState()
			if want := (PersistentState{CurrentTerm: s.Term, VotedFor: s.VotedFor}); stored != want {
				t.Errorf("persisted %+v, node has %+v", stored, want)
			}
		})
	}
}

// TestHandleAppendEntriesSaveFailure checks that a node that cannot save a
// higher term from a leader changes nothing, including its role and
// leader state, and answers with its old term (DECISIONS.md D008).
func TestHandleAppendEntriesSaveFailure(t *testing.T) {
	for _, role := range []Role{Follower, Candidate, Leader} {
		t.Run(role.String(), func(t *testing.T) {
			n, p := newNodeWithState(t, nodeState{term: 5, votedFor: "n1", role: role})
			p.fail = errors.New("disk full")
			args := AppendEntriesArgs{Term: 6, LeaderID: "n2"}

			if got, want := n.HandleAppendEntries(args), (AppendEntriesReply{Term: 5}); got != want {
				t.Errorf("reply = %+v, want %+v", got, want)
			}
			s := n.Status()
			if s.Term != 5 || s.VotedFor != "n1" || s.Role != role {
				t.Errorf("after: Status = %+v, want unchanged %v in term 5 that voted for n1", s, role)
			}
			n.mu.Lock()
			if role == Leader && (n.nextIndex == nil || n.matchIndex == nil) {
				t.Error("failed save dropped the leader's nextIndex/matchIndex")
			}
			n.mu.Unlock()

			p.fail = nil
			if got, want := n.HandleAppendEntries(args), (AppendEntriesReply{Term: 6, Success: true}); got != want {
				t.Errorf("retry reply = %+v, want %+v", got, want)
			}
			if s := n.Status(); s.Term != 6 || s.Role != Follower {
				t.Errorf("after retry: Status = %+v, want follower in term 6", s)
			}
		})
	}
}

// TestAppendEntriesResetsElectionTimer checks the Followers rule: an
// AppendEntries from the current leader postpones the election, even if
// the log check fails, while a rejected one does not.
func TestAppendEntriesResetsElectionTimer(t *testing.T) {
	tests := []struct {
		name      string
		nodeTerm  int
		args      AppendEntriesArgs
		wantReset bool
	}{
		{"heartbeat", 0, AppendEntriesArgs{Term: 1, LeaderID: "n2"}, true},
		{"heartbeat in the same term", 2, AppendEntriesArgs{Term: 2, LeaderID: "n2"}, true},
		{"log mismatch", 0, AppendEntriesArgs{Term: 1, LeaderID: "n2", PrevLogIndex: 5, PrevLogTerm: 1}, true},
		{"with entries", 0, AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: []LogEntry{{Term: 1}}}, true},
		{"stale term", 2, AppendEntriesArgs{Term: 1, LeaderID: "n2"}, false},
		{"malformed", 2, AppendEntriesArgs{Term: 3, LeaderID: "n9"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &scriptedTransport{vote: denyAll}
			n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
			n.mu.Lock()
			if err := n.setTermAndVote(tt.nodeTerm, ""); err != nil {
				t.Fatal(err)
			}
			n.mu.Unlock()
			first, _ := clock.Next()
			clock.Advance(first.Sub(clock.Now()) - time.Millisecond)
			n.HandleAppendEntries(tt.args)

			next, _ := clock.Next()
			if reset := next.After(first); reset != tt.wantReset {
				t.Fatalf("election timer moved from %v to %v; want reset %v", first, next, tt.wantReset)
			}
			clock.Advance(time.Millisecond) // the original deadline
			n.WaitForRPCs()
			if started := tr.callCount() > 0; started == tt.wantReset {
				t.Errorf("at the original deadline: election started = %v, want %v", started, !tt.wantReset)
			}
		})
	}
}

// TestAppendEntriesMakesCandidateFollowLeader runs the §5.2 case end to
// end on a running candidate: the heartbeat of the leader that beat it
// makes it a follower whose next timeout is a full timeout away.
func TestAppendEntriesMakesCandidateFollowLeader(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock)
	if s := n.Status(); s.Role != Candidate || s.Term != 1 {
		t.Fatalf("Status = %+v, want candidate in term 1", s)
	}
	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2"}); !r.Success {
		t.Fatalf("heartbeat from the term's leader rejected: %+v", r)
	}
	if s := n.Status(); s.Role != Follower || s.Term != 1 || s.VotedFor != "n1" {
		t.Errorf("Status = %+v, want follower in term 1 that keeps its own vote", s)
	}
	next, _ := clock.Next()
	if d := next.Sub(clock.Now()); d < 100*time.Millisecond {
		t.Errorf("next election timeout in %v, want a full timeout (>= 100ms) after the heartbeat", d)
	}
}

// logTerms returns the terms of n's log entries after the sentinel, in the
// form nodeState.logTerms uses.
func logTerms(n *Node) []int {
	n.mu.Lock()
	defer n.mu.Unlock()
	var terms []int
	for _, e := range n.log[1:] {
		terms = append(terms, e.Term)
	}
	return terms
}

// fromLeader returns entries with the given terms whose commands name the
// leader and their position, e.g. "L1" for the first one, so a test can
// tell the leader's entries from the follower's own (which
// newNodeWithState gives nil commands).
func fromLeader(terms ...int) []LogEntry {
	entries := make([]LogEntry, len(terms))
	for i, term := range terms {
		entries[i] = LogEntry{Term: term, Command: []byte(fmt.Sprintf("L%d", i+1))}
	}
	return entries
}

// own returns entries with the given terms and nil commands, matching the
// follower's own entries built by newNodeWithState.
func own(terms ...int) []LogEntry {
	entries := make([]LogEntry, len(terms))
	for i, term := range terms {
		entries[i] = LogEntry{Term: term}
	}
	return entries
}

// TestAppendEntriesLogRules covers receiver rules 3–5 of Figure 2 on a
// follower in term 5 whose request has already passed rule 2: what is
// deleted, what is appended, and how far commitIndex moves.
func TestAppendEntriesLogRules(t *testing.T) {
	tests := []struct {
		name string
		// logTerms and commitIndex set up the follower.
		logTerms    []int
		commitIndex int
		args        AppendEntriesArgs // Term 5 and LeaderID n2 are filled in

		wantSuccess bool
		wantLog     []LogEntry // after the sentinel
		wantCommit  int
	}{
		// Rule 4: append new entries.
		{
			name:        "append to an empty log",
			args:        AppendEntriesArgs{PrevLogIndex: 0, PrevLogTerm: 0, Entries: fromLeader(1, 1)},
			wantSuccess: true,
			wantLog:     fromLeader(1, 1),
		},
		{
			name:        "append after the last entry",
			logTerms:    []int{1, 1, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 2, Entries: fromLeader(2, 5)},
			wantSuccess: true,
			wantLog:     append(own(1, 1, 2), fromLeader(2, 5)...),
		},
		{
			name:        "entries already in the log are kept, the rest appended",
			logTerms:    []int{1, 1, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 2, 5)},
			wantSuccess: true,
			wantLog:     append(own(1, 1, 2), fromLeader(1, 2, 5)[2:]...),
		},
		{
			name:        "a repeated request changes nothing",
			logTerms:    []int{1, 1, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 2)},
			wantSuccess: true,
			wantLog:     own(1, 1, 2),
		},
		{
			name:        "a delayed request with a prefix does not cut off later entries",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 0, PrevLogTerm: 0, Entries: fromLeader(1)},
			wantSuccess: true,
			wantLog:     own(1, 1, 2, 2),
		},
		{
			name:        "a heartbeat leaves a longer log alone",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1},
			wantSuccess: true,
			wantLog:     own(1, 1, 2, 2),
		},

		// Rule 3: delete a conflicting entry and all that follow it.
		{
			name:        "conflict at the first new entry truncates the suffix",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, Entries: fromLeader(3)},
			wantSuccess: true,
			wantLog:     append(own(1, 1), fromLeader(3)...),
		},
		{
			name:        "conflict after a matching entry",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 3, 3)},
			wantSuccess: true,
			wantLog:     append(own(1, 1), fromLeader(1, 3, 3)[1:]...),
		},
		{
			name:        "conflict with a longer suffix than the new entries",
			logTerms:    []int{1, 2, 2, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(3)},
			wantSuccess: true,
			wantLog:     append(own(1), fromLeader(3)...),
		},
		{
			name:        "conflict just above commitIndex is truncated",
			logTerms:    []int{1, 1, 2},
			commitIndex: 2,
			args:        AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, Entries: fromLeader(3)},
			wantSuccess: true,
			wantLog:     append(own(1, 1), fromLeader(3)...),
			wantCommit:  2,
		},
		{
			name:        "conflict with a committed entry is refused, log unchanged",
			logTerms:    []int{1, 1, 2},
			commitIndex: 3,
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 3), LeaderCommit: 3},
			wantSuccess: false,
			wantLog:     own(1, 1, 2),
			wantCommit:  3,
		},
		{
			name:        "conflict below commitIndex: nothing appended, rule 5 not run",
			logTerms:    []int{1, 1, 2, 2},
			commitIndex: 4,
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 3, 3, 3), LeaderCommit: 5},
			wantSuccess: false,
			wantLog:     own(1, 1, 2, 2),
			wantCommit:  4,
		},

		// Rule 5: commitIndex = min(leaderCommit, index of last new entry).
		{
			name:        "leader commit below the last new entry",
			args:        AppendEntriesArgs{Entries: fromLeader(1, 1, 1), LeaderCommit: 2},
			wantSuccess: true,
			wantLog:     fromLeader(1, 1, 1),
			wantCommit:  2,
		},
		{
			name:        "leader commit beyond the last new entry",
			args:        AppendEntriesArgs{Entries: fromLeader(1, 1), LeaderCommit: 5},
			wantSuccess: true,
			wantLog:     fromLeader(1, 1),
			wantCommit:  2,
		},
		{
			name:        "heartbeat commits up to prev log index, not an unchecked suffix",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 4},
			wantSuccess: true,
			wantLog:     own(1, 1, 2, 2),
			wantCommit:  2,
		},
		{
			name:        "delayed request with entries does not commit an unchecked suffix",
			logTerms:    []int{1, 1, 2, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 0, PrevLogTerm: 0, Entries: fromLeader(1), LeaderCommit: 4},
			wantSuccess: true,
			wantLog:     own(1, 1, 2, 2),
			wantCommit:  1,
		},
		{
			name:        "heartbeat commits the whole matching log",
			logTerms:    []int{1, 1, 2},
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 3},
			wantSuccess: true,
			wantLog:     own(1, 1, 2),
			wantCommit:  3,
		},
		{
			name:        "commitIndex does not decrease when min(...) is lower",
			logTerms:    []int{1, 1, 2},
			commitIndex: 3,
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3},
			wantSuccess: true,
			wantLog:     own(1, 1, 2),
			wantCommit:  3,
		},
		{
			name:        "commitIndex does not decrease when leader commit is lower",
			logTerms:    []int{1, 1, 2},
			commitIndex: 3,
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 2, Entries: fromLeader(5), LeaderCommit: 1},
			wantSuccess: true,
			wantLog:     append(own(1, 1, 2), fromLeader(5)...),
			wantCommit:  3,
		},
		{
			name:        "leader commit 0 leaves commitIndex 0",
			args:        AppendEntriesArgs{Entries: fromLeader(1)},
			wantSuccess: true,
			wantLog:     fromLeader(1),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newNodeWithState(t, nodeState{term: 5, votedFor: "n2", role: Follower,
				logTerms: tt.logTerms, commitIndex: tt.commitIndex})
			args := tt.args
			args.Term, args.LeaderID = 5, "n2"

			want := AppendEntriesReply{Term: 5, Success: tt.wantSuccess}
			if got := n.HandleAppendEntries(args); got != want {
				t.Errorf("reply = %+v, want %+v", got, want)
			}
			n.mu.Lock()
			gotLog := slices.Clone(n.log)
			commit, applied := n.commitIndex, n.lastApplied
			n.mu.Unlock()

			if gotLog[0].Term != 0 || gotLog[0].Command != nil {
				t.Errorf("sentinel = %+v, want {Term:0}", gotLog[0])
			}
			if !slices.EqualFunc(gotLog[1:], tt.wantLog, func(a, b LogEntry) bool {
				return a.Term == b.Term && bytes.Equal(a.Command, b.Command)
			}) {
				t.Errorf("log = %s, want %s", formatLog(gotLog[1:]), formatLog(tt.wantLog))
			}
			if commit != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", commit, tt.wantCommit)
			}
			if commit > len(gotLog)-1 {
				t.Errorf("commitIndex %d is past the last log index %d", commit, len(gotLog)-1)
			}
			if applied != 0 {
				t.Errorf("lastApplied = %d, want 0 until the apply loop (#8)", applied)
			}
			if s := n.Status(); s.Term != 5 || s.VotedFor != "n2" || s.Role != Follower {
				t.Errorf("Status = %+v, want follower in term 5 that voted for n2", s)
			}
			if p.saves != 0 {
				t.Errorf("SaveState called %d times, want 0 (term and vote do not change)", p.saves)
			}
			checkStoredEqualsLog(t, n)
		})
	}
}

// formatLog renders entries as term/command pairs for failure messages,
// e.g. [1 1 3:L1].
func formatLog(entries []LogEntry) string {
	parts := make([]string, len(entries))
	for i, e := range entries {
		parts[i] = fmt.Sprint(e.Term)
		if e.Command != nil {
			parts[i] += ":" + string(e.Command)
		}
	}
	return fmt.Sprint(parts)
}

// TestAppendEntriesCopiesEntries checks that the node keeps its own copy
// of the entries, both when it appends and when it truncates a conflicting
// suffix first: a caller that reuses args.Entries after the call, as a
// leader replicating from its own log may, does not change the follower's
// log.
func TestAppendEntriesCopiesEntries(t *testing.T) {
	tests := []struct {
		name     string
		logTerms []int
		prev     int // PrevLogIndex; PrevLogTerm is the follower's term there
		wantLog  []int
	}{
		{"append to an empty log", nil, 0, []int{1, 2}},
		{"truncate a conflicting suffix, then append", []int{1, 1, 1, 1}, 1, []int{1, 1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, _ := newNodeWithState(t, nodeState{term: 5, role: Follower, logTerms: tt.logTerms})
			prevTerm := 0
			if tt.prev > 0 {
				prevTerm = tt.logTerms[tt.prev-1]
			}
			entries := fromLeader(1, 2)
			args := AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: tt.prev, PrevLogTerm: prevTerm, Entries: entries}
			if r := n.HandleAppendEntries(args); !r.Success {
				t.Fatalf("reply = %+v, want success", r)
			}
			entries[0] = LogEntry{Term: 4, Command: []byte("changed")}
			entries[1].Term = 4
			if got := logTerms(n); !slices.Equal(got, tt.wantLog) {
				t.Errorf("log terms after the caller changed its slice = %v, want %v", got, tt.wantLog)
			}
		})
	}
}

// TestAppendEntriesTruncationKeepsOldSlices checks that deleting a
// conflicting suffix does not overwrite the deleted entries in place. A
// node that was leader may still have an AppendEntries in flight whose
// Entries are a slice of its old log (sendAppendEntriesTo); a new
// leader's request that truncates that log must not change what the old
// request carries. TestClusterDeposedLeaderEntriesInFlight covers the same
// case end to end, with real delays.
func TestAppendEntriesTruncationKeepsOldSlices(t *testing.T) {
	n, _ := newNodeWithState(t, nodeState{term: 5, role: Follower})
	n.mu.Lock()
	n.log = make([]LogEntry, 1, 8) // spare capacity, so an in-place write is possible
	seedLog(t, n, own(1, 2, 2)...)
	held := n.log[2:4] // what an in-flight request from this node might carry
	n.mu.Unlock()

	args := AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(3, 3)}
	if r := n.HandleAppendEntries(args); !r.Success {
		t.Fatalf("reply = %+v, want success", r)
	}
	if got, want := logTerms(n), []int{1, 3, 3}; !slices.Equal(got, want) {
		t.Fatalf("log terms = %v, want %v", got, want)
	}
	if held[0].Term != 2 || held[1].Term != 2 {
		t.Errorf("a slice of the old log changed to %s, want the deleted entries [2 2]", formatLog(held))
	}
}

// TestAppendEntriesRepairsDivergentFollower walks a follower through the
// requests a leader sends to repair a log that diverged under an earlier
// leader (§5.3, Figure 7 (f)-like case): rejected while PrevLogIndex is
// past the shared prefix, then accepted once it is at the last agreeing
// entry, which deletes the follower's conflicting suffix and appends the
// leader's entries in its place.
func TestAppendEntriesRepairsDivergentFollower(t *testing.T) {
	// The leader's log is [1 1 1 4 4 5]; the follower's diverged after
	// index 3 with entries of terms 2 and 3 that were never committed.
	leaderLog := append([]LogEntry{{}}, fromLeader(1, 1, 1, 4, 4, 5)...)
	n, _ := newNodeWithState(t, nodeState{term: 5, votedFor: "n2", role: Follower,
		logTerms: []int{1, 1, 1, 2, 2, 3, 3, 3}, commitIndex: 3})

	// The leader starts at its last index and backs off one entry at a
	// time, as handleAppendEntriesReply does (§5.3).
	var accepted int
	for next := len(leaderLog); next >= 1; next-- {
		prev := next - 1
		args := AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: prev,
			PrevLogTerm: leaderLog[prev].Term, Entries: leaderLog[next:], LeaderCommit: 5}
		if n.HandleAppendEntries(args).Success {
			accepted = prev
			break
		}
	}
	if accepted != 3 {
		t.Fatalf("first accepted PrevLogIndex = %d, want 3 (the last entry both logs share)", accepted)
	}
	if got, want := logTerms(n), []int{1, 1, 1, 4, 4, 5}; !slices.Equal(got, want) {
		t.Errorf("log terms = %v, want the leader's %v", got, want)
	}
	if s := n.Status(); s.CommitIndex != 5 {
		t.Errorf("CommitIndex = %d, want 5 (the leader's commit index)", s.CommitIndex)
	}
}
