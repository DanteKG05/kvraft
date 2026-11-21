package raft

import (
	"errors"
	"testing"
	"time"
)

// TestHandleAppendEntries covers the receiver rules a heartbeat needs:
// rule 1 (stale term), the All Servers rule for a higher term, a
// candidate stepping down for the leader of its term, and rule 2 (the log
// consistency check). Rules 3–5 are #6.
func TestHandleAppendEntries(t *testing.T) {
	// Every case's node has logTerms [1 1 2] (last index 3, last term 2).
	log112 := []int{1, 1, 2}
	tests := []struct {
		name string
		node voterState
		args AppendEntriesArgs

		want         AppendEntriesReply
		wantVotedFor string
		wantRole     Role
		wantSaved    bool
	}{
		{
			name:         "rule 1: stale term is rejected, nothing changes",
			node:         voterState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 4, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Follower,
		},
		{
			name:     "rule 1: a stale leader does not depose the current one",
			node:     voterState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:     AppendEntriesArgs{Term: 4, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Leader, wantVotedFor: "n1",
		},
		{
			name:         "same term heartbeat from the leader succeeds and keeps the vote",
			node:         voterState{term: 5, votedFor: "n2", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n2",
			wantRole:     Follower,
		},
		{
			name:         "same term: a vote for another candidate is kept too",
			node:         voterState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n3",
			wantRole:     Follower,
		},
		{
			name:      "higher term is adopted with no vote",
			node:      voterState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:      AppendEntriesArgs{Term: 7, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 7, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:         "candidate: the leader of its own term wins, candidate steps down",
			node:         voterState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5, Success: true},
			wantVotedFor: "n1",
			wantRole:     Follower,
		},
		{
			name:      "candidate: a leader of a higher term",
			node:      voterState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 6, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:      "leader: a leader of a higher term deposes it",
			node:      voterState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:      AppendEntriesReply{Term: 6, Success: true},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name:         "leader: a second leader of the same term is refused",
			node:         voterState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:         AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n1",
			wantRole:     Leader,
		},
		{
			name:     "rule 2: prev log index 0 matches the sentinel of an empty log",
			node:     voterState{term: 1, role: Follower},
			args:     AppendEntriesArgs{Term: 1, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0},
			want:     AppendEntriesReply{Term: 1, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log index 0 matches the sentinel of a longer log",
			node:     voterState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 0, PrevLogTerm: 0},
			want:     AppendEntriesReply{Term: 5, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: a match before the last entry",
			node:     voterState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 2, PrevLogTerm: 1},
			want:     AppendEntriesReply{Term: 5, Success: true},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log index past the end of the log",
			node:     voterState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 4, PrevLogTerm: 2},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:     "rule 2: prev log term differs",
			node:     voterState{term: 5, role: Follower, logTerms: log112},
			args:     AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 3},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:      "rule 2: a mismatch still adopts the higher term",
			node:      voterState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 9, PrevLogTerm: 6},
			want:      AppendEntriesReply{Term: 6},
			wantRole:  Follower,
			wantSaved: true,
		},
		{
			name: "entries are rejected until #6",
			node: voterState{term: 5, role: Follower, logTerms: log112},
			args: AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2,
				Entries: []LogEntry{{Term: 5, Command: []byte("x")}}},
			want:     AppendEntriesReply{Term: 5},
			wantRole: Follower,
		},
		{
			name:         "malformed: empty leader ID, higher term not adopted",
			node:         voterState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: ""},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: leader is not a peer",
			node:         voterState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n9"},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:         "malformed: leader is this node",
			node:         voterState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n1"},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
		{
			name:     "malformed: term 0",
			node:     voterState{role: Follower},
			args:     AppendEntriesArgs{Term: 0, LeaderID: "n2"},
			want:     AppendEntriesReply{Term: 0},
			wantRole: Follower,
		},
		{
			name:         "malformed: negative prev log index",
			node:         voterState{term: 5, votedFor: "n3", role: Candidate, logTerms: log112},
			args:         AppendEntriesArgs{Term: 9, LeaderID: "n2", PrevLogIndex: -1},
			want:         AppendEntriesReply{Term: 5},
			wantVotedFor: "n3",
			wantRole:     Candidate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newVoter(t, tt.node)
			if got := n.HandleAppendEntries(tt.args); got != tt.want {
				t.Errorf("reply = %+v, want %+v", got, tt.want)
			}
			s := n.Status()
			if s.Term != tt.want.Term || s.VotedFor != tt.wantVotedFor || s.Role != tt.wantRole {
				t.Errorf("after: (term, votedFor, role) = (%d, %q, %v), want (%d, %q, %v)",
					s.Term, s.VotedFor, s.Role, tt.want.Term, tt.wantVotedFor, tt.wantRole)
			}
			if want := len(tt.node.logTerms); s.LastLogIndex != want {
				t.Errorf("LastLogIndex = %d, want %d (the log must not change before #6)", s.LastLogIndex, want)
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
			n, p := newVoter(t, voterState{term: 5, votedFor: "n1", role: role})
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
		{"entries not yet accepted", 0, AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: []LogEntry{{Term: 1}}}, true},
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
