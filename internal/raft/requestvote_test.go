package raft

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// recordingPersister is a MemoryPersister that counts saves, so tests can
// check that the node saves exactly when its persistent state changes. If
// fail is set, SaveState returns it and stores nothing; failLog does the
// same for AppendEntries.
//
// The fields are not locked: the Node only calls SaveState and
// AppendEntries with its mutex held, and tests read or set them only while
// no handler is running (before the calls, or after wg.Wait). A test that
// calls them concurrently without a Node must add its own lock.
type recordingPersister struct {
	MemoryPersister
	saves    int
	fail     error
	logSaves []logSave // every successful AppendEntries, in order
	failLog  error
}

// logSave is one AppendEntries call a recordingPersister accepted.
type logSave struct {
	from    int
	entries []LogEntry
}

func (p *recordingPersister) AppendEntries(from int, entries []LogEntry) error {
	if p.failLog != nil {
		return p.failLog
	}
	if err := p.MemoryPersister.AppendEntries(from, entries); err != nil {
		return err
	}
	p.logSaves = append(p.logSaves, logSave{from: from, entries: cloneEntries(entries)})
	return nil
}

func (p *recordingPersister) SaveState(s PersistentState) error {
	if p.fail != nil {
		return p.fail
	}
	p.saves++
	return p.MemoryPersister.SaveState(s)
}

// loadFailPersister fails LoadState, to test NewNode's error path.
type loadFailPersister struct{}

func (loadFailPersister) SaveState(PersistentState) error { return nil }
func (loadFailPersister) LoadState() (PersistentState, error) {
	return PersistentState{}, errors.New("disk on fire")
}
func (loadFailPersister) AppendEntries(int, []LogEntry) error { return nil }
func (loadFailPersister) LoadLog() ([]LogEntry, error)        { return nil, nil }
func (loadFailPersister) SaveSnapshot(Snapshot) error         { return nil }
func (loadFailPersister) LoadSnapshot() (Snapshot, error)     { return Snapshot{}, nil }
func (loadFailPersister) CompactLog(int) error                { return nil }
func (loadFailPersister) InstallLogBase(int, int) error       { return nil }
func (loadFailPersister) LoadLogBase() (int, int, error)      { return 0, 0, nil }

var _ Persister = (*recordingPersister)(nil)

// nodeState is the part of a node a RequestVote or AppendEntries can
// read or change.
type nodeState struct {
	term        int
	votedFor    string
	role        Role
	logTerms    []int // terms of the entries after the sentinel
	commitIndex int   // at most len(logTerms)
}

// newNodeWithState returns node n1 in a 5-node cluster set to s, with a fresh
// recordingPersister holding s's term and vote. The node is never
// started, so a leader is set up by assigning its role rather than by
// winning an election (becomeLeader expects a running node). It still gets
// non-nil nextIndex and matchIndex, since Node keeps both non-nil exactly
// while it is leader; they hold only n2, which is all these tests read.
func newNodeWithState(t *testing.T, s nodeState) (*Node, *recordingPersister) {
	t.Helper()
	p := &recordingPersister{}
	// Seed through the embedded MemoryPersister so it is not counted as a
	// save by the node.
	if err := p.MemoryPersister.SaveState(PersistentState{CurrentTerm: s.term, VotedFor: s.votedFor}); err != nil {
		t.Fatal(err)
	}
	seeded := make([]LogEntry, len(s.logTerms))
	for i, term := range s.logTerms {
		seeded[i] = LogEntry{Term: term}
	}
	if err := p.MemoryPersister.AppendEntries(1, seeded); err != nil {
		t.Fatal(err)
	}
	cfg := validConfig()
	cfg.Peers = []string{"n2", "n3", "n4", "n5"}
	cfg.Persister = p
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	n.role = s.role
	if s.role == Leader {
		n.nextIndex = map[string]int{"n2": 1}
		n.matchIndex = map[string]int{"n2": 0}
	}
	n.commitIndex = s.commitIndex
	n.mu.Unlock()
	return n, p
}

// TestHandleRequestVote covers each RequestVote receiver rule of Figure 2
// and the "All Servers" rule for a higher term.
func TestHandleRequestVote(t *testing.T) {
	// Every case's node has logTerms [1 1 2] (last index 3, last term 2)
	// unless it says otherwise.
	log112 := []int{1, 1, 2}
	tests := []struct {
		name      string
		node      nodeState
		args      RequestVoteArgs
		wantReply RequestVoteReply
		// wantAfter is the node's term, vote and role after the call.
		wantAfter nodeState
		// wantSaved is whether the node had to save new persistent state.
		wantSaved bool
	}{
		// Receiver rule 1: reply false if term < currentTerm (§5.1).
		{
			name:      "stale term is denied",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 4, CandidateID: "n2", LastLogIndex: 9, LastLogTerm: 4},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},
		{
			name:      "stale term does not disturb a leader",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      RequestVoteArgs{Term: 3, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, votedFor: "n1", role: Leader},
		},

		// Receiver rule 2, first half: votedFor is null or candidateId
		// (§5.2).
		{
			name:      "same term, no vote yet, equal logs: granted",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: true},
			wantAfter: nodeState{term: 5, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "same term, already voted for this candidate: granted again without a save",
			node:      nodeState{term: 5, votedFor: "n2", role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: true},
			wantAfter: nodeState{term: 5, votedFor: "n2", role: Follower},
		},
		{
			name:      "same term, already voted for another candidate: denied",
			node:      nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 9, LastLogTerm: 4},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, votedFor: "n3", role: Follower},
		},
		{
			name:      "same term, candidate has voted for itself: denied and stays candidate",
			node:      nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, votedFor: "n1", role: Candidate},
		},
		{
			name:      "same term, leader: denied and stays leader",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, votedFor: "n1", role: Leader},
		},

		// All Servers: if RPC term T > currentTerm, set currentTerm = T and
		// convert to follower (§5.1). The vote from the old term is gone.
		{
			name:      "higher term clears the old vote and grants",
			node:      nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 6, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 6, VoteGranted: true},
			wantAfter: nodeState{term: 6, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "higher term with a stale log: term adopted, vote denied",
			node:      nodeState{term: 5, votedFor: "n3", role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 7, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 1},
			wantReply: RequestVoteReply{Term: 7, VoteGranted: false},
			wantAfter: nodeState{term: 7, votedFor: "", role: Follower},
			wantSaved: true,
		},
		{
			name:      "higher term makes a leader step down",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      RequestVoteArgs{Term: 6, CandidateID: "n2", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 6, VoteGranted: true},
			wantAfter: nodeState{term: 6, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "higher term makes a candidate step down even if the vote is denied",
			node:      nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: log112},
			args:      RequestVoteArgs{Term: 6, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 1},
			wantReply: RequestVoteReply{Term: 6, VoteGranted: false},
			wantAfter: nodeState{term: 6, votedFor: "", role: Follower},
			wantSaved: true,
		},

		// Receiver rule 2, second half: candidate's log is at least as
		// up-to-date as the receiver's (§5.4.1). Node's last entry: index 3,
		// term 2.
		{
			name:      "later last term wins even with a shorter log",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 1, LastLogTerm: 3},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: true},
			wantAfter: nodeState{term: 5, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "earlier last term loses even with a longer log",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 10, LastLogTerm: 1},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},
		{
			name:      "same last term, shorter log: denied",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 2, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},
		{
			name:      "same last term, longer log: granted",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 4, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: true},
			wantAfter: nodeState{term: 5, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "both logs hold only the sentinel: granted",
			node:      nodeState{term: 0, role: Follower},
			args:      RequestVoteArgs{Term: 1, CandidateID: "n2", LastLogIndex: 0, LastLogTerm: 0},
			wantReply: RequestVoteReply{Term: 1, VoteGranted: true},
			wantAfter: nodeState{term: 1, votedFor: "n2", role: Follower},
			wantSaved: true,
		},
		{
			name:      "candidate with an empty log against a non-empty one: denied",
			node:      nodeState{term: 5, role: Follower, logTerms: []int{1}},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogIndex: 0, LastLogTerm: 0},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},

		// Malformed requests: denied without adopting their term.
		{
			name:      "empty candidate ID",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader, logTerms: log112},
			args:      RequestVoteArgs{Term: 9, CandidateID: "", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, votedFor: "n1", role: Leader},
		},
		{
			name:      "candidate outside the cluster",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 9, CandidateID: "n9", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},
		{
			name:      "candidate is the node itself",
			node:      nodeState{term: 5, role: Follower, logTerms: log112},
			args:      RequestVoteArgs{Term: 9, CandidateID: "n1", LastLogIndex: 3, LastLogTerm: 2},
			wantReply: RequestVoteReply{Term: 5, VoteGranted: false},
			wantAfter: nodeState{term: 5, role: Follower},
		},
		{
			name:      "term 0 on a fresh node",
			node:      nodeState{term: 0, role: Follower},
			args:      RequestVoteArgs{Term: 0, CandidateID: "n2"},
			wantReply: RequestVoteReply{Term: 0, VoteGranted: false},
			wantAfter: nodeState{term: 0, role: Follower},
		},
		{
			name:      "negative term",
			node:      nodeState{term: 0, role: Follower},
			args:      RequestVoteArgs{Term: -3, CandidateID: "n2"},
			wantReply: RequestVoteReply{Term: 0, VoteGranted: false},
			wantAfter: nodeState{term: 0, role: Follower},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newNodeWithState(t, tt.node)

			if got := n.HandleRequestVote(tt.args); got != tt.wantReply {
				t.Errorf("reply = %+v, want %+v", got, tt.wantReply)
			}

			s := n.Status()
			if s.Term != tt.wantAfter.term || s.VotedFor != tt.wantAfter.votedFor || s.Role != tt.wantAfter.role {
				t.Errorf("after: (term, votedFor, role) = (%d, %q, %v), want (%d, %q, %v)",
					s.Term, s.VotedFor, s.Role, tt.wantAfter.term, tt.wantAfter.votedFor, tt.wantAfter.role)
			}
			// Leader-only state exists only on a leader (Node invariant), so
			// a node that stepped down has dropped it.
			n.mu.Lock()
			nextIndex, matchIndex := n.nextIndex, n.matchIndex
			n.mu.Unlock()
			if s.Role != Leader && (nextIndex != nil || matchIndex != nil) {
				t.Errorf("%v has leader state: nextIndex=%v matchIndex=%v", s.Role, nextIndex, matchIndex)
			}
			// The log is never touched by RequestVote.
			if want := len(tt.node.logTerms); s.LastLogIndex != want {
				t.Errorf("LastLogIndex = %d, want %d (log must not change)", s.LastLogIndex, want)
			}

			wantSaves := 0
			if tt.wantSaved {
				wantSaves = 1
			}
			if p.saves != wantSaves {
				t.Errorf("SaveState called %d times, want %d", p.saves, wantSaves)
			}
			// Whatever happened, the persisted state matches the node.
			stored, _ := p.LoadState()
			if want := (PersistentState{CurrentTerm: s.Term, VotedFor: s.VotedFor}); stored != want {
				t.Errorf("persisted %+v, node has %+v", stored, want)
			}
		})
	}
}

// TestHandleRequestVoteSaveFailure checks that a node that cannot persist
// changes nothing and denies the vote, whether the request would have
// raised its term, granted a vote, or both.
func TestHandleRequestVoteSaveFailure(t *testing.T) {
	tests := []struct {
		name string
		node nodeState
		args RequestVoteArgs
		// wantRetry is the reply once storage works again.
		wantRetry RequestVoteReply
	}{
		{
			name:      "grant in the current term",
			node:      nodeState{term: 5, role: Follower},
			args:      RequestVoteArgs{Term: 5, CandidateID: "n2"},
			wantRetry: RequestVoteReply{Term: 5, VoteGranted: true},
		},
		{
			name:      "higher term, grant",
			node:      nodeState{term: 5, votedFor: "n1", role: Leader},
			args:      RequestVoteArgs{Term: 6, CandidateID: "n2"},
			wantRetry: RequestVoteReply{Term: 6, VoteGranted: true},
		},
		{
			name:      "higher term, stale log",
			node:      nodeState{term: 5, votedFor: "n1", role: Candidate, logTerms: []int{5}},
			args:      RequestVoteArgs{Term: 6, CandidateID: "n2"},
			wantRetry: RequestVoteReply{Term: 6, VoteGranted: false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newNodeWithState(t, tt.node)
			p.fail = errors.New("disk full")

			want := RequestVoteReply{Term: tt.node.term, VoteGranted: false}
			if got := n.HandleRequestVote(tt.args); got != want {
				t.Errorf("reply = %+v, want %+v", got, want)
			}
			s := n.Status()
			if s.Term != tt.node.term || s.VotedFor != tt.node.votedFor || s.Role != tt.node.role {
				t.Errorf("after: (term, votedFor, role) = (%d, %q, %v), want unchanged (%d, %q, %v)",
					s.Term, s.VotedFor, s.Role, tt.node.term, tt.node.votedFor, tt.node.role)
			}
			// Storage still holds the last successful save, which the node
			// still matches (D008).
			wantStored := PersistentState{CurrentTerm: tt.node.term, VotedFor: tt.node.votedFor}
			if stored, _ := p.LoadState(); stored != wantStored {
				t.Errorf("persisted %+v after failed save, want unchanged %+v", stored, wantStored)
			}

			// Once storage recovers, the same request succeeds: the failed
			// attempt left no half-applied state behind.
			p.fail = nil
			if got := n.HandleRequestVote(tt.args); got != tt.wantRetry {
				t.Errorf("retry reply = %+v, want %+v", got, tt.wantRetry)
			}
			if p.saves != 1 {
				t.Errorf("retry: %d saves, want 1", p.saves)
			}
		})
	}
}

// TestRestartKeepsVote is the reason the vote is persisted (§5.2): a node
// that votes, crashes and restarts in the same term must not vote again
// for someone else.
func TestRestartKeepsVote(t *testing.T) {
	p := &MemoryPersister{}
	cfg := validConfig()
	cfg.Persister = p
	cfg.Logger = slog.New(slog.DiscardHandler)

	before, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r := before.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.VoteGranted {
		t.Fatalf("first vote not granted: %+v", r)
	}

	// "Restart": a new Node over the same Persister.
	after, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s := after.Status(); s.Term != 4 || s.VotedFor != "n2" || s.Role != Follower {
		t.Errorf("restarted node: (term, votedFor, role) = (%d, %q, %v), want (4, \"n2\", follower)", s.Term, s.VotedFor, s.Role)
	}
	if r := after.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n3"}); r.VoteGranted {
		t.Error("restarted node voted twice in term 4")
	}
	if r := after.HandleRequestVote(RequestVoteArgs{Term: 4, CandidateID: "n2"}); !r.VoteGranted {
		t.Error("restarted node refused to repeat its vote for n2 in term 4")
	}
}

func TestNewNodeLoadErrors(t *testing.T) {
	t.Run("LoadState fails", func(t *testing.T) {
		cfg := validConfig()
		cfg.Persister = loadFailPersister{}
		n, err := NewNode(cfg)
		if err == nil || !strings.Contains(err.Error(), "disk on fire") || n != nil {
			t.Errorf("NewNode = (%v, %v), want nil node and the load error", n, err)
		}
	})
	corrupt := []struct {
		name    string
		state   PersistentState
		wantErr string
	}{
		{"negative term", PersistentState{CurrentTerm: -1}, "negative term -1"},
		{"vote in term 0", PersistentState{VotedFor: "n2"}, `vote for "n2" in term 0`},
	}
	for _, tt := range corrupt {
		t.Run(tt.name, func(t *testing.T) {
			p := &MemoryPersister{}
			_ = p.SaveState(tt.state)
			cfg := validConfig()
			cfg.Persister = p
			n, err := NewNode(cfg)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) || n != nil {
				t.Errorf("NewNode = (%v, %v), want nil node and an error containing %q", n, err, tt.wantErr)
			}
		})
	}
}

// TestHandleRequestVoteConcurrent has four candidates ask one node for its
// vote in the same new term at once. Exactly one may win it (§5.2), and
// -race checks the handler's locking.
func TestHandleRequestVoteConcurrent(t *testing.T) {
	candidates := []string{"n2", "n3", "n4", "n5"}
	for round := 0; round < 50; round++ {
		n, p := newNodeWithState(t, nodeState{term: 1, role: Follower})
		term := 2 + round
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			winners []string
		)
		for _, c := range candidates {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := n.HandleRequestVote(RequestVoteArgs{Term: term, CandidateID: c})
				if r.Term != term {
					t.Errorf("%s got reply term %d, want %d", c, r.Term, term)
				}
				if r.VoteGranted {
					mu.Lock()
					winners = append(winners, c)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()

		if len(winners) != 1 {
			t.Fatalf("round %d: votes granted to %v, want exactly one candidate", round, winners)
		}
		if s := n.Status(); s.VotedFor != winners[0] || s.Term != term {
			t.Errorf("round %d: node has (term %d, votedFor %q), want (%d, %q)", round, s.Term, s.VotedFor, term, winners[0])
		}
		if p.saves != 1 {
			t.Errorf("round %d: %d saves, want 1 (term and vote saved together)", round, p.saves)
		}
	}
}

// TestHandleRequestVoteLogs checks that vote decisions are logged with the
// node, term and role attributes AGENTS.md asks for.
func TestHandleRequestVoteLogs(t *testing.T) {
	var buf bytes.Buffer
	cfg := validConfig()
	cfg.Logger = slog.New(slog.NewJSONHandler(&buf, nil))
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.HandleRequestVote(RequestVoteArgs{Term: 3, CandidateID: "n2"})

	out := buf.String()
	for _, want := range []string{
		`"msg":"adopted higher term"`, `"old_term":0`,
		`"msg":"granted vote"`, `"node":"n1"`, `"term":3`, `"role":"follower"`, `"candidate":"n2"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log output %q does not contain %s", out, want)
		}
	}
}

// TestSetTermAndVotePanicsOnLowerTerm checks the guard against a caller
// moving currentTerm backwards (§5.1: terms only increase).
func TestSetTermAndVotePanicsOnLowerTerm(t *testing.T) {
	n, _ := newNodeWithState(t, nodeState{term: 5})
	defer func() {
		if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), "would lower currentTerm 5") {
			t.Errorf("recover() = %v, want a panic about lowering currentTerm", r)
		}
	}()
	n.mu.Lock()
	defer n.mu.Unlock()
	_ = n.setTermAndVote(4, "")
}
