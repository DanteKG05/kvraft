package raft

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

// Tests of log persistence (DECISIONS.md D016): the Persister's log
// methods, restoring the log in NewNode, and the rule that the log is saved
// before the node changes it or replies about it.

// entry returns a log entry with the given term and command.
func entry(term int, cmd string) LogEntry {
	return LogEntry{Term: term, Command: []byte(cmd)}
}

func sameEntries(a, b []LogEntry) bool {
	return slices.EqualFunc(a, b, func(x, y LogEntry) bool {
		return x.Term == y.Term && bytes.Equal(x.Command, y.Command)
	})
}

// storedLog returns what p holds as the log, failing the test on error.
func storedLog(t *testing.T, p Persister) []LogEntry {
	t.Helper()
	got, err := p.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	return got
}

// checkStoredEqualsLog fails the test unless n's Persister holds exactly the
// entries n holds after the sentinel: the invariant on Node.log.
func checkStoredEqualsLog(t *testing.T, n *Node) {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if got, want := storedLog(t, n.persister), n.log[1:]; !sameEntries(got, want) {
		t.Errorf("stored log = %s, node log = %s", formatLog(got), formatLog(want))
	}
}

func TestMemoryPersisterLog(t *testing.T) {
	var p MemoryPersister
	if got := storedLog(t, &p); len(got) != 0 {
		t.Fatalf("LoadLog on an empty persister = %s, want nothing", formatLog(got))
	}

	steps := []struct {
		name    string
		from    int
		entries []LogEntry
		wantErr bool
		want    []LogEntry // the stored log afterwards
	}{
		{name: "first entries", from: 1, entries: []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c")},
			want: []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c")}},
		{name: "append after the end", from: 4, entries: []LogEntry{entry(2, "d")},
			want: []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c"), entry(2, "d")}},
		{name: "replace a suffix", from: 3, entries: []LogEntry{entry(3, "e")},
			want: []LogEntry{entry(1, "a"), entry(1, "b"), entry(3, "e")}},
		{name: "no entries only truncates", from: 3, entries: nil,
			want: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{name: "index 0 is the sentinel", from: 0, entries: []LogEntry{entry(1, "x")}, wantErr: true,
			want: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{name: "negative index", from: -1, entries: []LogEntry{entry(1, "x")}, wantErr: true,
			want: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{name: "a gap is refused", from: 4, entries: []LogEntry{entry(1, "x")}, wantErr: true,
			want: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{name: "a gap is refused even with no entries", from: 4, entries: nil, wantErr: true,
			want: []LogEntry{entry(1, "a"), entry(1, "b")}},
		{name: "rewrite everything", from: 1, entries: []LogEntry{entry(4, "z")},
			want: []LogEntry{entry(4, "z")}},
		{name: "delete everything", from: 1, entries: nil, want: nil},
	}
	for _, s := range steps {
		err := p.AppendEntries(s.from, s.entries)
		if (err != nil) != s.wantErr {
			t.Errorf("%s: AppendEntries(%d, %s) error = %v, want error: %v", s.name, s.from, formatLog(s.entries), err, s.wantErr)
		}
		if got := storedLog(t, &p); !sameEntries(got, s.want) {
			t.Errorf("%s: stored log = %s, want %s", s.name, formatLog(got), formatLog(s.want))
		}
	}
}

// TestMemoryPersisterLogCopies checks that the persister shares no memory
// with its callers, in either direction, commands included.
func TestMemoryPersisterLogCopies(t *testing.T) {
	var p MemoryPersister
	in := []LogEntry{entry(1, "abc"), entry(2, "def")}
	if err := p.AppendEntries(1, in); err != nil {
		t.Fatal(err)
	}
	// The caller reuses its slice and its command bytes.
	in[0].Term = 9
	in[1].Command[0] = 'X'
	if got, want := storedLog(t, &p), []LogEntry{entry(1, "abc"), entry(2, "def")}; !sameEntries(got, want) {
		t.Errorf("stored log changed with the caller's slice: %s, want %s", formatLog(got), formatLog(want))
	}

	// The caller changes what LoadLog returned.
	out := storedLog(t, &p)
	out[0].Term = 9
	out[1].Command[0] = 'Y'
	if got, want := storedLog(t, &p), []LogEntry{entry(1, "abc"), entry(2, "def")}; !sameEntries(got, want) {
		t.Errorf("stored log changed with a loaded slice: %s, want %s", formatLog(got), formatLog(want))
	}
}

// TestFilePersisterCannotStoreLog checks that FilePersister fails closed
// until it has a log file: it refuses entries and reports an empty log,
// which is true, since nothing can have been stored (D016).
func TestFilePersisterCannotStoreLog(t *testing.T) {
	p := NewFilePersister(statePath(t))
	if err := p.AppendEntries(1, []LogEntry{entry(1, "a")}); !errors.Is(err, errLogNotDurable) {
		t.Errorf("AppendEntries error = %v, want errLogNotDurable", err)
	}
	if got := storedLog(t, p); len(got) != 0 {
		t.Errorf("LoadLog = %s, want nothing", formatLog(got))
	}
}

// TestNodeOverFilePersisterRefusesEntries is what FilePersister's refusal
// means for a node: a follower does not claim entries it cannot keep, and a
// leader does not take a proposal. Voting and elections still work.
func TestNodeOverFilePersisterRefusesEntries(t *testing.T) {
	t.Run("follower", func(t *testing.T) {
		cfg := validConfig()
		cfg.Persister = NewFilePersister(statePath(t))
		cfg.Logger = slog.New(slog.DiscardHandler)
		n, err := NewNode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		args := AppendEntriesArgs{Term: 1, LeaderID: "n2", Entries: fromLeader(1)}
		if got, want := n.HandleAppendEntries(args), (AppendEntriesReply{Term: 1}); got != want {
			t.Errorf("reply to entries = %+v, want %+v", got, want)
		}
		if s := n.Status(); s.LastLogIndex != 0 {
			t.Errorf("LastLogIndex = %d, want 0", s.LastLogIndex)
		}
		heartbeat := AppendEntriesArgs{Term: 1, LeaderID: "n2"}
		if got, want := n.HandleAppendEntries(heartbeat), (AppendEntriesReply{Term: 1, Success: true}); got != want {
			t.Errorf("reply to a heartbeat = %+v, want %+v", got, want)
		}
	})
	t.Run("leader", func(t *testing.T) {
		n, clock := newTimedNode(t, nil, &scriptedTransport{vote: grantAll}, NewFilePersister(statePath(t)))
		fire(t, n, clock)
		if s := n.Status(); s.Role != Leader {
			t.Fatalf("Status = %+v, want leader", s)
		}
		if _, _, ok := n.Propose([]byte("x")); ok {
			t.Error("Propose succeeded although the entry cannot be stored")
		}
		if s := n.Status(); s.LastLogIndex != 0 || s.CommitIndex != 0 {
			t.Errorf("Status = %+v, want an empty log and nothing committed", s)
		}
	})
}

// restartCfg returns a Config whose node uses p, for building a node and,
// later, its restarted successor over the same Persister.
func restartCfg(p Persister) Config {
	cfg := validConfig()
	cfg.Persister = p
	cfg.Logger = slog.New(slog.DiscardHandler)
	return cfg
}

// TestRestartKeepsLog is TestRestartKeepsVote for the log: entries the
// node accepted, including a conflicting suffix it replaced, are there
// after a restart, while commitIndex and lastApplied start again at 0.
func TestRestartKeepsLog(t *testing.T) {
	p := &MemoryPersister{}
	before, err := NewNode(restartCfg(p))
	if err != nil {
		t.Fatal(err)
	}
	first := AppendEntriesArgs{Term: 2, LeaderID: "n2", Entries: []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c")}, LeaderCommit: 2}
	if r := before.HandleAppendEntries(first); !r.Success {
		t.Fatalf("first AppendEntries refused: %+v", r)
	}
	// A new leader replaces the uncommitted entry at index 3.
	second := AppendEntriesArgs{Term: 3, LeaderID: "n3", PrevLogIndex: 2, PrevLogTerm: 1, Entries: []LogEntry{entry(3, "d"), entry(3, "e")}}
	if r := before.HandleAppendEntries(second); !r.Success {
		t.Fatalf("second AppendEntries refused: %+v", r)
	}
	if s := before.Status(); s.CommitIndex != 2 {
		t.Fatalf("CommitIndex before the restart = %d, want 2", s.CommitIndex)
	}

	after, err := NewNode(restartCfg(p))
	if err != nil {
		t.Fatal(err)
	}
	want := []LogEntry{entry(1, "a"), entry(1, "b"), entry(3, "d"), entry(3, "e")}
	if got := after.Log(); !sameEntries(got, want) {
		t.Errorf("restarted log = %s, want %s", formatLog(got), formatLog(want))
	}
	s := after.Status()
	if s.Term != 3 || s.LastLogIndex != 4 || s.LastLogTerm != 3 {
		t.Errorf("restarted Status = %+v, want term 3 and a log ending at index 4, term 3", s)
	}
	if s.CommitIndex != 0 || s.LastApplied != 0 {
		t.Errorf("restarted (CommitIndex, LastApplied) = (%d, %d), want (0, 0): they are volatile", s.CommitIndex, s.LastApplied)
	}
	// The restarted node goes on from where it was: a request that follows on
	// from entry 4 matches, and one that follows on from a lost entry 5 does not.
	next := AppendEntriesArgs{Term: 3, LeaderID: "n3", PrevLogIndex: 4, PrevLogTerm: 3, Entries: []LogEntry{entry(3, "f")}, LeaderCommit: 5}
	if r := after.HandleAppendEntries(next); !r.Success {
		t.Errorf("AppendEntries after the entries it kept was refused: %+v", r)
	}
	if got := after.Status().CommitIndex; got != 5 {
		t.Errorf("CommitIndex = %d, want 5", got)
	}
	checkStoredEqualsLog(t, after)
}

// TestRestartedNodeDeniesVoteToShorterLog is why the log is persisted
// (§5.4.1): a node that acknowledged entries must not vote for a candidate
// that lacks them, or those entries could be committed on a majority and
// then overwritten. The control shows that a node that lost its log would
// grant the vote.
func TestRestartedNodeDeniesVoteToShorterLog(t *testing.T) {
	p := &MemoryPersister{}
	before, err := NewNode(restartCfg(p))
	if err != nil {
		t.Fatal(err)
	}
	args := AppendEntriesArgs{Term: 3, LeaderID: "n2", Entries: []LogEntry{entry(1, "a"), entry(2, "b"), entry(3, "c")}}
	if r := before.HandleAppendEntries(args); !r.Success {
		t.Fatalf("AppendEntries refused: %+v", r)
	}

	tests := []struct {
		name      string
		candidate RequestVoteArgs
		want      bool
	}{
		{"shorter log, same last term", RequestVoteArgs{Term: 4, CandidateID: "n3", LastLogIndex: 2, LastLogTerm: 3}, false},
		{"longer log, older last term", RequestVoteArgs{Term: 4, CandidateID: "n3", LastLogIndex: 9, LastLogTerm: 2}, false},
		{"empty log", RequestVoteArgs{Term: 4, CandidateID: "n3"}, false},
		{"same log", RequestVoteArgs{Term: 4, CandidateID: "n3", LastLogIndex: 3, LastLogTerm: 3}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			after, err := NewNode(restartCfg(p))
			if err != nil {
				t.Fatal(err)
			}
			if got := after.HandleRequestVote(tt.candidate).VoteGranted; got != tt.want {
				t.Errorf("VoteGranted = %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("control: a node with no log grants the vote", func(t *testing.T) {
		fresh, err := NewNode(restartCfg(&MemoryPersister{}))
		if err != nil {
			t.Fatal(err)
		}
		if !fresh.HandleRequestVote(tests[0].candidate).VoteGranted {
			t.Error("a node with an empty log denied a vote to a candidate with an empty-enough log; the test proves nothing")
		}
	})
}

// logLoadFailPersister fails LoadLog, to test NewNode's error path.
type logLoadFailPersister struct{ MemoryPersister }

func (*logLoadFailPersister) LoadLog() ([]LogEntry, error) {
	return nil, errors.New("log disk on fire")
}

func TestNewNodeLogLoadErrors(t *testing.T) {
	t.Run("LoadLog fails", func(t *testing.T) {
		n, err := NewNode(restartCfg(&logLoadFailPersister{}))
		if err == nil || !strings.Contains(err.Error(), "log disk on fire") || n != nil {
			t.Errorf("NewNode = (%v, %v), want nil node and the load error", n, err)
		}
	})
	corrupt := []struct {
		name    string
		term    int
		entries []LogEntry
		wantErr string
	}{
		{"entry of term 0", 2, []LogEntry{entry(1, "a"), entry(0, "b")}, "entry 2 has term 0"},
		{"terms decrease", 3, []LogEntry{entry(1, "a"), entry(3, "b"), entry(2, "c")}, "entry 3 has term 2 after an entry of term 3"},
		{"term above the stored term", 2, []LogEntry{entry(1, "a"), entry(3, "b")}, "entry 2 has term 3, above the stored term 2"},
	}
	for _, tt := range corrupt {
		t.Run(tt.name, func(t *testing.T) {
			p := &MemoryPersister{}
			if err := p.SaveState(PersistentState{CurrentTerm: tt.term}); err != nil {
				t.Fatal(err)
			}
			if err := p.AppendEntries(1, tt.entries); err != nil {
				t.Fatal(err)
			}
			n, err := NewNode(restartCfg(p))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) || n != nil {
				t.Errorf("NewNode = (%v, %v), want nil node and an error containing %q", n, err, tt.wantErr)
			}
		})
	}
	t.Run("a valid log is accepted, terms equal to the stored term included", func(t *testing.T) {
		p := &MemoryPersister{}
		_ = p.SaveState(PersistentState{CurrentTerm: 3})
		_ = p.AppendEntries(1, []LogEntry{entry(1, "a"), entry(1, "b"), entry(3, "c"), entry(3, "d")})
		if _, err := NewNode(restartCfg(p)); err != nil {
			t.Errorf("NewNode: %v", err)
		}
	})
}

// TestAppendEntriesLogSaveFailure covers the rule of D016 for followers: if
// the entries cannot be saved, the node replies Success false and changes
// nothing about its log or commitIndex, and the same request succeeds once
// the Persister recovers.
func TestAppendEntriesLogSaveFailure(t *testing.T) {
	tests := []struct {
		name string
		args AppendEntriesArgs
		// wantLog is the log after the retry succeeds.
		wantLog []LogEntry
	}{
		{
			name:    "append",
			args:    AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2, Entries: fromLeader(5), LeaderCommit: 4},
			wantLog: append(own(1, 1, 2), fromLeader(5)...),
		},
		{
			name:    "conflicting suffix",
			args:    AppendEntriesArgs{Term: 5, LeaderID: "n2", PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(3, 3), LeaderCommit: 3},
			wantLog: append(own(1), fromLeader(3, 3)...),
		},
		{
			name:    "higher term: the term is saved, the entries are not",
			args:    AppendEntriesArgs{Term: 6, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 2, Entries: fromLeader(6)},
			wantLog: append(own(1, 1, 2), fromLeader(6)...),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, p := newNodeWithState(t, nodeState{term: 5, role: Follower, logTerms: []int{1, 1, 2}, commitIndex: 1})
			p.failLog = errors.New("disk full")

			wantTerm := tt.args.Term
			if got, want := n.HandleAppendEntries(tt.args), (AppendEntriesReply{Term: wantTerm}); got != want {
				t.Errorf("reply = %+v, want %+v", got, want)
			}
			n.mu.Lock()
			gotLog, commit := slices.Clone(n.log[1:]), n.commitIndex
			n.mu.Unlock()
			if want := own(1, 1, 2); !sameEntries(gotLog, want) {
				t.Errorf("log = %s, want it unchanged: %s", formatLog(gotLog), formatLog(want))
			}
			if commit != 1 {
				t.Errorf("commitIndex = %d, want it unchanged at 1", commit)
			}
			checkStoredEqualsLog(t, n)
			if len(p.logSaves) != 0 {
				t.Errorf("%d log saves were recorded, want none", len(p.logSaves))
			}
			if s := n.Status(); s.Term != wantTerm {
				t.Errorf("Term = %d, want %d: a term that was saved is kept even if the entries were not", s.Term, wantTerm)
			}

			p.failLog = nil
			if got, want := n.HandleAppendEntries(tt.args), (AppendEntriesReply{Term: wantTerm, Success: true}); got != want {
				t.Errorf("retry reply = %+v, want %+v", got, want)
			}
			n.mu.Lock()
			gotLog = slices.Clone(n.log[1:])
			n.mu.Unlock()
			if !sameEntries(gotLog, tt.wantLog) {
				t.Errorf("log after the retry = %s, want %s", formatLog(gotLog), formatLog(tt.wantLog))
			}
			checkStoredEqualsLog(t, n)
		})
	}
}

// TestAppendEntriesSavesOnlyChanges checks what reaches the Persister: only
// the part of the request the log did not already have, from the first
// missing or conflicting index, and nothing for a heartbeat or a duplicate.
func TestAppendEntriesSavesOnlyChanges(t *testing.T) {
	n, p := newNodeWithState(t, nodeState{term: 5, role: Follower, logTerms: []int{1, 1, 2}})
	send := func(args AppendEntriesArgs) {
		t.Helper()
		args.Term, args.LeaderID = 5, "n2"
		if r := n.HandleAppendEntries(args); !r.Success {
			t.Fatalf("AppendEntries(%+v) refused", args)
		}
	}
	send(AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 2}) // heartbeat
	send(AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: own(1, 2)})
	if len(p.logSaves) != 0 {
		t.Fatalf("a heartbeat and a duplicate caused %d log saves, want none", len(p.logSaves))
	}
	// Indices 2 and 3 are already in the log (same terms); 4 and 5 are new.
	batch := fromLeader(1, 2, 2, 2)
	send(AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: batch})
	// Index 3 holds term 2 here, so a term 3 entry conflicts with it.
	send(AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1, Entries: fromLeader(3)})

	want := []logSave{
		{from: 4, entries: batch[2:]},
		{from: 3, entries: fromLeader(3)},
	}
	if len(p.logSaves) != len(want) {
		t.Fatalf("log saves = %+v, want %+v", p.logSaves, want)
	}
	for i, w := range want {
		if got := p.logSaves[i]; got.from != w.from || !sameEntries(got.entries, w.entries) {
			t.Errorf("log save %d = {from %d, %s}, want {from %d, %s}", i, got.from, formatLog(got.entries), w.from, formatLog(w.entries))
		}
	}
	checkStoredEqualsLog(t, n)
}

// TestProposePersistsBeforeSending checks the order D016 requires: by the
// time any peer receives an AppendEntries carrying the entry, the leader's
// Persister holds it, since the leader's own copy counts towards the
// majority.
func TestProposePersistsBeforeSending(t *testing.T) {
	var p *recordingPersister
	check := func(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if len(args.Entries) > 0 {
			last := args.PrevLogIndex + len(args.Entries)
			stored, err := p.MemoryPersister.LoadLog()
			if err != nil || len(stored) < last {
				t.Errorf("AppendEntries up to index %d was sent while the Persister held %d entries (err %v)", last, len(stored), err)
			}
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
	n, _, rp, _ := newLeader(t, check)
	p = rp

	for i, cmd := range []string{"set x", "set y"} {
		index, term, ok := n.Propose([]byte(cmd))
		if !ok || index != i+1 || term != 1 {
			t.Fatalf("Propose(%q) = (%d, %d, %v), want (%d, 1, true)", cmd, index, term, ok, i+1)
		}
		n.WaitForRPCs()
	}
	if len(p.logSaves) != 2 {
		t.Fatalf("log saves = %+v, want one per proposal", p.logSaves)
	}
	for i, cmd := range []string{"set x", "set y"} {
		if got := p.logSaves[i]; got.from != i+1 || !sameEntries(got.entries, []LogEntry{entry(1, cmd)}) {
			t.Errorf("log save %d = {from %d, %s}, want {from %d, [1:%s]}", i, got.from, formatLog(got.entries), i+1, cmd)
		}
	}
	checkStoredEqualsLog(t, n)
}

// TestProposeSaveFailure checks that a proposal whose entry cannot be saved
// is refused outright: not in the log, not sent, not counted towards a
// commit. After the Persister recovers the next proposal gets the index the
// failed one would have had.
func TestProposeSaveFailure(t *testing.T) {
	t.Run("three nodes", func(t *testing.T) {
		n, tr, p, _ := newLeader(t, acceptAll)
		sent := len(tr.appendEntriesSent())
		p.failLog = errors.New("disk full")

		if index, term, ok := n.Propose([]byte("x")); ok {
			t.Fatalf("Propose = (%d, %d, true), want ok false", index, term)
		}
		n.WaitForRPCs()
		if s := n.Status(); s.LastLogIndex != 0 || s.CommitIndex != 0 {
			t.Errorf("Status = %+v, want an empty log and nothing committed", s)
		}
		if got := len(tr.appendEntriesSent()); got != sent {
			t.Errorf("%d AppendEntries were sent for an entry that was not saved", got-sent)
		}
		checkStoredEqualsLog(t, n)

		p.failLog = nil
		if index, _, ok := n.Propose([]byte("y")); !ok || index != 1 {
			t.Errorf("Propose after recovery = (%d, _, %v), want index 1", index, ok)
		}
		n.WaitForRPCs()
		checkStoredEqualsLog(t, n)
	})
	t.Run("single node does not commit what it could not save", func(t *testing.T) {
		p := &recordingPersister{}
		n, clock := newTimedNode(t, nil, &scriptedTransport{vote: grantAll}, p)
		fire(t, n, clock)
		p.failLog = errors.New("disk full")
		if _, _, ok := n.Propose([]byte("x")); ok {
			t.Fatal("Propose succeeded although the entry could not be saved")
		}
		if s := n.Status(); s.CommitIndex != 0 || s.LastLogIndex != 0 {
			t.Errorf("Status = %+v, want nothing logged or committed", s)
		}
	})
}
