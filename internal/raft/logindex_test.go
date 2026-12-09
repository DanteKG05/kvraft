package raft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"
)

// baseLog describes a log whose sentinel is at a non-zero index, which is
// what a node that had compacted its log (M5) would hold. Nothing builds
// such a node yet, so the tests below make one directly (newNodeWithBase).
type baseLog struct {
	base     int   // index of the sentinel; 0 is the log as it is today
	baseTerm int   // term of the entry at base, kept by the sentinel
	terms    []int // terms of the entries after the sentinel
	commit   int   // commitIndex, at least base
	term     int   // currentTerm, at least every term in the log
}

// newNodeWithBase returns a node that has never been started and holds the
// log bl describes. The entries have nil commands unless cmds is given,
// one per entry. Its Persister still holds the whole log, entries 1..base
// included (as a real one does until snapshots arrive, D016); the node's
// own log starts at base. cfg is used as given, apart from the Persister.
func newNodeWithBase(t *testing.T, cfg Config, bl baseLog, cmds ...string) (*Node, *recordingPersister) {
	t.Helper()
	p := &recordingPersister{}
	if err := p.MemoryPersister.SaveState(PersistentState{CurrentTerm: bl.term}); err != nil {
		t.Fatal(err)
	}
	stored := make([]LogEntry, 0, bl.base+len(bl.terms))
	for range bl.base {
		stored = append(stored, LogEntry{Term: bl.baseTerm})
	}
	entries := make([]LogEntry, len(bl.terms))
	for i, term := range bl.terms {
		entries[i] = LogEntry{Term: term}
		if i < len(cmds) {
			entries[i].Command = []byte(cmds[i])
		}
	}
	if err := p.MemoryPersister.AppendEntries(1, append(stored, entries...)); err != nil {
		t.Fatal(err)
	}
	cfg.Persister = p
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.baseIndex = bl.base
	n.log = append([]LogEntry{{Term: bl.baseTerm}}, entries...)
	n.commitIndex, n.lastApplied = bl.commit, bl.base
	return n, p
}

func mustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s did not panic", name)
		}
	}()
	f()
}

// TestLogIndexHelpers runs the index helpers on the log as it is today
// (sentinel at 0) and on one whose sentinel is at index 5, over every
// index from before the sentinel to past the end.
func TestLogIndexHelpers(t *testing.T) {
	tests := []struct {
		name string
		bl   baseLog
	}{
		{"sentinel at 0, empty", baseLog{term: 3}},
		{"sentinel at 0", baseLog{terms: []int{1, 1, 3}, term: 3}},
		{"sentinel at 5, empty", baseLog{base: 5, baseTerm: 2, commit: 5, term: 3}},
		{"sentinel at 5", baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 5, term: 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, _ := newNodeWithBase(t, validConfig(), tt.bl, "a", "b", "c")
			n.mu.Lock()
			defer n.mu.Unlock()

			last := tt.bl.base + len(tt.bl.terms)
			if got := n.lastLogIndex(); got != last {
				t.Errorf("lastLogIndex = %d, want %d", got, last)
			}
			wantLastTerm := tt.bl.baseTerm
			if len(tt.bl.terms) > 0 {
				wantLastTerm = tt.bl.terms[len(tt.bl.terms)-1]
			}
			if got := n.lastLogTerm(); got != wantLastTerm {
				t.Errorf("lastLogTerm = %d, want %d", got, wantLastTerm)
			}

			for index := -1; index <= last+1; index++ {
				var wantTerm int
				var wantOK bool
				switch {
				case index < tt.bl.base || index > last:
				case index == tt.bl.base:
					wantTerm, wantOK = tt.bl.baseTerm, true
				default:
					wantTerm, wantOK = tt.bl.terms[index-tt.bl.base-1], true
				}
				term, ok := n.termAt(index)
				if term != wantTerm || ok != wantOK {
					t.Errorf("termAt(%d) = (%d, %v), want (%d, %v)", index, term, ok, wantTerm, wantOK)
				}
				if got := n.matchesAt(index, wantTerm); index >= tt.bl.base && got != wantOK {
					t.Errorf("matchesAt(%d, %d) = %v, want %v", index, wantTerm, got, wantOK)
				}
			}

			// An entry after the sentinel is read by index, whatever the
			// sentinel's index is.
			for i := range tt.bl.terms {
				index := tt.bl.base + 1 + i
				if got, want := string(n.commandAt(index)), []string{"a", "b", "c"}[i]; got != want {
					t.Errorf("commandAt(%d) = %q, want %q", index, got, want)
				}
				entries := n.entriesFrom(index)
				if len(entries) != last-index+1 || cap(entries) != len(entries) {
					t.Errorf("entriesFrom(%d): len %d cap %d, want both %d", index, len(entries), cap(entries), last-index+1)
				}
				if len(entries) > 0 && entries[0].Term != tt.bl.terms[i] {
					t.Errorf("entriesFrom(%d)[0].Term = %d, want %d", index, entries[0].Term, tt.bl.terms[i])
				}
			}
			if got := n.entriesFrom(last + 1); got != nil {
				t.Errorf("entriesFrom(last+1) = %v, want nil", got)
			}

			// The sentinel is not an entry, and nothing before it is held.
			mustPanic(t, "commandAt(base)", func() { n.commandAt(tt.bl.base) })
			mustPanic(t, "commandAt(last+1)", func() { n.commandAt(last + 1) })
			mustPanic(t, "entriesFrom(base)", func() { n.entriesFrom(tt.bl.base) })
			mustPanic(t, "mustTermAt(base-1)", func() { n.mustTermAt(tt.bl.base - 1) })
			mustPanic(t, "mustTermAt(last+1)", func() { n.mustTermAt(last + 1) })
			mustPanic(t, "truncateLog(base)", func() { n.truncateLog(tt.bl.base) })
			mustPanic(t, "truncateLog(last+1)", func() { n.truncateLog(last + 1) })
		})
	}
}

// TestLogIndexAppendAndTruncate checks that appending and truncating work
// on indices, not positions, when the sentinel is at index 5.
func TestLogIndexAppendAndTruncate(t *testing.T) {
	n, _ := newNodeWithBase(t, validConfig(), baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 5, term: 3})
	n.mu.Lock()
	defer n.mu.Unlock()

	n.appendToLog(LogEntry{Term: 4}, LogEntry{Term: 4})
	if got := n.lastLogIndex(); got != 10 {
		t.Fatalf("lastLogIndex after appending 2 = %d, want 10", got)
	}
	held := n.entriesFrom(7) // what an in-flight request might carry
	n.truncateLog(8)         // deletes 8, 9, 10
	if got, want := n.lastLogIndex(), 7; got != want {
		t.Fatalf("lastLogIndex after truncateLog(8) = %d, want %d", got, want)
	}
	n.appendToLog(LogEntry{Term: 9})
	if got, want := n.mustTermAt(8), 9; got != want {
		t.Errorf("termAt(8) = %d, want %d", got, want)
	}
	if want := []int{3, 3, 4, 4}; len(held) != 4 || held[0].Term != want[0] || held[1].Term != want[1] || held[2].Term != want[2] || held[3].Term != want[3] {
		t.Errorf("a slice taken before the truncation changed to %s, want terms %v", formatLog(held), want)
	}
	if n.baseIndex != 5 || n.log[0].Term != 2 {
		t.Errorf("sentinel = (index %d, term %d), want (5, 2)", n.baseIndex, n.log[0].Term)
	}
}

// TestAppendEntriesOnLogWithBase runs the receiver's rules 2 to 5 on a
// follower whose log starts after index 5: the sentinel is the entry at
// index 5 with term 2, and the entries at 6, 7 and 8 have terms 2, 3 and 3.
// A request that names an index below the sentinel is checked only as far as
// the log can tell (matchesAt).
func TestAppendEntriesOnLogWithBase(t *testing.T) {
	const base, baseTerm = 5, 2
	held := []int{2, 3, 3} // terms at 6, 7, 8
	tests := []struct {
		name        string
		terms       []int // the follower's entries after the sentinel
		commit      int
		args        AppendEntriesArgs
		wantSuccess bool
		wantTerms   []int // the follower's entries after the sentinel afterwards
		wantCommit  int
		wantSaved   int // index of the one Persister write, or 0 for none
	}{
		{
			name: "heartbeat at the sentinel", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 5, PrevLogTerm: 2},
			wantSuccess: true, wantTerms: held, wantCommit: 6,
		},
		{
			name: "the sentinel's term is checked", terms: held, commit: 6,
			args:      AppendEntriesArgs{PrevLogIndex: 5, PrevLogTerm: 3},
			wantTerms: held, wantCommit: 6,
		},
		{
			name: "heartbeat inside the log", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 7, PrevLogTerm: 3},
			wantSuccess: true, wantTerms: held, wantCommit: 6,
		},
		{
			name: "wrong term inside the log", terms: held, commit: 6,
			args:      AppendEntriesArgs{PrevLogIndex: 7, PrevLogTerm: 2},
			wantTerms: held, wantCommit: 6,
		},
		{
			name: "prev past the last entry", terms: held, commit: 6,
			args:      AppendEntriesArgs{PrevLogIndex: 9, PrevLogTerm: 3},
			wantTerms: held, wantCommit: 6,
		},
		{
			name: "append after the last entry, commit follows the leader", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 8, PrevLogTerm: 3, Entries: fromLeader(5), LeaderCommit: 9},
			wantSuccess: true, wantTerms: []int{2, 3, 3, 5}, wantCommit: 9, wantSaved: 9,
		},
		{
			name: "append right after the sentinel", terms: nil, commit: 5,
			args:        AppendEntriesArgs{PrevLogIndex: 5, PrevLogTerm: 2, Entries: fromLeader(4, 4), LeaderCommit: 5},
			wantSuccess: true, wantTerms: []int{4, 4}, wantCommit: 5, wantSaved: 6,
		},
		{
			name: "a conflict above commitIndex deletes the suffix", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 7, PrevLogTerm: 3, Entries: fromLeader(4, 4)},
			wantSuccess: true, wantTerms: []int{2, 3, 4, 4}, wantCommit: 6, wantSaved: 8,
		},
		{
			name: "a conflict at commitIndex is refused", terms: held, commit: 6,
			args:      AppendEntriesArgs{PrevLogIndex: 5, PrevLogTerm: 2, Entries: fromLeader(3)},
			wantTerms: held, wantCommit: 6,
		},
		{
			name: "prev below the sentinel, heartbeat", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 2, PrevLogTerm: 1},
			wantSuccess: true, wantTerms: held, wantCommit: 6,
		},
		{
			name: "prev below the sentinel, every entry already held", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 1, Entries: fromLeader(1, 2, 2, 3, 3)},
			wantSuccess: true, wantTerms: held, wantCommit: 6,
		},
		{
			name: "prev below the sentinel, new entries after the held ones", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 1, Entries: fromLeader(1, 2, 2, 3, 3, 4)},
			wantSuccess: true, wantTerms: []int{2, 3, 3, 4}, wantCommit: 6, wantSaved: 9,
		},
		{
			name: "prev below the sentinel, entries end before it", terms: held, commit: 6,
			args:        AppendEntriesArgs{PrevLogIndex: 1, PrevLogTerm: 1, Entries: fromLeader(1, 1), LeaderCommit: 3},
			wantSuccess: true, wantTerms: held, wantCommit: 6,
		},
		{
			name: "prev below the sentinel, a conflict above commitIndex", terms: held, commit: 5,
			args:        AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 1, Entries: fromLeader(1, 2, 3, 3)},
			wantSuccess: true, wantTerms: []int{3, 3}, wantCommit: 5, wantSaved: 6,
		},
		{
			name: "prev below the sentinel, another term at the sentinel is refused", terms: held, commit: 5,
			args:      AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 1, Entries: fromLeader(1, 3)},
			wantTerms: held, wantCommit: 5,
		},
		{
			name: "prev below the sentinel, a conflict at commitIndex is refused", terms: held, commit: 6,
			args:      AppendEntriesArgs{PrevLogIndex: 3, PrevLogTerm: 1, Entries: fromLeader(1, 2, 3)},
			wantTerms: held, wantCommit: 6,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bl := baseLog{base: base, baseTerm: baseTerm, terms: tt.terms, commit: tt.commit, term: 5}
			n, p := newNodeWithBase(t, validConfig(), bl)
			args := tt.args
			args.Term, args.LeaderID = 5, "n2"

			want := AppendEntriesReply{Term: 5, Success: tt.wantSuccess}
			if got := n.HandleAppendEntries(args); got != want {
				t.Errorf("reply = %+v, want %+v", got, want)
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			gotTerms := make([]int, 0, len(n.log))
			for _, e := range n.log[1:] {
				gotTerms = append(gotTerms, e.Term)
			}
			if !slices.Equal(gotTerms, tt.wantTerms) {
				t.Errorf("log terms after the sentinel = %v, want %v", gotTerms, tt.wantTerms)
			}
			if n.baseIndex != base || n.log[0].Term != baseTerm {
				t.Errorf("sentinel = (index %d, term %d), want (%d, %d)", n.baseIndex, n.log[0].Term, base, baseTerm)
			}
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
			// The Persister stores the whole log, so what it holds after
			// index base must be what the node holds after its sentinel.
			stored, err := p.LoadLog()
			if err != nil {
				t.Fatal(err)
			}
			if len(stored) != base+len(n.log)-1 || !sameEntries(stored[base:], n.log[1:]) {
				t.Errorf("stored log from index %d = %s, node log = %s", base+1, formatLog(stored[min(base, len(stored)):]), formatLog(n.log[1:]))
			}
			var saves []int
			for _, s := range p.logSaves {
				saves = append(saves, s.from)
			}
			if tt.wantSaved == 0 && len(saves) != 0 || tt.wantSaved != 0 && !slices.Equal(saves, []int{tt.wantSaved}) {
				t.Errorf("log writes at indices %v, want %v", saves, tt.wantSaved)
			}
		})
	}
}

// TestLeaderRequestsOnLogWithBase checks the AppendEntries a leader builds
// from a log whose sentinel is at index 5, for each nextIndex a peer can be
// at: PrevLogIndex and PrevLogTerm name the entry before nextIndex, and
// Entries runs from nextIndex to the end. A peer whose nextIndex would need
// an entry below the sentinel gets nothing, since that needs a snapshot.
func TestLeaderRequestsOnLogWithBase(t *testing.T) {
	tests := []struct {
		next         int
		wantSent     bool
		wantPrev     int
		wantPrevTerm int
		wantEntries  []int // terms
	}{
		{next: 9, wantSent: true, wantPrev: 8, wantPrevTerm: 3, wantEntries: nil},
		{next: 8, wantSent: true, wantPrev: 7, wantPrevTerm: 3, wantEntries: []int{3}},
		{next: 7, wantSent: true, wantPrev: 6, wantPrevTerm: 2, wantEntries: []int{3, 3}},
		{next: 6, wantSent: true, wantPrev: 5, wantPrevTerm: 2, wantEntries: []int{2, 3, 3}}, // prev is the sentinel
		{next: 5, wantSent: false}, // prev is below the sentinel
		{next: 1, wantSent: false},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("nextIndex %d", tt.next), func(t *testing.T) {
			tr := &scriptedTransport{}
			cfg := validConfig()
			cfg.Transport = tr
			n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 6, term: 3})
			n.mu.Lock()
			n.role = Leader
			n.leaderCtx = context.Background()
			n.nextIndex = map[string]int{"n2": tt.next, "n3": 9}
			n.matchIndex = map[string]int{"n2": 0, "n3": 0}
			n.sendAppendEntriesTo("n2")
			n.mu.Unlock()
			n.WaitForRPCs()

			sent := tr.appendEntriesSent()
			if !tt.wantSent {
				if len(sent) != 0 {
					t.Fatalf("sent %+v, want nothing: the entries before nextIndex are compacted", sent)
				}
				return
			}
			if len(sent) != 1 {
				t.Fatalf("sent %d requests, want 1", len(sent))
			}
			args := sent[0]
			if args.PrevLogIndex != tt.wantPrev || args.PrevLogTerm != tt.wantPrevTerm {
				t.Errorf("(PrevLogIndex, PrevLogTerm) = (%d, %d), want (%d, %d)",
					args.PrevLogIndex, args.PrevLogTerm, tt.wantPrev, tt.wantPrevTerm)
			}
			var gotTerms []int
			for _, e := range args.Entries {
				gotTerms = append(gotTerms, e.Term)
			}
			if !slices.Equal(gotTerms, tt.wantEntries) {
				t.Errorf("Entries terms = %v, want %v", gotTerms, tt.wantEntries)
			}
			if args.LeaderCommit != 6 {
				t.Errorf("LeaderCommit = %d, want 6", args.LeaderCommit)
			}
		})
	}
}

// TestAdvanceCommitIndexOnLogWithBase checks the commit rule on a leader
// whose sentinel is at index 5: the majority index is turned into a term
// through the log, and one at or below the sentinel is never looked up.
func TestAdvanceCommitIndexOnLogWithBase(t *testing.T) {
	tests := []struct {
		name       string
		term       int
		match      map[string]int
		wantCommit int
	}{
		{"majority at 7, an entry of the current term", 3, map[string]int{"n2": 7, "n3": 0}, 7},
		{"majority at 7, an entry of an earlier term", 4, map[string]int{"n2": 7, "n3": 0}, 6},
		{"majority at 6", 3, map[string]int{"n2": 6, "n3": 6}, 6},
		{"majority at the sentinel", 3, map[string]int{"n2": 5, "n3": 5}, 6},
		{"majority below the sentinel", 3, map[string]int{"n2": 2, "n3": 0}, 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, _ := newNodeWithBase(t, validConfig(), baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 6, term: tt.term})
			n.mu.Lock()
			defer n.mu.Unlock()
			n.role = Leader
			n.nextIndex = map[string]int{"n2": 9, "n3": 9}
			n.matchIndex = tt.match
			n.advanceCommitIndex()
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
		})
	}
}

// TestSingleNodeOnLogWithBase runs a whole single-node cluster over a log
// whose sentinel is at index 5: it wins an election, appends its no-op at
// index 8, takes a proposal at index 9, and the apply loop hands the state
// machine indices 6 to 9 in order, with the commands that were stored at
// 6 and 7. WaitApplied tells a replaced entry from the proposed one at and
// after the sentinel, and says so when the entry is gone.
func TestSingleNodeOnLogWithBase(t *testing.T) {
	sm := &recordingSM{}
	cfg := validConfig()
	cfg.Peers = nil
	cfg.StateMachine = sm
	n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 1, terms: []int{1, 1}, commit: 5, term: 1}, "six", "seven")
	n.Start()
	t.Cleanup(n.Stop)
	if !cfg.Clock.(interface{ AdvanceToNext() bool }).AdvanceToNext() {
		t.Fatal("Start armed no election timer")
	}
	if s := n.Status(); s.Role != Leader || s.Term != 2 || s.LastLogIndex != 8 || s.LastLogTerm != 2 {
		t.Fatalf("Status = %+v, want the leader of term 2 with its no-op at index 8", s)
	}

	index, term, ok := n.Propose([]byte("nine"))
	if !ok || index != 9 || term != 2 {
		t.Fatalf("Propose = (%d, %d, %v), want (9, 2, true)", index, term, ok)
	}
	if err := waitFor(t, n, index, term); err != nil {
		t.Fatalf("WaitApplied(9, 2) = %v", err)
	}
	indices, cmds := sm.applied()
	if want := []int{6, 7, 8, 9}; !slices.Equal(indices, want) {
		t.Errorf("applied indices = %v, want %v", indices, want)
	}
	if want := []string{"six", "seven", "", "nine"}; !slices.Equal(cmds, want) {
		t.Errorf("applied commands = %q, want %q", cmds, want)
	}
	if err := waitFor(t, n, 5, 1); err != nil {
		t.Errorf("WaitApplied at the sentinel with its term = %v, want nil", err)
	}
	if err := waitFor(t, n, 5, 2); !errors.Is(err, ErrEntryReplaced) {
		t.Errorf("WaitApplied at the sentinel with another term = %v, want ErrEntryReplaced", err)
	}
	if err := waitFor(t, n, 4, 1); !errors.Is(err, ErrEntryCompacted) {
		t.Errorf("WaitApplied below the sentinel = %v, want ErrEntryCompacted", err)
	}
}

// TestLogWithBaseZeroIsTheLogOfToday checks that a node started from a
// Persister still has its sentinel at index 0, with the Persister's entries
// at their own indices.
func TestLogWithBaseZeroIsTheLogOfToday(t *testing.T) {
	p := &MemoryPersister{}
	if err := p.SaveState(PersistentState{CurrentTerm: 2}); err != nil {
		t.Fatal(err)
	}
	if err := p.AppendEntries(1, []LogEntry{{Term: 1, Command: []byte("a")}, {Term: 2, Command: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	cfg := validConfig()
	cfg.Persister = p
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.baseIndex != 0 || n.log[0].Term != 0 {
		t.Errorf("sentinel = (index %d, term %d), want (0, 0)", n.baseIndex, n.log[0].Term)
	}
	if got, want := n.lastLogIndex(), 2; got != want {
		t.Errorf("lastLogIndex = %d, want %d", got, want)
	}
	if got := n.commandAt(2); !bytes.Equal(got, []byte("b")) {
		t.Errorf("commandAt(2) = %q, want \"b\"", got)
	}
}
