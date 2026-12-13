package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Tests of snapshots and log compaction on single nodes (#72). The cluster
// tests are in snapshot_cluster_test.go.

// snapshotRecorder is a Persister that records, in order, the calls that
// save a snapshot and compact the log, and can make either fail.
type snapshotRecorder struct {
	Persister
	calls                 []string // "save 3", "compact 3"; read after Stop
	failSave, failCompact bool
}

func (p *snapshotRecorder) SaveSnapshot(s Snapshot) error {
	p.calls = append(p.calls, fmt.Sprintf("save %d", s.LastIncludedIndex))
	if p.failSave {
		return errors.New("disk full")
	}
	return p.Persister.SaveSnapshot(s)
}

func (p *snapshotRecorder) CompactLog(index int) error {
	p.calls = append(p.calls, fmt.Sprintf("compact %d", index))
	if p.failCompact {
		return errors.New("disk full")
	}
	return p.Persister.CompactLog(index)
}

// startSnapshottingLeader starts a one-node cluster over sm and p that takes
// a snapshot every threshold entries, and elects it.
func startSnapshottingLeader(t *testing.T, sm StateMachine, p Persister, threshold int) *Node {
	t.Helper()
	cfg := validConfig()
	cfg.Peers = nil
	cfg.StateMachine = sm
	cfg.Persister = p
	cfg.SnapshotThreshold = threshold
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	if !cfg.Clock.(interface{ AdvanceToNext() bool }).AdvanceToNext() {
		t.Fatal("Start armed no election timer")
	}
	return n
}

// proposeApplied proposes each command and waits until it is applied. A
// snapshot due at an earlier entry has been taken by then, since the apply
// loop takes it before it applies the next one.
func proposeApplied(t *testing.T, n *Node, cmds ...string) {
	t.Helper()
	for _, c := range cmds {
		index, term, ok := n.Propose([]byte(c))
		if !ok {
			t.Fatalf("Propose(%q) refused", c)
		}
		if err := waitFor(t, n, index, term); err != nil {
			t.Fatalf("WaitApplied(%d): %v", index, err)
		}
	}
}

// snapshotPersisters are the two Persisters, each with a way to open its
// storage again as a restarted process would.
var snapshotPersisters = []struct {
	name string
	new  func(t *testing.T) (p Persister, reopen func() Persister)
}{
	{"memory", func(*testing.T) (Persister, func() Persister) {
		p := &MemoryPersister{}
		return p, func() Persister { return p }
	}},
	{"file", func(t *testing.T) (Persister, func() Persister) {
		path := statePath(t)
		open := func() Persister {
			p := NewFilePersister(path)
			t.Cleanup(func() { _ = p.Close() })
			return p
		}
		return open(), open
	}},
}

func checkBase(t *testing.T, p Persister, want int) {
	t.Helper()
	base, _, err := p.LoadLogBase()
	if err != nil || base != want {
		t.Errorf("LoadLogBase = (%d, %v), want %d", base, err, want)
	}
}

// TestSnapshotCompactsAndRestarts runs a node past its threshold twice, then
// builds a new node over the same storage: it restores the state machine from
// the snapshot and applies only the entries after it.
func TestSnapshotCompactsAndRestarts(t *testing.T) {
	for _, tt := range snapshotPersisters {
		t.Run(tt.name, func(t *testing.T) {
			p, reopen := tt.new(t)
			n := startSnapshottingLeader(t, &recordingSM{}, p, 3)
			// The no-op at index 1, then "a" to "g" at 2 to 8.
			proposeApplied(t, n, "a", "b", "c", "d", "e", "f", "g")
			n.Stop()

			snap, err := p.LoadSnapshot()
			if err != nil || snap.LastIncludedIndex != 6 || snap.LastIncludedTerm != 1 {
				t.Fatalf("LoadSnapshot = (%+v, %v), want index 6 of term 1", snap, err)
			}
			checkBase(t, p, 6)
			if got := len(n.Log()); got != 2 {
				t.Errorf("the node holds %d entries, want the 2 after index 6", got)
			}
			if s := n.Status(); s.LastLogIndex != 8 || s.LastApplied != 8 {
				t.Errorf("Status = %+v, want LastLogIndex and LastApplied 8", s)
			}

			sm := &recordingSM{}
			restarted := startSnapshottingLeader(t, sm, reopen(), 3)
			proposeApplied(t, restarted, "h")
			indices, cmds := sm.applied()
			if want := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}; !slices.Equal(indices, want) {
				t.Errorf("state holds indices %v, want %v", indices, want)
			}
			if want := []string{"", "a", "b", "c", "d", "e", "f", "g", "", "h"}; !slices.Equal(cmds, want) {
				t.Errorf("state holds %q, want %q", cmds, want)
			}
			restarted.Stop()
			if want := []int{7, 8, 9, 10}; !slices.Equal(sm.calls, want) {
				t.Errorf("Apply was called for %v, want %v: the rest comes from the snapshot", sm.calls, want)
			}
		})
	}
}

// TestNoSnapshotWithoutThreshold checks that zero means no snapshots.
func TestNoSnapshotWithoutThreshold(t *testing.T) {
	p := &snapshotRecorder{Persister: &MemoryPersister{}}
	n := startSnapshottingLeader(t, &recordingSM{}, p, 0)
	proposeApplied(t, n, "a", "b", "c", "d", "e")
	n.Stop()
	if len(p.calls) != 0 {
		t.Errorf("persister calls = %v, want none", p.calls)
	}
}

// TestSnapshotSavedBeforeLogCompacted checks the order of the two writes, and
// that a failure of either leaves the log whole, is retried only a threshold
// later, and leaves storage a restart accepts.
func TestSnapshotSavedBeforeLogCompacted(t *testing.T) {
	tests := []struct {
		name                  string
		failSave, failCompact bool
		calls                 []string
		base, snapshot        int
	}{
		{name: "both succeed", calls: []string{"save 3", "compact 3", "save 6", "compact 6"}, base: 6, snapshot: 6},
		{name: "save fails", failSave: true, calls: []string{"save 3", "save 6"}},
		// The state a crash between the two writes leaves: a snapshot that
		// overlaps a log that was never compacted.
		{name: "compaction fails", failCompact: true,
			calls: []string{"save 3", "compact 3", "save 6", "compact 6"}, snapshot: 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stored := &MemoryPersister{}
			p := &snapshotRecorder{Persister: stored, failSave: tt.failSave, failCompact: tt.failCompact}
			n := startSnapshottingLeader(t, &recordingSM{}, p, 3)
			proposeApplied(t, n, "a", "b", "c", "d", "e", "f")
			n.Stop()

			if !slices.Equal(p.calls, tt.calls) {
				t.Errorf("persister calls = %v, want %v", p.calls, tt.calls)
			}
			checkBase(t, stored, tt.base)
			if got := len(n.Log()); got != 7-tt.base {
				t.Errorf("the node holds %d entries, want %d", got, 7-tt.base)
			}
			snap, err := stored.LoadSnapshot()
			if err != nil || snap.LastIncludedIndex != tt.snapshot {
				t.Errorf("stored snapshot ends at %d (%v), want %d", snap.LastIncludedIndex, err, tt.snapshot)
			}

			sm := &recordingSM{}
			restarted := startSnapshottingLeader(t, sm, stored, 0)
			proposeApplied(t, restarted, "g")
			if _, cmds := sm.applied(); !slices.Equal(cmds, []string{"", "a", "b", "c", "d", "e", "f", "", "g"}) {
				t.Errorf("after a restart the state holds %q", cmds)
			}
		})
	}
}

// TestRestartDoesNotCompactOnALoadedSnapshot checks D025's rule: a snapshot
// found at startup may not be durable yet, so no entry is discarded until the
// node has saved a snapshot itself.
func TestRestartDoesNotCompactOnALoadedSnapshot(t *testing.T) {
	stored := &MemoryPersister{}
	first := startSnapshottingLeader(t, &recordingSM{},
		&snapshotRecorder{Persister: stored, failCompact: true}, 3)
	proposeApplied(t, first, "a", "b") // indices 2 and 3: a snapshot at 3
	first.Stop()

	p := &snapshotRecorder{Persister: stored}
	n := startSnapshottingLeader(t, &recordingSM{}, p, 3)
	// The no-op is index 4 and "c" and "d" are 5 and 6, where the next
	// snapshot is due.
	proposeApplied(t, n, "c", "d", "e")
	n.Stop()
	if want := []string{"save 6", "compact 6"}; !slices.Equal(p.calls, want) {
		t.Errorf("persister calls after the restart = %v, want %v", p.calls, want)
	}
}

// TestNewNodeRestoresSnapshot covers how a snapshot and a log can lie when a
// node starts: the log not compacted, compacted to the snapshot, or compacted
// to an earlier index.
func TestNewNodeRestoresSnapshot(t *testing.T) {
	tests := []struct {
		name            string
		base, snapshot  int
		lastLog, lastTm int
	}{
		{"log not compacted", 0, 3, 5, 3},
		{"compacted to before the snapshot", 2, 3, 5, 3},
		{"compacted to the snapshot", 3, 3, 5, 3},
		{"no entry left", 5, 5, 5, 3},
	}
	terms := []int{1, 1, 2, 3, 3} // the terms of entries 1 to 5
	for _, pt := range snapshotPersisters {
		for _, tt := range tests {
			t.Run(pt.name+"/"+tt.name, func(t *testing.T) {
				p, reopen := pt.new(t)
				if err := p.SaveState(PersistentState{CurrentTerm: 3}); err != nil {
					t.Fatal(err)
				}
				for i, term := range terms {
					mustAppend(t, p, i+1, LogEntry{Term: term})
				}
				state := (&recordingSM{indices: []int{tt.snapshot}, cmds: []string{"state"}}).Snapshot()
				mustSaveSnapshot(t, p, Snapshot{LastIncludedIndex: tt.snapshot, LastIncludedTerm: terms[tt.snapshot-1], Data: state})
				mustCompact(t, p, tt.base)

				sm := &recordingSM{}
				cfg := validConfig()
				cfg.StateMachine = sm
				cfg.Persister = reopen()
				n, err := NewNode(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if indices, cmds := sm.applied(); !slices.Equal(indices, []int{tt.snapshot}) || !slices.Equal(cmds, []string{"state"}) {
					t.Errorf("restored state = (%v, %q), want the snapshot's", indices, cmds)
				}
				if s := n.Status(); s.LastApplied != tt.snapshot || s.CommitIndex != tt.snapshot ||
					s.LastLogIndex != tt.lastLog || s.LastLogTerm != tt.lastTm {
					t.Errorf("Status = %+v, want applied and commit %d, last entry %d of term %d", s, tt.snapshot, tt.lastLog, tt.lastTm)
				}
				if got := n.Log(); len(got) != len(terms)-tt.base {
					t.Errorf("the node holds %d entries, want %d", len(got), len(terms)-tt.base)
				}
				checkStoredEqualsLogAfterBase(t, n)
			})
		}
	}
}

// checkStoredEqualsLogAfterBase checks that n's log and its Persister's hold
// the same entries after the same base.
func checkStoredEqualsLogAfterBase(t *testing.T, n *Node) {
	t.Helper()
	base, log, stored, err := n.LogState()
	if err != nil || !sameEntries(log, stored) {
		t.Errorf("after base %d the node holds %v and its Persister %v (%v)", base, log, stored, err)
	}
}

// snapshotStub returns a fixed snapshot and log base, whatever it was given,
// for states a Persister that works would not produce.
type snapshotStub struct {
	MemoryPersister
	snap           Snapshot
	base, baseTerm int
}

func (p *snapshotStub) LoadSnapshot() (Snapshot, error) { return p.snap, nil }
func (p *snapshotStub) LoadLogBase() (int, int, error)  { return p.base, p.baseTerm, nil }
func (p *snapshotStub) LoadState() (PersistentState, error) {
	return PersistentState{CurrentTerm: 3}, nil
}

// TestNewNodeRefusesSnapshotThatDoesNotFit checks that NewNode fails, without
// touching the state machine, when the snapshot and the log could not come
// from one node, and fails when the state machine refuses the snapshot.
func TestNewNodeRefusesSnapshotThatDoesNotFit(t *testing.T) {
	good := (&recordingSM{indices: []int{1}, cmds: []string{""}}).Snapshot()
	snap := func(index, term int) Snapshot {
		return Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: good}
	}
	tests := []struct {
		name           string
		snap           Snapshot
		base, baseTerm int
		entries        []int // terms of the entries after base
		want           string
	}{
		{"compacted log, no snapshot", Snapshot{}, 2, 1, []int{2}, "there is no snapshot"},
		{"snapshot behind the base", snap(1, 1), 2, 1, []int{2}, "before the log's base 2"},
		{"snapshot term above the stored term", snap(4, 4), 2, 1, []int{2}, "term 4, with stored term 3"},
		{"snapshot without a term", snap(4, 0), 2, 1, []int{2}, "term 0, with stored term 3"},
		{"snapshot term below the base's, at an entry", snap(3, 1), 2, 2, []int{2}, "below the term 2 of the log's base"},
		{"snapshot term below the base's, past the end", snap(9, 1), 2, 2, []int{2}, "below the term 2 of the log's base"},
		{"term differs at the base", snap(2, 2), 2, 1, []int{2}, "where the log has term 1"},
		{"base without a term", snap(2, 1), 2, 0, []int{2}, "base index 2 has term 0"},
		{"base term above the stored term", snap(2, 4), 2, 4, nil, "base index 2 has term 4"},
		{"entry term below the base's", snap(2, 2), 2, 2, []int{1}, "after an entry of term 2"},
		{"state machine refuses", Snapshot{LastIncludedIndex: 1, LastIncludedTerm: 1, Data: []byte("junk")}, 0, 0, []int{1}, "restoring the snapshot"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &snapshotStub{snap: tt.snap, base: tt.base, baseTerm: tt.baseTerm}
			for i, term := range tt.entries {
				mustAppend(t, &p.MemoryPersister, i+1, LogEntry{Term: term})
			}
			sm := &recordingSM{}
			cfg := validConfig()
			cfg.StateMachine = sm
			cfg.Persister = p
			if _, err := NewNode(cfg); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("NewNode error = %v, want one containing %q", err, tt.want)
			}
			if indices, _ := sm.applied(); len(indices) != 0 {
				t.Errorf("the state machine was restored to %v", indices)
			}
		})
	}
}

// installRecorder is a snapshotRecorder that also records the calls that
// replace the log, and can make them fail.
type installRecorder struct {
	snapshotRecorder
	failInstall bool
}

func (p *installRecorder) InstallLogBase(index, term int) error {
	p.calls = append(p.calls, fmt.Sprintf("install %d %d", index, term))
	if p.failInstall {
		return errors.New("disk full")
	}
	return p.Persister.InstallLogBase(index, term)
}

// supersededLog fills p as a node leaves it that stopped after saving a
// snapshot its log does not lead up to: in term 3, a log of entries with
// terms 1, 1 and 2, compacted to base, and a snapshot ending at (index, term).
func supersededLog(t *testing.T, p Persister, base, index, term int) {
	t.Helper()
	if err := p.SaveState(PersistentState{CurrentTerm: 3}); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, p, 1, entry(1, "a"), entry(1, "b"), entry(2, "c"))
	state := (&recordingSM{indices: []int{index}, cmds: []string{"state"}}).Snapshot()
	mustSaveSnapshot(t, p, Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: state})
	mustCompact(t, p, base)
}

// TestNewNodeFinishesInstallingSnapshot checks that a snapshot the stored log
// does not lead up to replaces that log, after being saved again, and that the
// node then continues from it.
func TestNewNodeFinishesInstallingSnapshot(t *testing.T) {
	tests := []struct {
		name              string
		base, index, term int
	}{
		{"past the end of the log", 0, 7, 3},
		{"just past the end of the log", 0, 4, 2},
		{"past the end of a compacted log", 2, 7, 3},
		{"other term at an entry", 0, 2, 2},
		{"other term at the last entry, entries after the base", 1, 3, 3},
	}
	for _, pt := range snapshotPersisters {
		for _, tt := range tests {
			t.Run(pt.name+"/"+tt.name, func(t *testing.T) {
				p, reopen := pt.new(t)
				supersededLog(t, p, tt.base, tt.index, tt.term)

				sm := &recordingSM{}
				rec := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: reopen()}}
				cfg := restartCfg(rec)
				cfg.StateMachine = sm
				n, err := NewNode(cfg)
				if err != nil {
					t.Fatal(err)
				}
				want := []string{fmt.Sprintf("save %d", tt.index), fmt.Sprintf("install %d %d", tt.index, tt.term)}
				if !slices.Equal(rec.calls, want) {
					t.Errorf("persister calls = %v, want %v", rec.calls, want)
				}
				if indices, _ := sm.applied(); !slices.Equal(indices, []int{tt.index}) {
					t.Errorf("restored indices = %v, want the snapshot's %d", indices, tt.index)
				}
				if s := n.Status(); s.LastApplied != tt.index || s.CommitIndex != tt.index ||
					s.LastLogIndex != tt.index || s.LastLogTerm != tt.term {
					t.Errorf("Status = %+v, want everything at index %d, term %d", s, tt.index, tt.term)
				}
				checkStoredEqualsLogAfterBase(t, n)
				checkLog(t, reopen(), tt.index, tt.term)

				// A leader goes on from the snapshot.
				next := entry(3, "next")
				reply := n.HandleAppendEntries(AppendEntriesArgs{
					Term: 3, LeaderID: cfg.Peers[0], PrevLogIndex: tt.index, PrevLogTerm: tt.term,
					Entries: []LogEntry{next},
				})
				if !reply.Success {
					t.Fatalf("AppendEntries after the snapshot = %+v, want success", reply)
				}
				checkStoredEqualsLogAfterBase(t, n)

				// Another restart finds a log that fits the snapshot.
				rec = &installRecorder{snapshotRecorder: snapshotRecorder{Persister: reopen()}}
				cfg = restartCfg(rec)
				cfg.StateMachine = &recordingSM{}
				if _, err := NewNode(cfg); err != nil {
					t.Fatal(err)
				}
				if len(rec.calls) != 0 {
					t.Errorf("persister calls at the next restart = %v, want none", rec.calls)
				}
				checkLog(t, reopen(), tt.index, tt.term, next)
			})
		}
	}
}

// TestNewNodeKeepsLogWhenInstallingFails checks that nothing is discarded
// unless the state machine accepts the snapshot and it has been saved again,
// and that NewNode fails if the log cannot be replaced.
func TestNewNodeKeepsLogWhenInstallingFails(t *testing.T) {
	tests := []struct {
		name  string
		fail  func(*installRecorder, *Config)
		calls []string
		want  string
	}{
		{"state machine refuses", func(_ *installRecorder, cfg *Config) {
			cfg.StateMachine = refusingSM{&recordingSM{}}
		}, nil, "restoring the snapshot"},
		{"save fails", func(p *installRecorder, _ *Config) {
			p.failSave = true
		}, []string{"save 7"}, "saving the loaded snapshot again"},
		{"replacing the log fails", func(p *installRecorder, _ *Config) {
			p.failInstall = true
		}, []string{"save 7", "install 7 3"}, "replacing the log"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &MemoryPersister{}
			supersededLog(t, p, 0, 7, 3)
			rec := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: p}}
			cfg := restartCfg(rec)
			cfg.StateMachine = &recordingSM{}
			tt.fail(rec, &cfg)
			if n, err := NewNode(cfg); n != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("NewNode = (%v, %v), want nil node and an error containing %q", n, err, tt.want)
			}
			if !slices.Equal(rec.calls, tt.calls) {
				t.Errorf("persister calls = %v, want %v", rec.calls, tt.calls)
			}
			checkLog(t, p, 0, 0, entry(1, "a"), entry(1, "b"), entry(2, "c"))
		})
	}
}

// refusingSM is a state machine that refuses every snapshot.
type refusingSM struct{ *recordingSM }

func (refusingSM) Restore([]byte) error { return errors.New("not a snapshot") }

// TestAppliedTermSurvivesCompaction checks that the terms of discarded
// entries are still known, so WaitApplied can tell a proposed entry from a
// replaced one after a compaction, and that entries discarded before the node
// was built are not guessed at.
func TestAppliedTermSurvivesCompaction(t *testing.T) {
	// Entries 4 to 9 after a base of 3, as a restarted node would hold them.
	n, p := newNodeWithBase(t, validConfig(), baseLog{base: 3, baseTerm: 1, terms: []int{1, 2, 2, 4, 4, 5}, commit: 9, term: 5})
	n.mu.Lock()
	n.lastApplied = 9
	for _, index := range []int{5, 7} { // two compactions
		if err := p.CompactLog(index); err != nil {
			t.Fatal(err)
		}
		n.discardLogPrefix(index)
	}
	if n.baseIndex != 7 || n.lastLogIndex() != 9 {
		t.Fatalf("log covers %d to %d, want 7 to 9", n.baseIndex, n.lastLogIndex())
	}
	n.mu.Unlock()

	want := map[int]int{4: 1, 5: 2, 6: 2, 7: 4, 8: 4, 9: 5}
	for index, term := range want {
		if err := waitFor(t, n, index, term); err != nil {
			t.Errorf("WaitApplied(%d, %d) = %v, want nil", index, term, err)
		}
		if err := waitFor(t, n, index, term+1); !errors.Is(err, ErrEntryReplaced) {
			t.Errorf("WaitApplied(%d, %d) = %v, want ErrEntryReplaced", index, term+1, err)
		}
	}
	// Entry 3 was the base when the node was built; only the sentinel of
	// that time knew its term, and it has since been discarded.
	if err := waitFor(t, n, 3, 1); !errors.Is(err, ErrEntryCompacted) {
		t.Errorf("WaitApplied(3, 1) = %v, want ErrEntryCompacted", err)
	}
}

// TestLeaderKeepsEntriesAPeerLacks checks that a leader discards nothing a
// peer has not stored, tells its followers how far that is, and compacts once
// the peer has caught up.
func TestLeaderKeepsEntriesAPeerLacks(t *testing.T) {
	var down bool // changed only between RPCs, after WaitForRPCs
	tr := &scriptedTransport{vote: grantAll}
	tr.appendEntries = func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer == "n3" && down {
			return AppendEntriesReply{}, errors.New("unreachable")
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
	p := &MemoryPersister{}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	n.mu.Lock()
	n.snapshotThreshold = 3
	n.mu.Unlock()
	fire(t, n, clock) // wins, and both peers store the no-op at index 1

	down = true
	for _, c := range []string{"a", "b", "c", "d", "e"} {
		proposeApplied(t, n, c)
		n.WaitForRPCs()
	}
	// A snapshot was taken at 3 and another at 6, but n3 has only index 1.
	proposeApplied(t, n, "f")
	n.WaitForRPCs()
	checkBase(t, p, 1)
	if got := tr.appendEntriesSent(); got[len(got)-1].StoredOnAll != 1 {
		t.Errorf("last request has StoredOnAll %d, want 1", got[len(got)-1].StoredOnAll)
	}

	down = false
	for _, c := range []string{"g", "h", "i"} {
		proposeApplied(t, n, c) // the snapshot at 9 is taken on the way
		n.WaitForRPCs()
	}
	proposeApplied(t, n, "j")
	n.WaitForRPCs()
	// How far n3's replies had got when the snapshot at 9 was saved depends
	// on scheduling; past the point it was stuck at, and no further than 9.
	if base, _, err := p.LoadLogBase(); err != nil || base <= 1 || base > 9 {
		t.Errorf("base = %d (%v) once n3 is back, want in (1, 9]", base, err)
	}
}

// TestBackOffStopsAtTheCompactedBase checks that refusals never move
// nextIndex to where the leader could send nothing at all.
func TestBackOffStopsAtTheCompactedBase(t *testing.T) {
	cfg := validConfig()
	n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{2, 2, 2}, commit: 5, term: 2})
	n.mu.Lock()
	n.role = Leader
	n.nextIndex = map[string]int{"n2": 8, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.mu.Unlock()
	for _, step := range []struct{ prev, want int }{{7, 7}, {6, 6}, {5, 6}, {5, 6}} {
		args := AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: step.prev}
		n.handleAppendEntriesReply("n2", args, AppendEntriesReply{Term: 2}, nil)
		if got := n.leaderStateForTest().next["n2"]; got != step.want {
			t.Fatalf("after a refusal at PrevLogIndex %d, nextIndex = %d, want %d", step.prev, got, step.want)
		}
	}
}

// TestFollowerLearnsWhatIsStoredOnAll checks what a follower takes from the
// leader's StoredOnAll: never more than the request proved, never less than
// before, and nothing from a request it rejects.
func TestFollowerLearnsWhatIsStoredOnAll(t *testing.T) {
	n := newPassiveNode(t, "n1", []string{"n2", "n3"}, 2, 1, 1, 2, 2)
	tests := []struct {
		name           string
		prev, prevTerm int
		storedOnAll    int
		success        bool
		want           int
	}{
		{"mismatch", 4, 1, 4, false, 0},
		{"beyond what the request checked", 2, 1, 4, true, 2},
		{"more", 4, 2, 3, true, 3},
		{"an older value", 4, 2, 1, true, 3},
		{"negative", 4, 2, -1, false, 3},
	}
	for _, tt := range tests {
		reply := n.HandleAppendEntries(AppendEntriesArgs{
			Term: 2, LeaderID: "n2", PrevLogIndex: tt.prev, PrevLogTerm: tt.prevTerm, StoredOnAll: tt.storedOnAll,
		})
		n.mu.Lock()
		got := n.storedOnAll
		n.mu.Unlock()
		if reply.Success != tt.success || got != tt.want {
			t.Errorf("%s: (success, storedOnAll) = (%v, %d), want (%v, %d)", tt.name, reply.Success, got, tt.success, tt.want)
		}
	}
}

func TestNewNodeRejectsNegativeSnapshotThreshold(t *testing.T) {
	cfg := validConfig()
	cfg.SnapshotThreshold = -1
	if _, err := NewNode(cfg); err == nil || !strings.Contains(err.Error(), "Config.SnapshotThreshold") {
		t.Errorf("NewNode error = %v, want one naming Config.SnapshotThreshold", err)
	}
}

// heldPersister is a Persister whose SaveSnapshot waits until release is
// closed, which holds back the compaction that follows it.
type heldPersister struct {
	MemoryPersister
	release chan struct{}
}

func (p *heldPersister) SaveSnapshot(s Snapshot) error {
	<-p.release
	return p.MemoryPersister.SaveSnapshot(s)
}

// TestCompactionKeepsNextIndexAboveTheBase backs a peer's nextIndex off below
// storedOnAll, which the node learned as a follower, and then compacts: the
// peer must still be sent requests, or it would get no heartbeats either.
func TestCompactionKeepsNextIndexAboveTheBase(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll}
	tr.appendEntries = func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		// n2 refuses everything, as a peer whose disk fails would.
		return AppendEntriesReply{Term: args.Term, Success: peer == "n3"}, nil
	}
	p := &heldPersister{release: make(chan struct{})}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	release := sync.OnceFunc(func() { close(p.release) })
	t.Cleanup(release) // runs before the node's Stop, which waits for the save
	n.mu.Lock()
	n.snapshotThreshold = 5
	n.mu.Unlock()
	entry := LogEntry{Term: 1}
	reply := n.HandleAppendEntries(AppendEntriesArgs{
		Term: 1, LeaderID: "n2", Entries: []LogEntry{entry, entry, entry}, LeaderCommit: 3, StoredOnAll: 3,
	})
	if !reply.Success {
		t.Fatalf("AppendEntries reply = %+v, want success", reply)
	}

	fire(t, n, clock) // wins term 2; its no-op is index 4
	if got := n.leaderStateForTest().next["n2"]; got != 1 {
		t.Fatalf("nextIndex[n2] = %d before the compaction, want 1", got)
	}
	proposeApplied(t, n, "a") // index 5, where a snapshot is due
	// Every reply is in before the compaction, so none can move nextIndex
	// after it.
	n.WaitForRPCs()
	release()
	for deadline := time.Now().Add(10 * time.Second); n.BaseIndex() != 3; runtime.Gosched() {
		if time.Now().After(deadline) {
			t.Fatalf("base = %d, want 3", n.BaseIndex())
		}
	}

	before := len(tr.appendEntriesSent())
	fire(t, n, clock) // a heartbeat
	var prev []int
	for _, args := range tr.appendEntriesSent()[before:] {
		prev = append(prev, args.PrevLogIndex)
	}
	slices.Sort(prev)
	// n3 is up to date at index 5; n2 is asked about the entry at the base.
	if want := []int{3, 5}; !slices.Equal(prev, want) {
		t.Errorf("the heartbeat sent PrevLogIndex %v, want %v", prev, want)
	}
}

// blockingSM is a recordingSM whose Snapshot waits until release is closed.
type blockingSM struct {
	recordingSM
	encoding, release chan struct{}
}

func (b *blockingSM) Snapshot() []byte {
	b.encoding <- struct{}{}
	<-b.release
	return b.recordingSM.Snapshot()
}

// TestSnapshotDoesNotHoldTheLock checks that the node goes on answering and
// taking proposals while the state machine encodes a snapshot.
func TestSnapshotDoesNotHoldTheLock(t *testing.T) {
	sm := &blockingSM{encoding: make(chan struct{}, 8), release: make(chan struct{})}
	n := startSnapshottingLeader(t, sm, &MemoryPersister{}, 2)
	t.Cleanup(func() { close(sm.release) }) // runs before the node's Stop
	if _, _, ok := n.Propose([]byte("a")); !ok {
		t.Fatal("Propose refused")
	}
	select {
	case <-sm.encoding:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot was started")
	}

	done := make(chan bool, 1)
	go func() {
		n.Status()
		_, _, ok := n.Propose([]byte("b"))
		done <- ok
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Error("Propose refused during a snapshot")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Status or Propose blocked during a snapshot")
	}
}
