package raft

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// Tests of the InstallSnapshot receiver (#92) on single nodes. The cluster
// test is in installsnapshot_cluster_test.go.

// stateAt returns the data of a snapshot of a recordingSM that has applied one
// entry, "state", at index.
func stateAt(index int) []byte {
	return (&recordingSM{indices: []int{index}, cmds: []string{"state"}}).Snapshot()
}

// installArgs is an InstallSnapshot from n2 as the leader of term, with a
// snapshot ending at (index, snapTerm).
func installArgs(term, index, snapTerm int) InstallSnapshotArgs {
	return InstallSnapshotArgs{
		Term:     term,
		LeaderID: "n2",
		Snapshot: Snapshot{LastIncludedIndex: index, LastIncludedTerm: snapTerm, Data: stateAt(index)},
	}
}

// appendFrom makes n, as a follower of n2 in term, hold entries after
// (prev, prevTerm) and learn that commit entries are committed.
func appendFrom(t *testing.T, n *Node, term, prev, prevTerm, commit int, entries ...LogEntry) {
	t.Helper()
	reply := n.HandleAppendEntries(AppendEntriesArgs{
		Term: term, LeaderID: "n2", PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: entries, LeaderCommit: commit,
	})
	if !reply.Success {
		t.Fatalf("AppendEntries after (%d, %d) = %+v, want success", prev, prevTerm, reply)
	}
}

// installNode returns a node, not started, over p and sm that holds entries
// "a" and "b" of term 1 and "c" of term 2, the first commit of them committed.
func installNode(t *testing.T, p Persister, sm StateMachine, commit int) *Node {
	t.Helper()
	cfg := restartCfg(p)
	cfg.StateMachine = sm
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	appendFrom(t, n, 2, 0, 0, commit, entry(1, "a"), entry(1, "b"), entry(2, "c"))
	return n
}

// TestInstallSnapshotRules runs the receiver rules against a follower in term
// 2 whose log has terms 1, 1, 2.
func TestInstallSnapshotRules(t *testing.T) {
	old := []LogEntry{entry(1, "a"), entry(1, "b"), entry(2, "c")}
	with := func(a InstallSnapshotArgs, change func(*InstallSnapshotArgs)) InstallSnapshotArgs {
		change(&a)
		return a
	}
	tests := []struct {
		name   string
		commit int
		args   InstallSnapshotArgs
		// What is expected: the reply's Success, the node's term,
		// commitIndex and last entry afterwards, and whether the
		// snapshot was installed.
		success             bool
		term, committed     int
		lastIndex, lastTerm int
		installed           bool
	}{
		{"past the end of the log", 0, installArgs(3, 7, 3), true, 3, 7, 7, 3, true},
		{"just past the end of the log", 2, installArgs(2, 4, 2), true, 2, 4, 4, 2, true},
		{"other term at the last entry", 2, installArgs(3, 3, 3), true, 3, 3, 3, 3, true},
		{"other term at an earlier entry", 0, installArgs(3, 2, 2), true, 3, 2, 2, 2, true},
		{"the log has the entry, with more after it", 0, installArgs(2, 2, 1), true, 2, 2, 3, 2, false},
		{"the log has the entry, at its end", 1, installArgs(3, 3, 2), true, 3, 3, 3, 2, false},
		{"already committed", 2, installArgs(2, 1, 1), true, 2, 2, 3, 2, false},
		{"already committed, at commitIndex", 2, installArgs(2, 2, 1), true, 2, 2, 3, 2, false},
		{"conflicts with a committed entry", 2, installArgs(3, 2, 2), false, 3, 2, 3, 2, false},
		{"term below a committed entry's", 3, installArgs(3, 9, 1), false, 3, 3, 3, 2, false},
		{"stale term", 0, installArgs(1, 7, 1), false, 2, 0, 3, 2, false},
		{"no leader ID", 0, with(installArgs(3, 7, 3), func(a *InstallSnapshotArgs) { a.LeaderID = "" }), false, 2, 0, 3, 2, false},
		{"leader not a peer", 0, with(installArgs(3, 7, 3), func(a *InstallSnapshotArgs) { a.LeaderID = "n9" }), false, 2, 0, 3, 2, false},
		{"term 0", 0, installArgs(0, 7, 3), false, 2, 0, 3, 2, false},
		{"index 0", 0, installArgs(3, 0, 3), false, 2, 0, 3, 2, false},
		{"snapshot term 0", 0, installArgs(3, 7, 0), false, 2, 0, 3, 2, false},
		{"snapshot term above the leader's", 0, installArgs(3, 7, 4), false, 2, 0, 3, 2, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: &MemoryPersister{}}}
			sm := &recordingSM{}
			n := installNode(t, rec, sm, tt.commit)

			reply := n.HandleInstallSnapshot(tt.args)
			if want := (InstallSnapshotReply{Term: tt.term, Success: tt.success}); reply != want {
				t.Errorf("reply = %+v, want %+v", reply, want)
			}
			s := n.Status()
			if s.Term != tt.term || s.CommitIndex != tt.committed || s.LastLogIndex != tt.lastIndex || s.LastLogTerm != tt.lastTerm {
				t.Errorf("Status = %+v, want term %d, commit %d, last entry (%d, %d)",
					s, tt.term, tt.committed, tt.lastIndex, tt.lastTerm)
			}
			indices, _ := sm.applied()
			if !tt.installed {
				if len(rec.calls) != 0 || len(indices) != 0 || s.LastApplied != 0 {
					t.Errorf("persister calls %v, state %v, LastApplied %d; want nothing installed",
						rec.calls, indices, s.LastApplied)
				}
				checkLog(t, rec, 0, 0, old...)
				return
			}
			index, term := tt.args.Snapshot.LastIncludedIndex, tt.args.Snapshot.LastIncludedTerm
			want := []string{fmt.Sprintf("save %d", index), fmt.Sprintf("install %d %d", index, term)}
			if !slices.Equal(rec.calls, want) {
				t.Errorf("persister calls = %v, want %v", rec.calls, want)
			}
			if !slices.Equal(indices, []int{index}) || s.LastApplied != index {
				t.Errorf("state %v, LastApplied %d; want the snapshot's %d", indices, s.LastApplied, index)
			}
			checkLog(t, rec, index, term)
			checkStoredEqualsLogAfterBase(t, n)
		})
	}
}

// TestInstallSnapshotSurvivesRestart installs a snapshot over both
// Persisters, on a whole log and on a compacted one, checks that the node goes
// on from it, and that a restarted node starts there.
func TestInstallSnapshotSurvivesRestart(t *testing.T) {
	for _, pt := range snapshotPersisters {
		for _, compacted := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s/compacted through %d", pt.name, compacted), func(t *testing.T) {
				p, reopen := pt.new(t)
				n := installNode(t, p, &recordingSM{}, 2)
				if compacted > 0 {
					n.mu.Lock()
					mustSaveSnapshot(t, p, Snapshot{LastIncludedIndex: compacted, LastIncludedTerm: 1, Data: stateAt(compacted)})
					mustCompact(t, p, compacted)
					n.lastApplied = compacted
					n.discardLogPrefix(compacted)
					n.mu.Unlock()
				}

				args := installArgs(3, 7, 3)
				if reply := n.HandleInstallSnapshot(args); !reply.Success {
					t.Fatalf("reply = %+v, want success", reply)
				}
				next := entry(3, "next")
				appendFrom(t, n, 3, 7, 3, 8, next)
				checkStoredEqualsLogAfterBase(t, n)

				sm := &recordingSM{}
				cfg := restartCfg(reopen())
				cfg.StateMachine = sm
				restarted, err := NewNode(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if s := restarted.Status(); s.Term != 3 || s.LastApplied != 7 || s.LastLogIndex != 8 {
					t.Errorf("restarted Status = %+v, want term 3, applied 7, last index 8", s)
				}
				if indices, _ := sm.applied(); !slices.Equal(indices, []int{7}) {
					t.Errorf("restored indices = %v, want [7]", indices)
				}
				checkLog(t, reopen(), 7, 3, next)
			})
		}
	}
}

// TestInstallSnapshotLateOrRepeated checks that a request that arrives again,
// or an older one that arrives late, changes nothing.
func TestInstallSnapshotLateOrRepeated(t *testing.T) {
	rec := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: &MemoryPersister{}}}
	sm := &recordingSM{}
	n := installNode(t, rec, sm, 0)
	if reply := n.HandleInstallSnapshot(installArgs(3, 7, 3)); !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	next := entry(3, "next")
	appendFrom(t, n, 3, 7, 3, 8, next)
	calls := slices.Clone(rec.calls)
	before := n.Status()

	for _, args := range []InstallSnapshotArgs{installArgs(3, 7, 3), installArgs(3, 4, 2), installArgs(3, 8, 3)} {
		if reply := n.HandleInstallSnapshot(args); !reply.Success {
			t.Errorf("snapshot at %d again: reply = %+v, want success", args.Snapshot.LastIncludedIndex, reply)
		}
	}
	if s := n.Status(); s != before {
		t.Errorf("Status = %+v, want it unchanged at %+v", s, before)
	}
	if !slices.Equal(rec.calls, calls) {
		t.Errorf("persister calls = %v, want only %v", rec.calls, calls)
	}
	checkLog(t, rec, 7, 3, next)
}

// stateSaveRecorder is an installRecorder that also records the term saved,
// and can fail to save it.
type stateSaveRecorder struct {
	installRecorder
	failState bool
}

func (p *stateSaveRecorder) SaveState(s PersistentState) error {
	if p.failState {
		return errors.New("disk full")
	}
	p.calls = append(p.calls, fmt.Sprintf("term %d", s.CurrentTerm))
	return p.Persister.SaveState(s)
}

// TestInstallSnapshotFailures checks the order of the saves, and that when one
// fails the node changes neither its log nor its state.
func TestInstallSnapshotFailures(t *testing.T) {
	tests := []struct {
		name  string
		fail  func(*stateSaveRecorder)
		calls []string
		term  int // of the reply
		ok    bool
	}{
		{"none", func(*stateSaveRecorder) {}, []string{"term 3", "save 7", "install 7 3"}, 3, true},
		{"term", func(p *stateSaveRecorder) { p.failState = true }, nil, 2, false},
		{"snapshot", func(p *stateSaveRecorder) { p.failSave = true }, []string{"term 3", "save 7"}, 3, false},
		{"log", func(p *stateSaveRecorder) { p.failInstall = true }, []string{"term 3", "save 7", "install 7 3"}, 3, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &stateSaveRecorder{installRecorder: installRecorder{
				snapshotRecorder: snapshotRecorder{Persister: &MemoryPersister{}}}}
			sm := &recordingSM{}
			n := installNode(t, p, sm, 0)
			p.calls = nil
			tt.fail(p)

			reply := n.HandleInstallSnapshot(installArgs(3, 7, 3))
			if want := (InstallSnapshotReply{Term: tt.term, Success: tt.ok}); reply != want {
				t.Errorf("reply = %+v, want %+v", reply, want)
			}
			if !slices.Equal(p.calls, tt.calls) {
				t.Errorf("persister calls = %v, want %v", p.calls, tt.calls)
			}
			if tt.ok {
				return
			}
			indices, _ := sm.applied()
			if s := n.Status(); len(indices) != 0 || s.LastApplied != 0 || s.CommitIndex != 0 || s.LastLogIndex != 3 {
				t.Errorf("state %v, Status %+v; want the node unchanged", indices, s)
			}
			checkStoredEqualsLogAfterBase(t, n)
		})
	}
}

// TestInstallSnapshotFailedLogKeepsNewerSnapshot checks that after the log
// could not be replaced, the saved snapshot is not overwritten by an older
// one, that the next attempt can succeed, and that a restart would have
// finished the installation.
func TestInstallSnapshotFailedLogKeepsNewerSnapshot(t *testing.T) {
	p := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: &MemoryPersister{}}}
	n := installNode(t, p, &recordingSM{}, 0)
	p.failInstall = true
	if reply := n.HandleInstallSnapshot(installArgs(3, 7, 3)); reply.Success {
		t.Fatalf("reply = %+v, want failure", reply)
	}
	p.failInstall = false

	p.calls = nil
	if reply := n.HandleInstallSnapshot(installArgs(3, 5, 3)); reply.Success || len(p.calls) != 0 {
		t.Errorf("older snapshot: reply = %+v, persister calls %v; want it refused", reply, p.calls)
	}
	n.mu.Lock()
	last := n.lastSnapshot
	n.mu.Unlock()
	if last != 7 {
		t.Errorf("lastSnapshot = %d, want 7, so that no older snapshot of its own is saved", last)
	}

	// A restart over a copy of what is stored finishes the installation.
	stored := &MemoryPersister{}
	copyPersister(t, stored, p)
	cfg := restartCfg(stored)
	cfg.StateMachine = &recordingSM{}
	restarted, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s := restarted.Status(); s.LastApplied != 7 || s.LastLogIndex != 7 {
		t.Errorf("restarted Status = %+v, want everything at 7", s)
	}

	if reply := n.HandleInstallSnapshot(installArgs(3, 7, 3)); !reply.Success {
		t.Errorf("the same snapshot again: reply = %+v, want success", reply)
	}
	checkStoredEqualsLogAfterBase(t, n)
}

// copyPersister copies the term, vote, snapshot and uncompacted log of from
// into the empty to.
func copyPersister(t *testing.T, to, from Persister) {
	t.Helper()
	state, err := from.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	log, err := from.LoadLog()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := from.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := to.SaveState(state); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, to, 1, log...)
	mustSaveSnapshot(t, to, snap)
}

// TestInstallSnapshotRefusedByStateMachine checks that a node whose state
// machine refuses the snapshot panics rather than carry on without the state,
// and that what it saved is enough for a build that can read it.
func TestInstallSnapshotRefusedByStateMachine(t *testing.T) {
	p := &MemoryPersister{}
	n := installNode(t, p, refusingSM{&recordingSM{}}, 0)
	mustPanic(t, "HandleInstallSnapshot", func() { n.HandleInstallSnapshot(installArgs(3, 7, 3)) })

	cfg := restartCfg(p)
	cfg.StateMachine = &recordingSM{}
	restarted, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s := restarted.Status(); s.LastApplied != 7 {
		t.Errorf("restarted Status = %+v, want LastApplied 7", s)
	}
}

// TestInstallSnapshotRoles checks that a candidate follows the sender and
// that a leader refuses a second leader of its term.
func TestInstallSnapshotRoles(t *testing.T) {
	tests := []struct {
		role    Role
		want    Role
		success bool
	}{
		{Candidate, Follower, true},
		{Leader, Leader, false},
	}
	for _, tt := range tests {
		t.Run(tt.role.String(), func(t *testing.T) {
			n, p := newNodeWithState(t, nodeState{term: 2, role: tt.role})
			n.mu.Lock()
			n.sm = &recordingSM{}
			n.mu.Unlock()
			reply := n.HandleInstallSnapshot(installArgs(2, 7, 2))
			if reply.Success != tt.success {
				t.Errorf("reply = %+v, want success %v", reply, tt.success)
			}
			if s := n.Status(); s.Role != tt.want {
				t.Errorf("role = %v, want %v", s.Role, tt.want)
			}
			if snap, err := p.LoadSnapshot(); err != nil || (snap.LastIncludedIndex == 7) != tt.success {
				t.Errorf("saved snapshot = (%d, %v), want one only on success", snap.LastIncludedIndex, err)
			}
		})
	}
}

// TestInstallSnapshotOnStoppedNode checks that a stopped node, whose state
// machine its owner may be reading, installs nothing.
func TestInstallSnapshotOnStoppedNode(t *testing.T) {
	p := &MemoryPersister{}
	n, _ := newTimedNode(t, []string{"n2", "n3"}, nopTransport{}, p)
	n.Stop()
	if reply := n.HandleInstallSnapshot(installArgs(1, 7, 1)); reply.Success {
		t.Errorf("reply = %+v, want failure", reply)
	}
	if snap, err := p.LoadSnapshot(); err != nil || snap.LastIncludedIndex != 0 {
		t.Errorf("saved snapshot = (%+v, %v), want none", snap, err)
	}
}

// waitUntilLocking blocks until some goroutine is waiting for a mutex inside
// the function whose name contains fn.
func waitUntilLocking(t *testing.T, fn string) {
	t.Helper()
	waitUntilBlocked(t, "[sync.Mutex.Lock", fn)
}

// waitUntilReceiving blocks until some goroutine is waiting on a channel
// receive inside the function whose name contains fn.
func waitUntilReceiving(t *testing.T, fn string) {
	t.Helper()
	waitUntilBlocked(t, "[chan receive", fn)
}

// TestInstallSnapshotWaitsForApplyAndSnapshot holds the apply loop inside
// Apply, and then inside the save of its own snapshot, while a newer snapshot
// arrives. Neither may run alongside the installation: the state must end as
// the received snapshot's, and so must the stored one.
func TestInstallSnapshotWaitsForApplyAndSnapshot(t *testing.T) {
	tests := []struct {
		name string
		hold func(*recordingSM, *heldPersister) (release func())
	}{
		{"in Apply", func(sm *recordingSM, p *heldPersister) func() {
			close(p.release)
			sm.block = make(chan struct{})
			return func() { close(sm.block) }
		}},
		{"saving a snapshot", func(_ *recordingSM, p *heldPersister) func() {
			return func() { close(p.release) }
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &recordingSM{}
			p := &heldPersister{release: make(chan struct{})}
			release := tt.hold(sm, p)
			if sm.block != nil {
				sm.entered = make(chan struct{}, 8)
			}
			n, _ := newTimedNode(t, []string{"n2", "n3"}, nopTransport{}, p)
			release = sync.OnceFunc(release)
			t.Cleanup(release) // runs before the node's Stop, which waits for the apply loop
			n.mu.Lock()
			n.sm, n.snapshotThreshold = sm, 2
			n.mu.Unlock()

			appendFrom(t, n, 1, 0, 0, 2, entry(1, "a"), entry(1, "b"))
			if sm.block != nil {
				<-sm.entered
			} else {
				waitUntilReceiving(t, "SaveSnapshot")
			}
			done := make(chan InstallSnapshotReply, 1)
			go func() { done <- n.HandleInstallSnapshot(installArgs(1, 7, 1)) }()
			waitUntilLocking(t, "installSnapshot")
			release()

			select {
			case reply := <-done:
				if !reply.Success {
					t.Fatalf("reply = %+v, want success", reply)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the snapshot was not installed")
			}
			appendFrom(t, n, 1, 7, 1, 8, entry(1, "h"))
			if err := waitFor(t, n, 8, 1); err != nil {
				t.Fatal(err)
			}
			n.Stop() // so that no save is in progress
			if indices, _ := sm.applied(); !slices.Equal(indices, []int{7, 8}) {
				t.Errorf("state holds indices %v, want the snapshot's 7 and then 8", indices)
			}
			if snap, err := p.LoadSnapshot(); err != nil || snap.LastIncludedIndex != 7 {
				t.Errorf("stored snapshot ends at %d (%v), want 7", snap.LastIncludedIndex, err)
			}
		})
	}
}

// slowSavePersister runs onSave during SaveSnapshot.
type slowSavePersister struct {
	MemoryPersister
	onSave func()
}

func (p *slowSavePersister) SaveSnapshot(s Snapshot) error {
	p.onSave()
	return p.MemoryPersister.SaveSnapshot(s)
}

// TestInstallSnapshotDoesNotCauseElection lets the election timeout run out
// while the snapshot is being saved, with the node's mutex held. The follower
// must not start an election once it is done.
func TestInstallSnapshotDoesNotCauseElection(t *testing.T) {
	p := &slowSavePersister{}
	tr := &scriptedTransport{vote: grantAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	advanced := make(chan struct{})
	p.onSave = func() {
		go func() {
			defer close(advanced)
			clock.AdvanceToNext() // the election timer, which waits for mu
		}()
		waitUntilLocking(t, "onElectionTimeout")
	}
	args := installArgs(1, 7, 1)
	args.Snapshot.Data = nil // the node's state machine takes anything
	if reply := n.HandleInstallSnapshot(args); !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	<-advanced
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Follower || s.Term != 1 {
		t.Errorf("Status = %+v, want a follower of term 1", s)
	}
}

// TestWaitAppliedAfterInstallSnapshot checks what a waiter is told about an
// index a received snapshot covered: the truth where the node knew the
// committed entry, and ErrEntryCompacted where it did not, never success for
// an entry that may have been replaced.
func TestWaitAppliedAfterInstallSnapshot(t *testing.T) {
	p := &MemoryPersister{}
	n := installNode(t, p, &recordingSM{}, 2) // terms 1, 1 committed; 2 not

	early := make(chan error, 1)
	go func() { early <- waitFor(t, n, 3, 2) }()
	waitUntilParked(t, "WaitApplied")
	if reply := n.HandleInstallSnapshot(installArgs(4, 7, 3)); !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	if err := <-early; !errors.Is(err, ErrEntryCompacted) {
		t.Errorf("waiter on an uncommitted entry = %v, want ErrEntryCompacted", err)
	}

	check := func(when string, index, term int, want error) {
		t.Helper()
		if err := waitFor(t, n, index, term); !errors.Is(err, want) {
			t.Errorf("%s: WaitApplied(%d, %d) = %v, want %v", when, index, term, err, want)
		}
	}
	after := func(when string) {
		t.Helper()
		check(when, 1, 1, nil)
		check(when, 2, 1, nil)
		check(when, 2, 2, ErrEntryReplaced)
		check(when, 3, 2, ErrEntryCompacted)
		check(when, 6, 3, ErrEntryCompacted)
		check(when, 7, 3, nil)
		check(when, 7, 2, ErrEntryReplaced)
	}
	after("after installing")

	// A later compaction moves the base past the snapshot's last entry.
	appendFrom(t, n, 4, 7, 3, 8, entry(4, "h"))
	n.mu.Lock()
	n.lastApplied = 8
	mustCompact(t, p, 8)
	n.discardLogPrefix(8)
	n.mu.Unlock()
	after("after compacting")
}

// TestWaitAppliedWithoutGapAfterInstallSnapshot is the case where the
// snapshot ends right after the last committed entry, so nothing is unknown,
// and the sentinel's term is still told apart from the entry before it.
func TestWaitAppliedWithoutGapAfterInstallSnapshot(t *testing.T) {
	p := &MemoryPersister{}
	n := installNode(t, p, &recordingSM{}, 2)
	if reply := n.HandleInstallSnapshot(installArgs(3, 3, 3)); !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	appendFrom(t, n, 3, 3, 3, 4, entry(3, "d"))
	n.mu.Lock()
	n.lastApplied = 4
	mustCompact(t, p, 4)
	n.discardLogPrefix(4)
	n.mu.Unlock()
	for index, term := range map[int]int{2: 1, 3: 3, 4: 3} {
		if err := waitFor(t, n, index, term); err != nil {
			t.Errorf("WaitApplied(%d, %d) = %v, want nil", index, term, err)
		}
	}
}

// TestInstallSnapshotChecksAgainAfterWaiting changes the node while a request
// waits behind an Apply. What the request was accepted on no longer holds, so
// it must not install: entries appended meanwhile would be discarded, and a
// deposed leader's snapshot would be taken.
func TestInstallSnapshotChecksAgainAfterWaiting(t *testing.T) {
	more := []LogEntry{entry(1, "c"), entry(1, "d"), entry(1, "e"), entry(1, "f")}
	tests := []struct {
		name      string
		meanwhile AppendEntriesArgs // after (2, 1)
		want      InstallSnapshotReply
		commit    int
		lastIndex int
	}{
		{"committed past the snapshot", AppendEntriesArgs{Term: 1, Entries: more, LeaderCommit: 6},
			InstallSnapshotReply{Term: 1, Success: true}, 6, 6},
		{"its last entry appended", AppendEntriesArgs{Term: 1, Entries: more, LeaderCommit: 2},
			InstallSnapshotReply{Term: 1, Success: true}, 5, 6},
		{"a later term", AppendEntriesArgs{Term: 2, LeaderCommit: 2},
			InstallSnapshotReply{Term: 2}, 2, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &recordingSM{block: make(chan struct{}), entered: make(chan struct{}, 8)}
			rec := &installRecorder{snapshotRecorder: snapshotRecorder{Persister: &MemoryPersister{}}}
			n, _ := newTimedNode(t, []string{"n2", "n3"}, nopTransport{}, rec)
			release := sync.OnceFunc(func() { close(sm.block) })
			t.Cleanup(release) // runs before the node's Stop, which waits for the apply loop
			n.mu.Lock()
			n.sm = sm
			n.mu.Unlock()
			appendFrom(t, n, 1, 0, 0, 2, entry(1, "a"), entry(1, "b"))
			<-sm.entered

			done := make(chan InstallSnapshotReply, 1)
			go func() { done <- n.HandleInstallSnapshot(installArgs(1, 5, 1)) }()
			waitUntilLocking(t, "installSnapshot")
			tt.meanwhile.LeaderID, tt.meanwhile.PrevLogIndex, tt.meanwhile.PrevLogTerm = "n2", 2, 1
			if reply := n.HandleAppendEntries(tt.meanwhile); !reply.Success {
				t.Fatalf("AppendEntries = %+v, want success", reply)
			}
			release()

			select {
			case reply := <-done:
				if reply != tt.want {
					t.Errorf("reply = %+v, want %+v", reply, tt.want)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the request was not answered")
			}
			if s := n.Status(); s.CommitIndex != tt.commit || s.LastLogIndex != tt.lastIndex {
				t.Errorf("Status = %+v, want commit %d, last index %d", s, tt.commit, tt.lastIndex)
			}
			if len(rec.calls) != 0 {
				t.Errorf("persister calls = %v, want nothing installed", rec.calls)
			}
		})
	}
}

// TestApplyNextAfterInstallSnapshot is the apply loop having seen an entry to
// apply just before an installation covered it: there is then nothing to do.
func TestApplyNextAfterInstallSnapshot(t *testing.T) {
	sm := &recordingSM{}
	n := installNode(t, &MemoryPersister{}, sm, 2) // not started: 1 and 2 are still to apply
	if reply := n.HandleInstallSnapshot(installArgs(3, 7, 3)); !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	n.applyNext()
	if indices, _ := sm.applied(); !slices.Equal(indices, []int{7}) || n.Status().LastApplied != 7 {
		t.Errorf("state %v, Status %+v; want the snapshot's state alone", indices, n.Status())
	}
}
