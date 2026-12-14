package raft

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// recordingSM is a StateMachine that records every Apply call and can hold
// them back: while block is non-nil each Apply waits for it to be closed.
type recordingSM struct {
	mu      sync.Mutex
	indices []int
	cmds    []string
	calls   []int // the indices Apply was called with; Restore adds none
	block   chan struct{}
	entered chan struct{} // receives once per Apply that has started
}

func (r *recordingSM) Apply(index int, command []byte) {
	r.mu.Lock()
	block := r.block
	r.mu.Unlock()
	if r.entered != nil {
		r.entered <- struct{}{}
	}
	if block != nil {
		<-block
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indices = append(r.indices, index)
	r.cmds = append(r.cmds, string(command))
	r.calls = append(r.calls, index)
}

// recordedState is the snapshot form of a recordingSM.
type recordedState struct {
	Indices []int
	Cmds    []string
}

func (r *recordingSM) Snapshot() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, err := json.Marshal(recordedState{r.indices, r.cmds})
	if err != nil {
		panic(err)
	}
	return data
}

func (r *recordingSM) Restore(data []byte) error {
	var s recordedState
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.indices, r.cmds = s.Indices, s.Cmds
	return nil
}

func (r *recordingSM) applied() (indices []int, cmds []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.indices), slices.Clone(r.cmds)
}

// startSingleNodeLeader starts a one-node cluster over sm and fires its
// election timeout, so it is the leader of term 1 and commits whatever it
// proposes at once.
func startSingleNodeLeader(t *testing.T, sm StateMachine) *Node {
	t.Helper()
	cfg := validConfig()
	cfg.Peers = nil
	cfg.StateMachine = sm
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
	if s := n.Status(); s.Role != Leader {
		t.Fatalf("Status = %+v, want a leader", s)
	}
	return n
}

// waitUntilParked blocks until some goroutine is blocked in a select inside
// the function whose name contains fn, which it finds in the goroutine
// dump, and fails the test if that takes more than 10 seconds.
func waitUntilParked(t *testing.T, fn string) {
	t.Helper()
	waitUntilBlocked(t, "[select", fn)
}

// waitUntilBlocked blocks until the goroutine dump shows one in state with fn
// in its stack, and fails the test if that takes more than 10 seconds.
func waitUntilBlocked(t *testing.T, state, fn string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); runtime.Gosched() {
		buf := make([]byte, 1<<20)
		dump := string(buf[:runtime.Stack(buf, true)])
		for _, g := range strings.Split(dump, "\n\n") {
			if strings.Contains(g, state) && strings.Contains(g, fn) {
				return
			}
		}
	}
	t.Fatalf("no goroutine in state %s] in %s", state, fn)
}

// waitFor calls WaitApplied with a generous deadline, so a hang fails the
// test instead of blocking it.
func waitFor(t *testing.T, n *Node, index, term int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return n.WaitApplied(ctx, index, term)
}

// TestApplyLoopAppliesCommittedEntriesInOrder checks Figure 2's apply rule
// on a single-node cluster, where Propose commits at once: every entry
// reaches the state machine once, in index order, with its own command. The
// first entry is the leader's no-op (D018), which the state machine sees as
// an empty command.
func TestApplyLoopAppliesCommittedEntriesInOrder(t *testing.T) {
	sm := &recordingSM{}
	n := startSingleNodeLeader(t, sm)
	var last int
	for _, c := range []string{"a", "b", "c", "d"} {
		index, term, ok := n.Propose([]byte(c))
		if !ok {
			t.Fatalf("Propose(%q) refused", c)
		}
		last = index
		if err := waitFor(t, n, index, term); err != nil {
			t.Fatalf("WaitApplied(%d): %v", index, err)
		}
	}
	indices, cmds := sm.applied()
	if want := []int{1, 2, 3, 4, 5}; !slices.Equal(indices, want) {
		t.Errorf("applied indices = %v, want %v", indices, want)
	}
	if want := []string{"", "a", "b", "c", "d"}; !slices.Equal(cmds, want) {
		t.Errorf("applied commands = %v, want %v", cmds, want)
	}
	if s := n.Status(); s.LastApplied != last || s.CommitIndex != last {
		t.Errorf("Status = %+v, want LastApplied and CommitIndex %d", s, last)
	}
}

// TestApplyLoopDoesNotHoldTheLock checks that Apply runs without n.mu:
// while the state machine is stuck in Apply, the node still answers
// Status and Propose, and LastApplied only moves once Apply returns.
func TestApplyLoopDoesNotHoldTheLock(t *testing.T) {
	sm := &recordingSM{block: make(chan struct{}), entered: make(chan struct{}, 8)}
	n := startSingleNodeLeader(t, sm)
	// Index 1 is the leader's no-op, which blocks in Apply first.
	index, term, _ := n.Propose([]byte("a"))
	<-sm.entered // Apply is running and stuck

	done := make(chan Status)
	go func() {
		n.Propose([]byte("b")) // needs n.mu
		done <- n.Status()
	}()
	select {
	case s := <-done:
		if s.LastApplied != 0 || s.CommitIndex != 3 {
			t.Errorf("Status during Apply = %+v, want LastApplied 0 and CommitIndex 3", s)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Propose and Status blocked while Apply was running")
	}

	close(sm.block)
	if err := waitFor(t, n, index, term); err != nil {
		t.Fatalf("WaitApplied: %v", err)
	}
	if err := waitFor(t, n, 3, term); err != nil {
		t.Fatalf("WaitApplied: %v", err)
	}
	if indices, _ := sm.applied(); !slices.Equal(indices, []int{1, 2, 3}) {
		t.Errorf("applied indices = %v, want [1 2 3]", indices)
	}
}

// TestWaitAppliedEndings covers how WaitApplied ends other than by the
// entry being applied normally.
func TestWaitAppliedEndings(t *testing.T) {
	t.Run("a replaced entry", func(t *testing.T) {
		sm := &recordingSM{}
		n := startSingleNodeLeader(t, sm)
		index, term, _ := n.Propose([]byte("a"))
		if err := waitFor(t, n, index, term); err != nil {
			t.Fatal(err)
		}
		// The same index with another term is what a proposer sees when
		// a different leader's entry took its place.
		if err := waitFor(t, n, index, term+1); !errors.Is(err, ErrEntryReplaced) {
			t.Errorf("WaitApplied with the wrong term = %v, want ErrEntryReplaced", err)
		}
	})
	t.Run("context ends first", func(t *testing.T) {
		sm := &recordingSM{block: make(chan struct{}), entered: make(chan struct{}, 8)}
		n := startSingleNodeLeader(t, sm)
		t.Cleanup(func() { close(sm.block) })
		index, term, _ := n.Propose([]byte("a"))
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := n.WaitApplied(ctx, index, term); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("WaitApplied = %v, want context.DeadlineExceeded", err)
		}
	})
	t.Run("node stopped while waiting", func(t *testing.T) {
		n := startSingleNodeLeader(t, &recordingSM{})
		errc := make(chan error, 1)
		go func() { errc <- waitFor(t, n, 5, 1) }() // index 5 never exists
		// Stop must wake a waiter that is already blocked, not only
		// refuse a new one, so wait until the waiter is parked.
		waitUntilParked(t, "(*Node).WaitApplied")
		n.Stop()
		if err := <-errc; !errors.Is(err, ErrStopped) {
			t.Errorf("WaitApplied = %v, want ErrStopped", err)
		}
	})
}

// TestStopEndsApplyLoop checks that Stop waits for an Apply in progress
// and that nothing is applied afterwards, even though the node still
// commits entries when told to.
func TestStopEndsApplyLoop(t *testing.T) {
	sm := &recordingSM{block: make(chan struct{}), entered: make(chan struct{}, 8)}
	n := startSingleNodeLeader(t, sm)
	n.Propose([]byte("a"))
	n.Propose([]byte("b"))
	<-sm.entered

	stopped := make(chan struct{})
	go func() { n.Stop(); close(stopped) }()
	// Wait until Stop has marked the node stopped, which it does before it
	// waits for the apply loop, and then check that it does wait.
	for deadline := time.Now().Add(10 * time.Second); ; runtime.Gosched() {
		n.mu.Lock()
		isStopped := n.stopped
		n.mu.Unlock()
		if isStopped {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Stop did not mark the node stopped")
		}
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while Apply was still running")
	case <-time.After(20 * time.Millisecond):
	}
	close(sm.block)
	<-stopped

	indices, _ := sm.applied()
	if !slices.Equal(indices, []int{1}) {
		t.Errorf("applied indices = %v, want only [1]: Stop lets the running Apply finish and applies nothing after it", indices)
	}
	if s := n.Status(); s.LastApplied != 1 {
		t.Errorf("LastApplied = %d, want 1", s.LastApplied)
	}
}

// TestLeaderID checks where Status.LeaderID comes from: a leader names
// itself, a follower names the sender of a valid AppendEntries of its
// term, and raising the term forgets it.
func TestLeaderID(t *testing.T) {
	n, _ := newNodeWithState(t, nodeState{term: 1, role: Follower})
	if got := n.Status().LeaderID; got != "" {
		t.Fatalf("LeaderID of a new node = %q, want empty", got)
	}

	// A request that is rejected as malformed names no leader.
	n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "stranger"})
	if got := n.Status().LeaderID; got != "" {
		t.Errorf("LeaderID after a malformed request = %q, want empty", got)
	}
	// So does a stale one.
	n.HandleAppendEntries(AppendEntriesArgs{Term: 0, LeaderID: "n2"})
	if got := n.Status().LeaderID; got != "" {
		t.Errorf("LeaderID after a stale request = %q, want empty", got)
	}

	n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2"})
	if got := n.Status().LeaderID; got != "n2" {
		t.Errorf("LeaderID after a heartbeat from n2 = %q, want n2", got)
	}
	// A log mismatch (rule 2) still means n2 is the leader of this term.
	n.HandleAppendEntries(AppendEntriesArgs{Term: 1, LeaderID: "n2", PrevLogIndex: 5, PrevLogTerm: 1})
	if got := n.Status().LeaderID; got != "n2" {
		t.Errorf("LeaderID after a mismatched request from n2 = %q, want n2", got)
	}

	// A vote request of the same term changes nothing; of a higher term it
	// moves the node to that term, where nobody is known to lead.
	n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "n3"})
	if got := n.Status().LeaderID; got != "n2" {
		t.Errorf("LeaderID after a same-term vote request = %q, want n2", got)
	}
	n.HandleRequestVote(RequestVoteArgs{Term: 2, CandidateID: "n3"})
	if s := n.Status(); s.Term != 2 || s.LeaderID != "" {
		t.Errorf("Status after a vote request of term 2 = %+v, want term 2 and no leader", s)
	}

	n.HandleAppendEntries(AppendEntriesArgs{Term: 3, LeaderID: "n4"})
	if got := n.Status().LeaderID; got != "n4" {
		t.Errorf("LeaderID after a heartbeat of term 3 from n4 = %q, want n4", got)
	}
}

// TestLeaderIDOfALeader checks that a node that wins an election names
// itself.
func TestLeaderIDOfALeader(t *testing.T) {
	n := startSingleNodeLeader(t, &recordingSM{})
	if s := n.Status(); s.LeaderID != s.ID {
		t.Errorf("Status = %+v, want LeaderID %q", s, s.ID)
	}
}
