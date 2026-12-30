package raft

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
)

// Single-node tests of the leader's heartbeats. newTimedNode uses
// ElectionTimeout 100ms, so the heartbeat interval is the default 100ms/3.
// The multi-node tests are in heartbeat_cluster_test.go.

// newLeader returns a started node n1 that has just won the election for
// term 1 against peers n2 and n3, and the transport it sent its heartbeats
// through. heartbeat answers the node's AppendEntries; nil means they fail.
func newLeader(t *testing.T, heartbeat func(context.Context, string, AppendEntriesArgs) (AppendEntriesReply, error)) (*Node, *scriptedTransport, *recordingPersister, *fakeclock.Clock) {
	t.Helper()
	tr := &scriptedTransport{vote: grantAll, appendEntries: heartbeat}
	p := &recordingPersister{}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Fatalf("Status = %+v, want leader of term 1", s)
	}
	return n, tr, p, clock
}

// acceptAll answers every heartbeat in the leader's own term.
func acceptAll(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{Term: args.Term, Success: true}, nil
}

// TestLeaderSendsHeartbeatsOnElection checks the first round of a new
// leadership: one AppendEntries per peer, at once, carrying the no-op entry
// of the new term (§8, D018) and nothing else.
func TestLeaderSendsHeartbeatsOnElection(t *testing.T) {
	_, tr, _, _ := newLeader(t, acceptAll)
	sent := tr.appendEntriesSent()
	if len(sent) != 2 {
		t.Fatalf("sent %d AppendEntries on winning, want 2 (one per peer, Figure 2 Leaders)", len(sent))
	}
	want := AppendEntriesArgs{Term: 1, LeaderID: "n1", PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 0}
	for _, args := range sent {
		if args.Term != want.Term || args.LeaderID != want.LeaderID || args.PrevLogIndex != want.PrevLogIndex ||
			args.PrevLogTerm != want.PrevLogTerm || args.LeaderCommit != want.LeaderCommit ||
			len(args.Entries) != 1 || args.Entries[0].Term != 1 || len(args.Entries[0].Command) != 0 {
			t.Errorf("heartbeat = %+v, want %+v carrying one empty entry of term 1", args, want)
		}
	}
}

func TestLeaderSendsHeartbeatEveryInterval(t *testing.T) {
	n, tr, _, clock := newLeader(t, acceptAll)
	interval := n.heartbeatInterval
	if interval != 100*time.Millisecond/3 {
		t.Fatalf("heartbeatInterval = %v, want ElectionTimeout/3", interval)
	}
	for round := 2; round <= 6; round++ {
		clock.Advance(interval - time.Nanosecond)
		n.WaitForRPCs()
		if got, want := len(tr.appendEntriesSent()), 2*(round-1); got != want {
			t.Fatalf("1ns before round %d: %d heartbeats sent, want %d", round, got, want)
		}
		clock.Advance(time.Nanosecond)
		n.WaitForRPCs()
		if got, want := len(tr.appendEntriesSent()), 2*round; got != want {
			t.Fatalf("at round %d: %d heartbeats sent, want %d", round, got, want)
		}
	}
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("Status = %+v, want still leader of term 1", s)
	}
}

func TestHeartbeatDescribesEntryBeforeNextIndex(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll, appendEntries: acceptAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	n.mu.Lock()
	if err := n.setTermAndVote(2, ""); err != nil {
		t.Fatal(err)
	}
	seedLog(t, n, LogEntry{Term: 1}, LogEntry{Term: 2})
	n.commitIndex = 1
	n.mu.Unlock()
	fire(t, n, clock) // leader of term 3, nextIndex 3 for both peers

	for _, args := range tr.appendEntriesSent() {
		if args.Term != 3 || args.PrevLogIndex != 2 || args.PrevLogTerm != 2 || args.LeaderCommit != 1 {
			t.Errorf("heartbeat = %+v, want Term 3, PrevLogIndex 2, PrevLogTerm 2, LeaderCommit 1", args)
		}
	}
}

func TestLeaderStepsDownOnHigherTermInHeartbeatReply(t *testing.T) {
	deposed := false
	n, tr, p, clock := newLeader(t, func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if deposed && peer == "n2" {
			return AppendEntriesReply{Term: 4}, nil
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	})
	deposed = true // read by the heartbeats of the next round, after WaitForRPCs
	fire(t, n, clock)
	s := n.Status()
	if s.Role != Follower || s.Term != 4 || s.VotedFor != "" {
		t.Fatalf("Status = %+v, want follower in term 4 with no vote", s)
	}
	if got, _ := p.LoadState(); got != (PersistentState{CurrentTerm: 4}) {
		t.Errorf("persisted %+v, want term 4 with no vote", got)
	}
	n.mu.Lock()
	if n.nextIndex != nil || n.matchIndex != nil || n.appendInFlight != nil || n.leaderCtx != nil {
		t.Error("deposed leader kept its leader state")
	}
	n.mu.Unlock()

	// The heartbeat timer is gone: the next timer is the election timeout,
	// which starts an election in term 5 without sending any heartbeat.
	sent := len(tr.appendEntriesSent())
	fire(t, n, clock)
	if s := n.Status(); s.Term != 5 || s.Role != Leader {
		t.Errorf("Status = %+v, want a new election won in term 5", s)
	}
	for _, args := range tr.appendEntriesSent()[sent:] {
		if args.Term != 5 {
			t.Errorf("heartbeat for term %d sent after stepping down, want only term 5's", args.Term)
		}
	}
}

// TestSteppingDownCancelsHeartbeatsInFlight: n2 never answers the first
// heartbeat, n3 answers it with a higher term. Stepping down must cancel
// the heartbeat to n2, or WaitForRPCs (inside fire) would hang.
func TestSteppingDownCancelsHeartbeatsInFlight(t *testing.T) {
	cancelled := make(chan struct{}, 10)
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer == "n3" {
			return AppendEntriesReply{Term: args.Term + 1}, nil
		}
		select {
		case <-ctx.Done():
			cancelled <- struct{}{}
			return AppendEntriesReply{}, ctx.Err()
		case <-time.After(10 * time.Second):
			// Fail rather than hang the test binary.
			return AppendEntriesReply{}, errors.New("heartbeat to n2 was not cancelled within 10s")
		}
	}}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	fire(t, n, clock) // wins term 1, then is deposed by n3's reply
	if s := n.Status(); s.Role != Follower || s.Term != 2 {
		t.Fatalf("Status = %+v, want follower in term 2", s)
	}
	if len(cancelled) != 1 {
		t.Errorf("%d heartbeats to n2 were cancelled, want 1", len(cancelled))
	}
}

func TestStopStopsHeartbeats(t *testing.T) {
	n, tr, _, clock := newLeader(t, acceptAll)
	n.Stop()
	if _, ok := clock.Next(); ok {
		t.Error("a timer is still pending after Stop")
	}
	sent := len(tr.appendEntriesSent())
	clock.Advance(time.Second)
	if got := len(tr.appendEntriesSent()); got != sent {
		t.Errorf("%d heartbeats sent after Stop", got-sent)
	}
	if s := n.Status(); s.Role != Leader {
		t.Errorf("Status = %+v, want the stopped node to keep its role for inspection", s)
	}
}

// TestStaleHeartbeatTimerCallbackIsIgnored covers the role and generation
// checks in onHeartbeatTimeout, with a clock whose stop never wins (see
// leakyClock). A heartbeat timer that fired just before its leader stepped
// down must not send heartbeats: not while the node is a follower (the
// role check), and not after it has been elected again (the generation
// check), when it would otherwise run two heartbeat timers at once.
func TestStaleHeartbeatTimerCallbackIsIgnored(t *testing.T) {
	clock := &leakyClock{}
	tr := &scriptedTransport{vote: grantAll}
	cfg := validConfig()
	cfg.Clock = clock
	cfg.Transport = tr
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)

	clock.callback(0)() // election timeout: wins term 1
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Leader {
		t.Fatalf("Status = %+v, want leader", s)
	}
	// The last timer armed is the heartbeat timer: becomeLeader arms it
	// after the election timer that startElection re-armed.
	heartbeatTimer := clock.callback(clock.count() - 1)

	if r := n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: "n2"}); !r.Success {
		t.Fatalf("heartbeat from the term 2 leader rejected: %+v", r)
	}
	sent := len(tr.appendEntriesSent())
	heartbeatTimer()
	n.WaitForRPCs()
	if got := len(tr.appendEntriesSent()); got != sent {
		t.Errorf("stale heartbeat timer sent %d heartbeats after the node stepped down", got-sent)
	}

	// The election timer the term 2 heartbeat reset is the last one armed.
	// Firing it makes the node leader again, of term 3.
	clock.callback(clock.count() - 1)()
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Leader || s.Term != 3 {
		t.Fatalf("Status = %+v, want leader of term 3", s)
	}
	sent = len(tr.appendEntriesSent())
	heartbeatTimer() // term 1's timer, firing late
	n.WaitForRPCs()
	if got := len(tr.appendEntriesSent()); got != sent {
		t.Errorf("term 1's heartbeat timer sent %d heartbeats for the term 3 leader, want 0", got-sent)
	}
}
