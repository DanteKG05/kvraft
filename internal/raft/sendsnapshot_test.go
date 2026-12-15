package raft

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// lagger stands for a peer whose log is a prefix of the leader's: it holds
// entries 1 to held, refuses a request that does not follow on from them, and
// takes a snapshot whole (D029). While down it answers nothing.
type lagger struct {
	mu   sync.Mutex
	down bool
	held int
}

func (l *lagger) setDown(down bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.down = down
}

func (l *lagger) heldIndex() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

func (l *lagger) appendEntries(_ context.Context, _ string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		return AppendEntriesReply{}, errors.New("unreachable")
	}
	if args.PrevLogIndex > l.held {
		return AppendEntriesReply{Term: args.Term}, nil
	}
	l.held = max(l.held, args.PrevLogIndex+len(args.Entries))
	return AppendEntriesReply{Term: args.Term, Success: true}, nil
}

func (l *lagger) installSnapshot(_ context.Context, _ string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.down {
		return InstallSnapshotReply{}, errors.New("unreachable")
	}
	l.held = max(l.held, args.Snapshot.LastIncludedIndex)
	return InstallSnapshotReply{Term: args.Term, Success: true}, nil
}

// laggingPeerCluster starts n1 as the leader of a three-node cluster whose
// snapshots are every 3 entries. n2 answers everything; n3 is a lagger that
// holds the no-op and then goes down while n1 writes "a" to "g" (indices 2 to
// 8). By then n1 has snapshots at 3 and 6 and has discarded through 3, which
// is past what n3 holds. n3 is still down when it returns.
func laggingPeerCluster(t *testing.T) (n *Node, tr *scriptedTransport, n3 *lagger, clock interface{ AdvanceToNext() bool }) {
	t.Helper()
	n3 = &lagger{}
	tr = &scriptedTransport{vote: grantAll, installSnapshot: n3.installSnapshot}
	tr.appendEntries = func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer == "n3" {
			return n3.appendEntries(ctx, peer, args)
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}
	node, fc := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	node.mu.Lock()
	node.snapshotThreshold = 3
	node.mu.Unlock()
	fire(t, node, fc) // wins, and both peers store the no-op at index 1
	if got := n3.heldIndex(); got != 1 {
		t.Fatalf("n3 holds %d entries, want 1", got)
	}

	n3.setDown(true)
	for _, c := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		proposeApplied(t, node, c)
		node.WaitForRPCs()
	}
	if base := node.BaseIndex(); base != 3 {
		t.Fatalf("base = %d, want 3: a snapshot at 6, keeping the last 3 entries", base)
	}
	return node, tr, n3, fc
}

// TestLeaderSendsItsSnapshotToAPeerBehindTheBase checks the whole exchange: a
// peer that needs entries the leader has discarded is sent the snapshot, not
// just once but until it has installed it, and then AppendEntries carries on
// from the snapshot's last entry.
func TestLeaderSendsItsSnapshotToAPeerBehindTheBase(t *testing.T) {
	n, tr, n3, clock := laggingPeerCluster(t)
	term := n.Status().Term

	// While n3 was down the leader tried once: time stood still, and a
	// peer is sent no more than one snapshot per heartbeat interval.
	failed := len(tr.snapshotsSent())
	if failed != 1 {
		t.Fatalf("sent %d snapshots while n3 was down, want 1", failed)
	}
	n3.setDown(false)
	appendsBefore := len(tr.appendEntriesSent())
	if !clock.AdvanceToNext() { // a heartbeat
		t.Fatal("no heartbeat timer pending")
	}
	n.WaitForRPCs()

	sent := tr.snapshotsSent()[failed:]
	if len(sent) != 1 {
		t.Fatalf("sent %d snapshots, want 1", len(sent))
	}
	args := sent[0]
	if args.Term != term || args.LeaderID != "n1" ||
		args.Snapshot.LastIncludedIndex != 6 || args.Snapshot.LastIncludedTerm != term {
		t.Errorf("InstallSnapshot args = %+v, want the leader's snapshot at 6 of term %d", args, term)
	}
	if got := n3.heldIndex(); got != 8 {
		t.Errorf("n3 holds %d entries after the snapshot and the entries after it, want 8", got)
	}
	if s := n.leaderStateForTest(); s.match["n3"] != 8 || s.next["n3"] != 9 {
		t.Errorf("(matchIndex, nextIndex) of n3 = (%d, %d), want (8, 9)", s.match["n3"], s.next["n3"])
	}
	// n3 was sent a heartbeat after the base (3), then the entries after the
	// snapshot (PrevLogIndex 6), and nothing that needed the discarded ones.
	var prev []int
	for _, a := range tr.appendEntriesSent()[appendsBefore:] {
		prev = append(prev, a.PrevLogIndex)
	}
	slices.Sort(prev)
	if want := []int{3, 6, 8}; !slices.Equal(prev, want) {
		t.Errorf("the requests after the heartbeat had PrevLogIndex %v, want %v (n2's heartbeat, the probe, the follow-up)", prev, want)
	}

	// Caught up, n3 is not sent another snapshot.
	clock.AdvanceToNext()
	n.WaitForRPCs()
	if got := len(tr.snapshotsSent()); got != failed+1 {
		t.Errorf("sent %d snapshots after the next heartbeat, want still %d", got, failed+1)
	}
}

// TestLeaderSendsOneSnapshotAtATime checks that heartbeats do not pile
// snapshots up behind one that is outstanding, and that each of them still
// tells the peer the leader is alive, with a request the peer can answer
// whatever its log holds (D029, D030).
func TestLeaderSendsOneSnapshotAtATime(t *testing.T) {
	n, tr, n3, clock := laggingPeerCluster(t)
	release := make(chan struct{})
	released := sync.OnceFunc(func() { close(release) })
	t.Cleanup(released) // before the node's Stop, which waits for the RPC
	started := make(chan struct{}, 8)
	tr.installSnapshot = func(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return InstallSnapshotReply{}, ctx.Err()
		}
		return n3.installSnapshot(ctx, peer, args)
	}

	n3.setDown(false)
	before := len(tr.appendEntriesSent())
	snapshotsBefore := len(tr.snapshotsSent())
	clock.AdvanceToNext() // the first heartbeat starts the snapshot
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot was sent")
	}
	for range 3 {
		clock.AdvanceToNext() // more heartbeats while it is outstanding
	}
	probes := func() (count int) {
		for _, a := range tr.appendEntriesSent()[before:] {
			if a.PrevLogIndex == 3 && len(a.Entries) == 0 { // after the base, no entries
				count++
			}
		}
		return count
	}
	for deadline := time.Now().Add(10 * time.Second); probes() < 4; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("n3 was sent %d heartbeats after the base, want 4", probes())
		}
	}
	if got := len(tr.snapshotsSent()) - snapshotsBefore; got != 1 {
		t.Errorf("sent %d snapshots while one was outstanding, want 1", got)
	}

	released()
	n.WaitForRPCs()
	if got, want := n3.heldIndex(), n.Status().LastLogIndex; got != want {
		t.Errorf("n3 holds %d entries once the snapshot is in, want %d", got, want)
	}
}

// TestLeaderSendsASnapshotAgainAfterAFailure checks that a snapshot that was
// lost, or that the peer refused, is sent again by the next request, and
// nothing moves meanwhile.
func TestLeaderSendsASnapshotAgainAfterAFailure(t *testing.T) {
	n, tr, n3, clock := laggingPeerCluster(t)
	var attempts int
	tr.installSnapshot = func(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
		attempts++ // one RPC at a time, and WaitForRPCs orders the reads
		switch attempts {
		case 1:
			return InstallSnapshotReply{}, errors.New("dropped")
		case 2:
			return InstallSnapshotReply{Term: args.Term}, nil // could not save it
		}
		return n3.installSnapshot(ctx, peer, args)
	}
	n3.setDown(false)
	snapshotsBefore := len(tr.snapshotsSent())
	for want := 1; want <= 2; want++ {
		clock.AdvanceToNext()
		n.WaitForRPCs()
		if got := len(tr.snapshotsSent()) - snapshotsBefore; got != want {
			t.Fatalf("sent %d snapshots, want %d", got, want)
		}
		if s := n.leaderStateForTest(); s.match["n3"] != 1 || s.next["n3"] > 3 {
			t.Fatalf("(matchIndex, nextIndex) of n3 = (%d, %d) after a failure, want (1, at most 3)", s.match["n3"], s.next["n3"])
		}
	}
	clock.AdvanceToNext()
	n.WaitForRPCs()
	if s := n.leaderStateForTest(); s.match["n3"] != 8 {
		t.Errorf("matchIndex of n3 = %d, want 8", s.match["n3"])
	}
}

// TestNoSnapshotToSend checks that a leader with no saved snapshot sends none
// and tries again at the next request, rather than waiting for a reply that
// cannot come.
func TestNoSnapshotToSend(t *testing.T) {
	tr := &scriptedTransport{}
	cfg := validConfig()
	cfg.Transport = tr
	n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 6, term: 3})
	n.mu.Lock()
	n.role = Leader
	n.leaderCtx = context.Background()
	n.nextIndex = map[string]int{"n2": 2, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.snapshotSends = map[string]snapshotSend{}
	n.sendAppendEntriesTo("n2")
	n.mu.Unlock()
	n.WaitForRPCs()

	if got := tr.snapshotsSent(); len(got) != 0 {
		t.Errorf("sent %+v, want no snapshot: none is saved", got)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.snapshotSends["n2"].outstanding {
		t.Error("a snapshot is still marked outstanding")
	}
}

// TestHandleInstallSnapshotReply covers each way a reply moves the leader's
// state, on a leader n1 of a 3-node cluster with its log based at 5 and
// entries 6 to 8, that is not running, so no follow-up request is sent.
func TestHandleInstallSnapshotReply(t *testing.T) {
	snap := func(index int) Snapshot { return Snapshot{LastIncludedIndex: index, LastIncludedTerm: 3} }
	tests := []struct {
		name        string
		notLeader   bool // n1 is a follower already
		args        InstallSnapshotArgs
		reply       InstallSnapshotReply
		err         error
		match, next int // of n2 before the reply
		wantMatch   int
		wantNext    int
		wantCommit  int
		wantTerm    int
		wantRole    Role
		wantOut     bool // n2 still has a snapshot outstanding
	}{
		{name: "success", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 3, Success: true},
			next: 3, wantMatch: 7, wantNext: 8, wantCommit: 7, wantTerm: 3, wantRole: Leader},
		{name: "success twice", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 3, Success: true},
			match: 7, next: 8, wantMatch: 7, wantNext: 8, wantCommit: 7, wantTerm: 3, wantRole: Leader},
		{name: "late success, peer is further on", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(6)}, reply: InstallSnapshotReply{Term: 3, Success: true},
			match: 8, next: 9, wantMatch: 8, wantNext: 9, wantCommit: 8, wantTerm: 3, wantRole: Leader},
		{name: "refused", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 3},
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 3, wantRole: Leader},
		{name: "failed RPC", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, err: errors.New("dropped"),
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 3, wantRole: Leader},
		{name: "the peer could not adopt the term", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 2, Success: true},
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 3, wantRole: Leader},
		{name: "a reply for an earlier term", args: InstallSnapshotArgs{Term: 2, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 3, Success: true},
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 3, wantRole: Leader, wantOut: true},
		{name: "a newer term deposes the leader", args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 4},
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 4, wantRole: Follower},
		{name: "not the leader any more", notLeader: true, args: InstallSnapshotArgs{Term: 3, Snapshot: snap(7)}, reply: InstallSnapshotReply{Term: 3, Success: true},
			next: 3, wantNext: 3, wantCommit: 6, wantTerm: 3, wantRole: Follower},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{3, 3, 3}, commit: 6, term: 3})
			n.mu.Lock()
			n.role = Leader
			n.nextIndex = map[string]int{"n2": tt.next, "n3": 9}
			n.matchIndex = map[string]int{"n2": tt.match, "n3": 0}
			n.snapshotSends = map[string]snapshotSend{"n2": {outstanding: true}}
			if tt.notLeader {
				n.becomeFollower()
			}
			n.mu.Unlock()

			n.handleInstallSnapshotReply("n2", tt.args, tt.reply, tt.err)

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.role != tt.wantRole || n.currentTerm != tt.wantTerm {
				t.Errorf("(role, term) = (%v, %d), want (%v, %d)", n.role, n.currentTerm, tt.wantRole, tt.wantTerm)
			}
			if tt.wantRole == Leader {
				if n.matchIndex["n2"] != tt.wantMatch || n.nextIndex["n2"] != tt.wantNext || n.commitIndex != tt.wantCommit {
					t.Errorf("(matchIndex, nextIndex, commitIndex) = (%d, %d, %d), want (%d, %d, %d)",
						n.matchIndex["n2"], n.nextIndex["n2"], n.commitIndex, tt.wantMatch, tt.wantNext, tt.wantCommit)
				}
				if got := n.snapshotSends["n2"].outstanding; got != tt.wantOut {
					t.Errorf("snapshot outstanding = %v, want %v", got, tt.wantOut)
				}
			}
		})
	}
}

// TestBackOffReachesTheCompactedBase checks that refusals walk nextIndex down
// to the base, where the peer needs the snapshot, and no further; and that a
// peer answering the heartbeat after the base is back in step.
func TestBackOffReachesTheCompactedBase(t *testing.T) {
	cfg := validConfig()
	n, _ := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{2, 2, 2}, commit: 5, term: 2})
	n.mu.Lock()
	n.role = Leader
	n.nextIndex = map[string]int{"n2": 8, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.snapshotSends = map[string]snapshotSend{}
	n.mu.Unlock()
	// A refusal at 5 puts nextIndex at 5, which needs the snapshot. A second
	// refusal of the same request, or of the heartbeat after the base that is
	// sent meanwhile (PrevLogIndex 5 while nextIndex is 5), changes nothing.
	for _, step := range []struct{ prev, want int }{{7, 7}, {6, 6}, {5, 5}, {5, 5}} {
		args := AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: step.prev}
		n.handleAppendEntriesReply("n2", args, AppendEntriesReply{Term: 2}, nil)
		if got := n.leaderStateForTest().next["n2"]; got != step.want {
			t.Fatalf("after a refusal at PrevLogIndex %d, nextIndex = %d, want %d", step.prev, got, step.want)
		}
	}
	// The peer has the entry at the base after all: the heartbeat succeeds.
	args := AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: 5, PrevLogTerm: 2}
	n.handleAppendEntriesReply("n2", args, AppendEntriesReply{Term: 2, Success: true}, nil)
	if s := n.leaderStateForTest(); s.match["n2"] != 5 || s.next["n2"] != 6 {
		t.Errorf("(matchIndex, nextIndex) = (%d, %d) after the peer matched the base, want (5, 6)", s.match["n2"], s.next["n2"])
	}
}
