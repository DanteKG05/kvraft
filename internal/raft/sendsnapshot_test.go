package raft

import (
	"context"
	"errors"
	"fmt"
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
	return laggingPeerClusterFrom(t, 1)
}

// laggingPeerClusterFrom is laggingPeerCluster with n3 going down once it
// holds the first holds entries instead of the first one. Its last entries are
// then missing from n3 but not the ones the leader has discarded if holds
// is at least the base, 3.
func laggingPeerClusterFrom(t *testing.T, holds int) (n *Node, tr *scriptedTransport, n3 *lagger, clock interface{ AdvanceToNext() bool }) {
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

	n3.setDown(n3.heldIndex() >= holds)
	for _, c := range []string{"a", "b", "c", "d", "e", "f", "g"} {
		proposeApplied(t, node, c)
		node.WaitForRPCs()
		n3.setDown(n3.heldIndex() >= holds)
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
	// n3 was sent a heartbeat after the base (3), then the entries after what
	// it holds, and nothing that needed the discarded ones. The entries follow
	// the snapshot (PrevLogIndex 6) when its reply is processed first. If the
	// heartbeat's reply is, they follow the heartbeat instead (PrevLogIndex 3,
	// D043): n3 had installed the snapshot by then, so it matched at 3, and
	// the leader sends from there without waiting for the snapshot's reply.
	var prev []int
	for _, a := range tr.appendEntriesSent()[appendsBefore:] {
		prev = append(prev, a.PrevLogIndex)
	}
	slices.Sort(prev)
	// 8 is n2's heartbeat.
	if !slices.Equal(prev, []int{3, 6, 8}) && !slices.Equal(prev, []int{3, 3, 8}) {
		t.Errorf("the requests after the heartbeat had PrevLogIndex %v, want [3 6 8] or [3 3 8] (the probe, the follow-up, n2's heartbeat)", prev)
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

	probe := make(chan struct{}, 16)
	appendEntries := tr.appendEntries
	tr.appendEntries = func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		if peer == "n3" && args.PrevLogIndex == 3 && len(args.Entries) == 0 {
			probe <- struct{}{}
		}
		return appendEntries(ctx, peer, args)
	}
	n3.setDown(false)
	snapshotsBefore := len(tr.snapshotsSent())
	clock.AdvanceToNext() // the first heartbeat starts the snapshot
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot was sent")
	}
	for range 3 {
		// WaitForRPCs cannot wait here, since the snapshot is held, so wait
		// for n2's reply to the round just sent: a leader that has not
		// recorded it by the next tick, an election timeout later, steps down
		// instead of sending the heartbeat this test counts (D041).
		waitForReply(t, n, "n2")
		// n3 has one AppendEntries outstanding at a time (D043), so the
		// next heartbeat to it goes out only once the last has been answered.
		waitForReply(t, n, "n3")
		clock.AdvanceToNext() // more heartbeats while it is outstanding
	}
	// Each heartbeat to n3 is a request after the base with no entries.
	for i := range 4 {
		select {
		case <-probe:
		case <-time.After(10 * time.Second):
			t.Fatalf("n3 was sent %d heartbeats after the base, want 4", i)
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

// TestPeerWithinTheKeptEntriesIsNotSentASnapshot checks what the margin of
// one threshold behind each snapshot is for: a peer that is behind, but by
// less than the entries the leader kept, is brought up to date with
// AppendEntries and never sees the state.
func TestPeerWithinTheKeptEntriesIsNotSentASnapshot(t *testing.T) {
	// n3 holds entries 1 to 5 when it goes down; the leader's base is 3.
	n, tr, n3, clock := laggingPeerClusterFrom(t, 5)
	if got := n3.heldIndex(); got != 5 {
		t.Fatalf("n3 holds %d entries, want 5", got)
	}
	n3.setDown(false)
	clock.AdvanceToNext()
	n.WaitForRPCs()
	if got := len(tr.snapshotsSent()); got != 0 {
		t.Errorf("sent %d snapshots to a peer that was 3 entries behind, want none", got)
	}
	if got, want := n3.heldIndex(), n.Status().LastLogIndex; got != want {
		t.Errorf("n3 holds %d entries, want %d", got, want)
	}
}

// TestSnapshotIsSentWhileAHeartbeatIsOutstanding: a peer behind the base is
// sent the snapshot even though an AppendEntries to it is outstanding (D043).
// That request can hang for an election timeout, and the snapshot has its own
// limit (D030), so it must not wait behind it. The outstanding request also
// means no second AppendEntries goes out.
func TestSnapshotIsSentWhileAHeartbeatIsOutstanding(t *testing.T) {
	tr := &scriptedTransport{}
	var peer lagger // n2 holds nothing
	tr.installSnapshot = peer.installSnapshot
	cfg := validConfig()
	cfg.Transport = tr
	n, p := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{3, 3, 3}, commit: 6, term: 3})
	if err := p.SaveSnapshot(Snapshot{LastIncludedIndex: 5, LastIncludedTerm: 2, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	n.role = Leader
	n.leaderCtx = context.Background()
	n.nextIndex = map[string]int{"n2": 1, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.snapshotSends = map[string]snapshotSend{}
	n.appendInFlight = map[string]bool{"n2": true}
	n.sendAppendEntriesTo("n2")
	n.mu.Unlock()
	n.WaitForRPCs()

	if sent := tr.snapshotsSent(); len(sent) != 1 || sent[0].Snapshot.LastIncludedIndex != 5 {
		t.Errorf("sent %+v, want the snapshot at 5", sent)
	}
	if sent := tr.appendEntriesSent(); len(sent) != 0 {
		t.Errorf("sent %+v, want no AppendEntries while one is outstanding", sent)
	}
}

// TestLeaderWithAReplacedLogSendsItsSnapshotAtTheBase covers a leader whose
// log was replaced by a received snapshot (D028, D029): its base is the
// snapshot's last entry, and a peer that lacks entries at or before it is
// repaired by that snapshot.
func TestLeaderWithAReplacedLogSendsItsSnapshotAtTheBase(t *testing.T) {
	tr := &scriptedTransport{}
	var peer lagger // n2 holds nothing
	tr.installSnapshot = peer.installSnapshot
	cfg := validConfig()
	cfg.Transport = tr
	n, p := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{3, 3, 3}, commit: 6, term: 3})
	if err := p.SaveSnapshot(Snapshot{LastIncludedIndex: 5, LastIncludedTerm: 2, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	n.mu.Lock()
	n.role = Leader
	n.leaderCtx = context.Background()
	n.nextIndex = map[string]int{"n2": 1, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.snapshotSends = map[string]snapshotSend{}
	n.appendInFlight = map[string]bool{}
	n.sendAppendEntriesTo("n2")
	n.mu.Unlock()
	n.WaitForRPCs()

	sent := tr.snapshotsSent()
	if len(sent) != 1 || sent[0].Snapshot.LastIncludedIndex != 5 || string(sent[0].Snapshot.Data) != "state" {
		t.Fatalf("sent %+v, want the snapshot at 5 with its data", sent)
	}
	if s := n.leaderStateForTest(); s.match["n2"] != 5 || s.next["n2"] != 6 {
		t.Errorf("(matchIndex, nextIndex) of n2 = (%d, %d), want (5, 6)", s.match["n2"], s.next["n2"])
	}
}

// TestSnapshotStateDoesNotSurviveALeadership steps a leader down while a
// snapshot is outstanding, lets its reply arrive, and wins again: the reply
// must not touch the record of the new leadership.
func TestSnapshotStateDoesNotSurviveALeadership(t *testing.T) {
	n, tr, n3, clock := laggingPeerCluster(t)
	release := make(chan struct{})
	released := sync.OnceFunc(func() { close(release) })
	t.Cleanup(released)
	started := make(chan struct{}, 8)
	tr.installSnapshot = func(ctx context.Context, peer string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
		started <- struct{}{}
		<-release
		return n3.installSnapshot(ctx, peer, args)
	}
	n3.setDown(false)
	clock.AdvanceToNext()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("no snapshot was sent")
	}

	term := n.Status().Term
	// n2 leads a later term: n1 steps down with the snapshot outstanding.
	if reply := n.HandleAppendEntries(AppendEntriesArgs{Term: term + 1, LeaderID: "n2"}); !reply.Success {
		t.Fatalf("AppendEntries from the new leader = %+v, want success", reply)
	}
	n.mu.Lock()
	if n.role != Follower || n.snapshotSends != nil {
		t.Fatalf("(role, snapshotSends) = (%v, %v), want a follower with none", n.role, n.snapshotSends)
	}
	n.mu.Unlock()

	released() // the reply arrives to a node that is no longer the leader
	n.WaitForRPCs()
	for range 3 { // elects n1 again, in a later term
		if s := n.Status(); s.Role == Leader {
			break
		}
		clock.AdvanceToNext()
		n.WaitForRPCs()
	}
	if s := n.Status(); s.Role != Leader || s.Term <= term+1 {
		t.Fatalf("Status = %+v, want n1 leader of a term after %d", s, term+1)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.snapshotSends["n3"].outstanding {
		t.Error("the new leadership starts with a snapshot outstanding")
	}
}

// TestNoSnapshotToSend checks that a leader with no saved snapshot, or one that
// ends before its base, sends none and does not wait for a reply that cannot
// come: nothing stays marked as outstanding.
func TestNoSnapshotToSend(t *testing.T) {
	for _, saved := range []int{0, 4} { // none, and one before the base at 5
		t.Run(fmt.Sprintf("saved %d", saved), func(t *testing.T) {
			testNoSnapshotToSend(t, saved)
		})
	}
}

func testNoSnapshotToSend(t *testing.T, saved int) {
	tr := &scriptedTransport{}
	cfg := validConfig()
	cfg.Transport = tr
	n, p := newNodeWithBase(t, cfg, baseLog{base: 5, baseTerm: 2, terms: []int{2, 3, 3}, commit: 6, term: 3})
	if saved > 0 {
		if err := p.SaveSnapshot(Snapshot{LastIncludedIndex: saved, LastIncludedTerm: 2}); err != nil {
			t.Fatal(err)
		}
	}
	n.mu.Lock()
	n.role = Leader
	n.leaderCtx = context.Background()
	n.nextIndex = map[string]int{"n2": 2, "n3": 9}
	n.matchIndex = map[string]int{"n2": 0, "n3": 0}
	n.snapshotSends = map[string]snapshotSend{}
	n.appendInFlight = map[string]bool{}
	n.sendAppendEntriesTo("n2")
	n.mu.Unlock()
	n.WaitForRPCs()

	if got := tr.snapshotsSent(); len(got) != 0 {
		t.Errorf("sent %+v, want no snapshot: none covers the base", got)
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
	n.appendInFlight = map[string]bool{}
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
	// A snapshot ending at the base itself was installed meanwhile; the
	// refusal of the heartbeat that was sent before it arrives late.
	n.mu.Lock()
	n.matchIndex["n2"], n.nextIndex["n2"] = 5, 6
	n.mu.Unlock()
	n.handleAppendEntriesReply("n2", AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: 5}, AppendEntriesReply{Term: 2}, nil)
	if got := n.leaderStateForTest().next["n2"]; got != 6 {
		t.Fatalf("a late refusal moved nextIndex to %d, want 6", got)
	}
	n.mu.Lock()
	n.matchIndex["n2"], n.nextIndex["n2"] = 0, 5
	n.mu.Unlock()
	// The peer has the entry at the base after all: the heartbeat succeeds.
	args := AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: 5, PrevLogTerm: 2}
	n.handleAppendEntriesReply("n2", args, AppendEntriesReply{Term: 2, Success: true}, nil)
	if s := n.leaderStateForTest(); s.match["n2"] != 5 || s.next["n2"] != 6 {
		t.Errorf("(matchIndex, nextIndex) = (%d, %d) after the peer matched the base, want (5, 6)", s.match["n2"], s.next["n2"])
	}
}

// waitForReply waits until the leader n has recorded a reply from peer to the
// round it sent at the clock's current time, which a test that cannot use
// WaitForRPCs needs before it advances the clock again (checkquorum.go). It
// fails the test if that takes ten seconds, or if n is no longer a leader.
func waitForReply(t *testing.T, n *Node, peer string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) { // only the poll interval
		n.mu.Lock()
		now, role := n.clock.Now(), n.role
		recorded := !n.lastReply[peer].Before(now)
		n.mu.Unlock()
		if role != Leader {
			t.Fatalf("waiting for a reply from %s: the node is a %v, not the leader", peer, role)
		}
		if recorded {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no reply from %s was recorded at %v", peer, now)
		}
	}
}
