package raft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
)

// Tests of the limit of one AppendEntries in flight to each peer (D043).

// peerRecorder is the AppendEntries side of a scripted transport that counts,
// for each peer, the requests it got, the most that were outstanding at
// once, and the number of entries they carried.
type peerRecorder struct {
	mu       sync.Mutex
	requests map[string]int
	entries  map[string][]int // per request, in the order they arrived
	current  map[string]int
	highest  map[string]int
}

func newPeerRecorder() *peerRecorder {
	return &peerRecorder{
		requests: map[string]int{},
		entries:  map[string][]int{},
		current:  map[string]int{},
		highest:  map[string]int{},
	}
}

// enter records a request to peer; the returned function records its end.
func (r *peerRecorder) enter(peer string, args AppendEntriesArgs) (leave func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests[peer]++
	r.entries[peer] = append(r.entries[peer], len(args.Entries))
	r.current[peer]++
	r.highest[peer] = max(r.highest[peer], r.current[peer])
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.current[peer]--
	}
}

func (r *peerRecorder) requestsTo(peer string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests[peer]
}

func (r *peerRecorder) mostAtOnce(peer string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.highest[peer]
}

func (r *peerRecorder) entriesOf(peer string) []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.entries[peer]...)
}

// newInFlightLeader returns a started node n1 over tr, on a fake clock, with
// an election timeout of one second and a heartbeat interval of 10ms, so that
// a test can send many rounds before a request times out.
func newInFlightLeader(t *testing.T, tr *scriptedTransport) (*Node, *fakeclock.Clock) {
	t.Helper()
	clock := fakeclock.New(epoch)
	cfg := validConfig()
	cfg.Transport = tr
	cfg.Clock = clock
	cfg.ElectionTimeout = time.Second
	cfg.HeartbeatInterval = 10 * time.Millisecond
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader {
		t.Fatalf("Status = %+v, want a leader", s)
	}
	return n, clock
}

// TestHungPeerHasOneAppendEntriesOutstanding is the case #26 describes: the
// transport never returns an AppendEntries to n3 (until the leader gives up
// on it), and the leader's heartbeats go on for many intervals. It sends n3
// one request, not one per interval, keeps sending n2 a heartbeat every
// interval, and tries n3 again once the request has been cancelled an
// election timeout after it was sent.
func TestHungPeerHasOneAppendEntriesOutstanding(t *testing.T) {
	rec := newPeerRecorder()
	var hang atomic.Bool
	var cancelled atomic.Int32
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		defer rec.enter(peer, args)()
		if peer == "n3" && hang.Load() {
			<-ctx.Done() // the transport honours the context, as Transport requires
			cancelled.Add(1)
			return AppendEntriesReply{}, ctx.Err()
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}}
	n, clock := newInFlightLeader(t, tr)
	hang.Store(true)
	n2Before := rec.requestsTo("n2")

	// A leader that has not heard from n2 for an election timeout steps down
	// (D041), so each tick waits for n2's answer to the round before.
	tick := func() {
		waitForReply(t, n, "n2")
		clock.Advance(10 * time.Millisecond)
	}
	// 100 intervals take the clock to one election timeout after the first
	// request to n3 that hangs, which went out at the first of them.
	for range 100 {
		tick()
	}
	waitUntil(t, "the request to n3 that hangs", func() bool { return rec.requestsTo("n3") == 2 })
	waitForReply(t, n, "n2")
	if got := rec.mostAtOnce("n3"); got != 1 {
		t.Errorf("up to %d AppendEntries to n3 were outstanding at once, want 1", got)
	}
	if got := rec.requestsTo("n2") - n2Before; got < 100 {
		t.Errorf("n2 got %d requests in 100 heartbeat intervals, want at least 100: a hung peer must not hold up the others", got)
	}
	if got := cancelled.Load(); got != 0 {
		t.Errorf("%d requests were cancelled before an election timeout", got)
	}

	// One interval more and the request is cancelled; the first heartbeat to
	// n3 after that is sent, and hangs in its turn.
	tick()
	waitUntil(t, "the hung request to be cancelled", func() bool { return cancelled.Load() == 1 })
	waitUntil(t, "a new request to n3", func() bool {
		n.mu.Lock()
		busy := n.appendInFlight["n3"]
		n.mu.Unlock()
		if !busy && rec.requestsTo("n3") < 3 {
			tick()
		}
		return rec.requestsTo("n3") == 3
	})
	if got := rec.mostAtOnce("n3"); got != 1 {
		t.Errorf("up to %d AppendEntries to n3 were outstanding at once, want 1", got)
	}
}

// waitUntil polls cond until it holds, and fails the test after ten seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(time.Millisecond) { // only the poll interval
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestBurstOfProposalsReachesASlowPeerInOneRequest: while a request to a
// peer is outstanding a Propose sends it nothing, and the reply to that
// request sends everything proposed meanwhile at once. A burst of k proposals
// then costs the peer about k entries, not the k^2/2 of D012.
func TestBurstOfProposalsReachesASlowPeerInOneRequest(t *testing.T) {
	const k = 20
	rec := newPeerRecorder()
	var slow atomic.Bool
	release := make(chan struct{})
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		defer rec.enter(peer, args)()
		if peer == "n3" && slow.Load() && len(args.Entries) == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return AppendEntriesReply{}, ctx.Err()
			}
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}}
	n, _ := newInFlightLeader(t, tr)
	slow.Store(true)
	before := len(rec.entriesOf("n3"))

	var last int
	for i := range k {
		index, _, ok := n.Propose([]byte{byte(i)})
		if !ok {
			t.Fatalf("Propose %d was refused", i)
		}
		last = index
	}
	close(release)
	n.WaitForRPCs()

	got := rec.entriesOf("n3")[before:]
	if len(got) != 2 || got[0] != 1 || got[1] != k-1 {
		t.Errorf("n3 got requests with %v entries, want [1 %d]: the first proposal, then the other %d together", got, k-1, k-1)
	}
	if got := rec.mostAtOnce("n3"); got != 1 {
		t.Errorf("up to %d AppendEntries to n3 were outstanding at once, want 1", got)
	}
	if s := n.leaderStateForTest(); s.match["n3"] != last || s.next["n3"] != last+1 {
		t.Errorf("(matchIndex, nextIndex) of n3 = (%d, %d), want (%d, %d)", s.match["n3"], s.next["n3"], last, last+1)
	}
}

// TestAppendEntriesFailureIsNotRetriedAtOnce: a request that fails frees the
// peer's slot, but nothing is sent until the next heartbeat or proposal,
// since an unreachable peer would otherwise be asked again as fast as the
// transport fails.
func TestAppendEntriesFailureIsNotRetriedAtOnce(t *testing.T) {
	rec := newPeerRecorder()
	tr := &scriptedTransport{vote: grantAll, appendEntries: func(_ context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
		defer rec.enter(peer, args)()
		if peer == "n3" {
			return AppendEntriesReply{}, errors.New("unreachable")
		}
		return AppendEntriesReply{Term: args.Term, Success: true}, nil
	}}
	n, clock := newInFlightLeader(t, tr)
	n.WaitForRPCs()
	if got := rec.requestsTo("n3"); got != 1 {
		t.Fatalf("n3 was sent %d requests by the election's first round, want 1", got)
	}
	clock.Advance(10 * time.Millisecond)
	n.WaitForRPCs()
	if got := rec.requestsTo("n3"); got != 2 {
		t.Errorf("n3 was sent %d requests after one heartbeat interval, want 2", got)
	}
}

// TestAppendEntriesFlagBelongsToOneLeadership: the reply to a request of an
// earlier term must not free the slot of the request the current leadership
// has outstanding.
func TestAppendEntriesFlagBelongsToOneLeadership(t *testing.T) {
	tests := []struct {
		name     string
		argsTerm int
		wantBusy bool
	}{
		{"a reply to a request of this term frees the slot", 2, false},
		{"a late reply of an earlier term leaves it", 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &scriptedTransport{vote: grantAll}
			n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 2, 0)
			n.WaitForRPCs()
			n.mu.Lock()
			n.appendInFlight["n2"] = true
			n.mu.Unlock()
			n.handleAppendEntriesReply("n2", AppendEntriesArgs{Term: tt.argsTerm, LeaderID: "n1"}, AppendEntriesReply{}, errors.New("unreachable"))
			n.mu.Lock()
			busy := n.appendInFlight["n2"]
			n.mu.Unlock()
			if busy != tt.wantBusy {
				t.Errorf("slot of n2 busy = %v, want %v", busy, tt.wantBusy)
			}
		})
	}
}

// TestRefusalAfterNextIndexMovedSendsFromTheNewOne: a refusal of a request
// that nextIndex has moved past (a snapshot was installed while it was out)
// is dropped, but the send that moved nextIndex found the slot taken and sent
// nothing (D043), so the entries from the new nextIndex go out now.
func TestRefusalAfterNextIndexMovedSendsFromTheNewOne(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 2, 0, 1, 1, 1, 1) // entries 1-4 and the no-op, 5
	n.WaitForRPCs()
	n.mu.Lock()
	n.nextIndex["n2"] = 3 // as a snapshot reply would have left it
	n.mu.Unlock()
	sent := len(tr.appendEntriesSent())

	// A request at the old nextIndex, 1, is refused.
	n.handleAppendEntriesReply("n2", AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: 0}, AppendEntriesReply{Term: 2}, nil)
	n.WaitForRPCs()
	got := tr.appendEntriesSent()[sent:]
	if len(got) != 1 || got[0].PrevLogIndex != 2 || len(got[0].Entries) != 3 {
		t.Fatalf("sent %+v, want one request after entry 2 carrying entries 3 to 5", got)
	}
	if s := n.leaderStateForTest(); s.next["n2"] != 3 {
		t.Errorf("nextIndex[n2] = %d, want 3: the refusal answered a request that is not the current one", s.next["n2"])
	}
}

// TestRefusalWithNextIndexAtTheBaseSendsNothing: when nextIndex is at or below
// the base, a refusal that it has moved past is the heartbeat after the base
// (D030), and sending again would only repeat it, as fast as the peer
// refuses. The leader's base is 0 here, so nextIndex 0 stands for "at the base".
func TestRefusalWithNextIndexAtTheBaseSendsNothing(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll}
	n, _ := startLeaderWithLog(t, []string{"n2", "n3"}, tr, 2, 0, 1, 1)
	n.WaitForRPCs()
	n.mu.Lock()
	n.nextIndex["n2"] = n.baseIndex
	n.mu.Unlock()
	sent := len(tr.appendEntriesSent())

	n.handleAppendEntriesReply("n2", AppendEntriesArgs{Term: 2, LeaderID: "n1", PrevLogIndex: n.baseIndex}, AppendEntriesReply{Term: 2}, nil)
	n.WaitForRPCs()
	if got := len(tr.appendEntriesSent()) - sent; got != 0 {
		t.Errorf("%d requests were sent after a refusal with nextIndex at the base, want 0", got)
	}
}
