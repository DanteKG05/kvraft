package raft

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
)

// Single-node tests of the election timer and the candidate side. The
// multi-node elections over transport.Network are in
// election_cluster_test.go.

// scriptedTransport answers RequestVote with a function the test sets, and
// counts the calls. AppendEntries is not used before #5.
type scriptedTransport struct {
	vote func(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)

	mu    sync.Mutex
	calls []RequestVoteArgs
}

func (s *scriptedTransport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	s.mu.Lock()
	s.calls = append(s.calls, args)
	s.mu.Unlock()
	return s.vote(ctx, peer, args)
}

func (*scriptedTransport) AppendEntries(context.Context, string, AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, errors.New("AppendEntries is not used by election tests")
}

func (s *scriptedTransport) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

// grantAll grants every vote in the candidate's term.
func grantAll(_ context.Context, _ string, args RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{Term: args.Term, VoteGranted: true}, nil
}

// denyAll denies every vote in the candidate's term.
func denyAll(_ context.Context, _ string, args RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{Term: args.Term}, nil
}

// newTimedNode returns a started node n1 with the given peers, transport
// and persister, on its own fake clock with ElectionTimeout 100ms, and
// stops it when the test ends.
func newTimedNode(t *testing.T, peers []string, tr Transport, p Persister) (*Node, *fakeclock.Clock) {
	t.Helper()
	clock := fakeclock.New(epoch)
	cfg := validConfig()
	cfg.Peers = peers
	cfg.Transport = tr
	cfg.Persister = p
	cfg.Clock = clock
	cfg.ElectionTimeout = 100 * time.Millisecond
	cfg.Logger = slog.New(slog.DiscardHandler)
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	return n, clock
}

// fire advances clock to the next timer, then waits for the RPCs that
// timer started.
func fire(t *testing.T, n *Node, clock *fakeclock.Clock) {
	t.Helper()
	if !clock.AdvanceToNext() {
		t.Fatal("no timer pending")
	}
	n.WaitForRPCs()
}

func TestElectionTimeoutIsRandomizedWithinRange(t *testing.T) {
	const timeout = 100 * time.Millisecond
	seen := make(map[time.Duration]bool)
	for seed := range uint64(20) {
		clock := fakeclock.New(epoch)
		cfg := validConfig()
		cfg.Clock = clock
		cfg.ElectionTimeout = timeout
		cfg.Rand = rand.New(rand.NewPCG(seed, seed))
		cfg.Logger = slog.New(slog.DiscardHandler)
		n, err := NewNode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		n.Start()
		next, ok := clock.Next()
		n.Stop()
		if !ok {
			t.Fatalf("seed %d: Start armed no timer", seed)
		}
		d := next.Sub(epoch)
		if d < timeout || d >= 2*timeout {
			t.Errorf("seed %d: election timeout %v, want in [%v, %v)", seed, d, timeout, 2*timeout)
		}
		seen[d] = true
	}
	if len(seen) < 10 {
		t.Errorf("20 seeds produced only %d distinct timeouts, want them spread out", len(seen))
	}
}

func TestSameSeedSameTimeouts(t *testing.T) {
	deadlines := func() []time.Duration {
		tr := &scriptedTransport{vote: denyAll}
		n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
		var ds []time.Duration
		for range 5 {
			fire(t, n, clock)
			ds = append(ds, clock.Now().Sub(epoch))
		}
		return ds
	}
	a, b := deadlines(), deadlines()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("two runs with the same seed timed out at %v and %v", a, b)
		}
	}
}

func TestFollowerWaitsForTimeoutBeforeElection(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	deadline, _ := clock.Next()

	clock.Advance(deadline.Sub(clock.Now()) - time.Nanosecond)
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Follower || s.Term != 0 || tr.callCount() != 0 {
		t.Fatalf("1ns before the timeout: Status = %+v, %d RequestVotes sent; want an idle follower in term 0", s, tr.callCount())
	}

	clock.Advance(time.Nanosecond)
	n.WaitForRPCs()
	s := n.Status()
	if s.Role != Candidate || s.Term != 1 || s.VotedFor != "n1" {
		t.Errorf("at the timeout: Status = %+v, want a candidate in term 1 that voted for itself", s)
	}
	if got := tr.callCount(); got != 2 {
		t.Errorf("sent %d RequestVotes, want 2 (one per peer)", got)
	}
	want := RequestVoteArgs{Term: 1, CandidateID: "n1", LastLogIndex: 0, LastLogTerm: 0}
	for _, args := range tr.calls {
		if args != want {
			t.Errorf("RequestVote args = %+v, want %+v", args, want)
		}
	}
}

func TestCandidateWinsWithMajority(t *testing.T) {
	tests := []struct {
		name   string
		peers  []string
		grants map[string]bool
		want   Role
	}{
		{"3 nodes, both grant", []string{"n2", "n3"}, map[string]bool{"n2": true, "n3": true}, Leader},
		{"3 nodes, one grant is a majority", []string{"n2", "n3"}, map[string]bool{"n3": true}, Leader},
		{"3 nodes, no grant", []string{"n2", "n3"}, nil, Candidate},
		{"5 nodes, two grants is a majority", []string{"n2", "n3", "n4", "n5"}, map[string]bool{"n2": true, "n5": true}, Leader},
		{"5 nodes, one grant is not", []string{"n2", "n3", "n4", "n5"}, map[string]bool{"n4": true}, Candidate},
		{"4 nodes, one grant is not", []string{"n2", "n3", "n4"}, map[string]bool{"n2": true}, Candidate},
		{"4 nodes, two grants is a majority", []string{"n2", "n3", "n4"}, map[string]bool{"n2": true, "n3": true}, Leader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr := &scriptedTransport{vote: func(_ context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
				return RequestVoteReply{Term: args.Term, VoteGranted: tt.grants[peer]}, nil
			}}
			n, clock := newTimedNode(t, tt.peers, tr, &MemoryPersister{})
			fire(t, n, clock)
			s := n.Status()
			if s.Role != tt.want || s.Term != 1 {
				t.Fatalf("Status = %+v, want %v in term 1", s, tt.want)
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if tt.want == Leader {
				for _, p := range tt.peers {
					if n.nextIndex[p] != 1 || n.matchIndex[p] != 0 {
						t.Errorf("peer %s: nextIndex %d, matchIndex %d; want 1 and 0", p, n.nextIndex[p], n.matchIndex[p])
					}
				}
			} else if n.nextIndex != nil || n.matchIndex != nil {
				t.Error("candidate has leader state")
			}
		})
	}
}

func TestLeaderInitializesNextIndexFromLog(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	n.mu.Lock()
	if err := n.setTermAndVote(2, ""); err != nil {
		t.Fatal(err)
	}
	n.log = append(n.log, LogEntry{Term: 1}, LogEntry{Term: 2})
	n.mu.Unlock()
	fire(t, n, clock)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || n.currentTerm != 3 || n.nextIndex["n2"] != 3 || n.nextIndex["n3"] != 3 {
		t.Errorf("role %v, term %d, nextIndex %v; want leader of term 3 with nextIndex 3 for both peers",
			n.role, n.currentTerm, n.nextIndex)
	}
	for _, args := range tr.calls {
		if args.LastLogIndex != 2 || args.LastLogTerm != 2 {
			t.Errorf("RequestVote args = %+v, want LastLogIndex 2 and LastLogTerm 2", args)
		}
	}
}

func TestSingleNodeClusterElectsItself(t *testing.T) {
	tr := &scriptedTransport{vote: grantAll}
	n, clock := newTimedNode(t, nil, tr, &MemoryPersister{})
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 1 || s.VotedFor != "n1" {
		t.Errorf("Status = %+v, want leader of term 1", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("sent %d RequestVotes with no peers", tr.callCount())
	}
}

func TestLeaderDoesNotTimeOut(t *testing.T) {
	n, clock := newTimedNode(t, nil, &scriptedTransport{vote: grantAll}, &MemoryPersister{})
	fire(t, n, clock) // becomes leader of term 1
	for range 5 {
		fire(t, n, clock)
	}
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("after 5 more timeouts: Status = %+v, want still leader of term 1", s)
	}
	if _, ok := clock.Next(); !ok {
		t.Error("leader has no election timer armed; it would never time out after stepping down")
	}
}

func TestSplitVoteStartsNewElectionInNextTerm(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	for term := 1; term <= 3; term++ {
		fire(t, n, clock)
		if s := n.Status(); s.Role != Candidate || s.Term != term || s.VotedFor != "n1" {
			t.Fatalf("timeout %d: Status = %+v, want candidate in term %d voting for itself", term, s, term)
		}
	}
	if got := tr.callCount(); got != 6 {
		t.Errorf("sent %d RequestVotes over 3 elections, want 6", got)
	}
}

func TestCandidateStepsDownOnHigherTermInReply(t *testing.T) {
	tr := &scriptedTransport{vote: func(_ context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
		if peer == "n2" {
			return RequestVoteReply{Term: 7}, nil
		}
		return RequestVoteReply{Term: args.Term, VoteGranted: true}, nil
	}}
	p := &recordingPersister{}
	n, clock := newTimedNode(t, []string{"n2", "n3", "n4", "n5"}, tr, p)
	fire(t, n, clock)
	s := n.Status()
	if s.Role != Follower || s.Term != 7 || s.VotedFor != "" {
		t.Errorf("Status = %+v, want follower in term 7 with no vote", s)
	}
	if got, _ := p.LoadState(); got != (PersistentState{CurrentTerm: 7}) {
		t.Errorf("persisted %+v, want term 7 with no vote", got)
	}
}

// TestStaleVoteRepliesAreNotCounted sends election 1's grants only after
// election 2 has started. They must not count towards election 2.
func TestStaleVoteRepliesAreNotCounted(t *testing.T) {
	release := make(chan struct{})
	tr := &scriptedTransport{vote: func(_ context.Context, _ string, args RequestVoteArgs) (RequestVoteReply, error) {
		if args.Term == 1 {
			<-release // a reply still in flight, ignoring cancellation
			return RequestVoteReply{Term: 1, VoteGranted: true}, nil
		}
		return RequestVoteReply{}, errors.New("unreachable")
	}}
	n, clock := newTimedNode(t, []string{"n2", "n3", "n4", "n5"}, tr, &MemoryPersister{})

	clock.AdvanceToNext() // election 1: RequestVotes block
	clock.AdvanceToNext() // election 2: RequestVotes fail
	close(release)
	n.WaitForRPCs()

	if s := n.Status(); s.Role != Candidate || s.Term != 2 {
		t.Errorf("Status = %+v, want candidate in term 2 (term 1's four grants must not count)", s)
	}
}

func TestGrantingVoteResetsElectionTimer(t *testing.T) {
	tr := &scriptedTransport{vote: denyAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	first, _ := clock.Next()

	clock.Advance(first.Sub(clock.Now()) - time.Millisecond)
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "n2"}); !r.VoteGranted {
		t.Fatalf("vote not granted: %+v", r)
	}
	clock.Advance(time.Millisecond) // the original deadline
	n.WaitForRPCs()
	if s := n.Status(); s.Role != Follower || s.Term != 1 || tr.callCount() != 0 {
		t.Fatalf("at the original deadline: Status = %+v, %d RequestVotes; want a follower that did not time out", s, tr.callCount())
	}
	if next, _ := clock.Next(); !next.After(first) {
		t.Errorf("next timeout %v is not after the original %v", next, first)
	}

	fire(t, n, clock)
	if s := n.Status(); s.Role != Candidate || s.Term != 2 {
		t.Errorf("after the reset timeout: Status = %+v, want candidate in term 2", s)
	}
}

func TestDenyingVoteDoesNotResetElectionTimer(t *testing.T) {
	n, clock := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: denyAll}, &MemoryPersister{})
	first, _ := clock.Next()
	// A candidate from an older term is denied (receiver rule 1).
	n.mu.Lock()
	if err := n.setTermAndVote(3, ""); err != nil {
		t.Fatal(err)
	}
	n.mu.Unlock()
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 2, CandidateID: "n2"}); r.VoteGranted {
		t.Fatalf("stale vote granted: %+v", r)
	}
	if next, _ := clock.Next(); !next.Equal(first) {
		t.Errorf("next timeout moved from %v to %v after a denied vote", first, next)
	}
}

func TestElectionNotStartedWhenSaveFails(t *testing.T) {
	p := &recordingPersister{fail: errors.New("disk full")}
	tr := &scriptedTransport{vote: grantAll}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, p)
	fire(t, n, clock)
	if s := n.Status(); s.Role != Follower || s.Term != 0 || s.VotedFor != "" {
		t.Errorf("Status = %+v, want unchanged follower in term 0", s)
	}
	if tr.callCount() != 0 {
		t.Errorf("sent %d RequestVotes for a term it could not save", tr.callCount())
	}
	if _, ok := clock.Next(); !ok {
		t.Fatal("no timer armed after the failed election; the node would never retry")
	}

	p.fail = nil
	fire(t, n, clock)
	if s := n.Status(); s.Role != Leader || s.Term != 1 {
		t.Errorf("after the disk recovered: Status = %+v, want leader of term 1", s)
	}
}

func TestStartAndStop(t *testing.T) {
	t.Run("not started: no timer", func(t *testing.T) {
		clock := fakeclock.New(epoch)
		cfg := validConfig()
		cfg.Clock = clock
		if _, err := NewNode(cfg); err != nil {
			t.Fatal(err)
		}
		if _, ok := clock.Next(); ok {
			t.Error("NewNode armed a timer before Start")
		}
	})
	t.Run("stop disarms the timer and is idempotent", func(t *testing.T) {
		n, clock := newTimedNode(t, []string{"n2", "n3"}, &scriptedTransport{vote: denyAll}, &MemoryPersister{})
		n.Stop()
		n.Stop()
		if _, ok := clock.Next(); ok {
			t.Error("timer still pending after Stop")
		}
		if s := n.Status(); s.Role != Follower || s.Term != 0 {
			t.Errorf("Status = %+v after Stop", s)
		}
		// A stopped node still answers RPCs, but does not re-arm a timer.
		if r := n.HandleRequestVote(RequestVoteArgs{Term: 1, CandidateID: "n2"}); !r.VoteGranted {
			t.Errorf("stopped node denied a valid vote: %+v", r)
		}
		if _, ok := clock.Next(); ok {
			t.Error("granting a vote re-armed the timer of a stopped node")
		}
	})
	t.Run("stop before start does nothing", func(t *testing.T) {
		n := newTestNode(t, "n1", []string{"n2"})
		n.Stop()
	})
	t.Run("start twice panics", func(t *testing.T) {
		n := newTestNode(t, "n1", []string{"n2"})
		n.Start()
		defer n.Stop()
		defer func() {
			if recover() == nil {
				t.Error("second Start did not panic")
			}
		}()
		n.Start()
	})
	t.Run("stop cancels in-flight RequestVotes and waits for them", func(t *testing.T) {
		returned := make(chan struct{}, 2)
		tr := &scriptedTransport{vote: func(ctx context.Context, _ string, _ RequestVoteArgs) (RequestVoteReply, error) {
			<-ctx.Done() // a peer that never answers
			returned <- struct{}{}
			return RequestVoteReply{}, ctx.Err()
		}}
		n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
		clock.AdvanceToNext()
		n.Stop() // hangs if the RPCs are not cancelled
		if len(returned) != 2 {
			t.Errorf("Stop returned with %d of 2 RPC goroutines finished", len(returned))
		}
	})
}

// TestNewElectionCancelsPreviousRequestVotes checks that a candidate whose
// election timed out abandons the RPCs it sent for the old term.
func TestNewElectionCancelsPreviousRequestVotes(t *testing.T) {
	cancelled := make(chan int, 4)
	tr := &scriptedTransport{vote: func(ctx context.Context, _ string, args RequestVoteArgs) (RequestVoteReply, error) {
		if args.Term == 1 {
			<-ctx.Done()
			cancelled <- args.Term
			return RequestVoteReply{}, ctx.Err()
		}
		return RequestVoteReply{Term: args.Term}, nil
	}}
	n, clock := newTimedNode(t, []string{"n2", "n3"}, tr, &MemoryPersister{})
	clock.AdvanceToNext() // term 1: both RPCs block until cancelled
	fire(t, n, clock)     // term 2: must cancel term 1's RPCs, or this hangs
	if len(cancelled) != 2 {
		t.Errorf("%d of term 1's RequestVotes were cancelled, want 2", len(cancelled))
	}
}

func TestQuorum(t *testing.T) {
	for _, tt := range []struct{ peers, want int }{{0, 1}, {1, 2}, {2, 2}, {3, 3}, {4, 3}, {6, 4}} {
		n := &Node{peers: make([]string, tt.peers)}
		if got := n.quorum(); got != tt.want {
			t.Errorf("cluster of %d: quorum = %d, want %d", tt.peers+1, got, tt.want)
		}
	}
}
