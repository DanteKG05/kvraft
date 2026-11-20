package raft_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Multi-node election tests. They run whole clusters over the in-memory
// transport.Network, so they live in the external raft_test package
// (DECISIONS.md D006). All nodes share one fake clock: the test fires one
// election timeout at a time and waits for the RPCs it caused, so every
// run follows the same sequence of events.

// electionHandler adapts a raft.Node to transport.Handler until the node
// implements the AppendEntries receiver (#6). Nothing sends AppendEntries
// before leaders send heartbeats (#5).
type electionHandler struct{ *raft.Node }

func (electionHandler) HandleAppendEntries(raft.AppendEntriesArgs) raft.AppendEntriesReply {
	panic("AppendEntries sent before the receiver exists (#6)")
}

type nopStateMachine struct{}

func (nopStateMachine) Apply(int, []byte) {}

// gate holds RequestVote RPCs back until it is released, so a test can let
// several nodes become candidates before any of them hears from another.
type gate struct {
	mu   sync.Mutex
	open chan struct{} // nil when not holding; closed by release
}

func (g *gate) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.open = make(chan struct{})
}

func (g *gate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.open)
	g.open = nil
}

func (g *gate) wait(ctx context.Context) error {
	g.mu.Lock()
	ch := g.open
	g.mu.Unlock()
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// gatedTransport passes RPCs to the network once the gate lets them.
type gatedTransport struct {
	raft.Transport
	gate *gate
}

func (g gatedTransport) RequestVote(ctx context.Context, peer string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	if err := g.gate.wait(ctx); err != nil {
		return raft.RequestVoteReply{}, err
	}
	return g.Transport.RequestVote(ctx, peer, args)
}

type cluster struct {
	t     *testing.T
	clock *fakeclock.Clock
	net   *transport.Network
	gate  *gate
	ids   []string
	nodes map[string]*raft.Node
	// leaderOf records, for every term, the node seen leading it at any
	// settle so far, so Election Safety is checked across the whole run.
	leaderOf map[int]string
}

// newCluster starts nodes n1..n<size> with ElectionTimeout 150ms. seed
// fixes every node's random timeouts (node i uses seed+i).
func newCluster(t *testing.T, size int, seed uint64) *cluster {
	t.Helper()
	c := &cluster{
		t:        t,
		clock:    fakeclock.New(time.Unix(1_000_000, 0)),
		net:      transport.NewNetwork(seed),
		gate:     &gate{},
		nodes:    make(map[string]*raft.Node, size),
		leaderOf: make(map[int]string),
	}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for i, id := range c.ids {
		var peers []string
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(raft.Config{
			ID:              id,
			Peers:           peers,
			Transport:       gatedTransport{c.net.Endpoint(id), c.gate},
			StateMachine:    nopStateMachine{},
			Persister:       &raft.MemoryPersister{},
			Clock:           c.clock,
			Logger:          slog.New(slog.DiscardHandler),
			ElectionTimeout: 150 * time.Millisecond,
			Rand:            rand.New(rand.NewPCG(seed+uint64(i), 0)),
		})
		if err != nil {
			t.Fatal(err)
		}
		c.net.Register(id, electionHandler{n})
		c.nodes[id] = n
	}
	for _, id := range c.ids {
		c.nodes[id].Start()
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.nodes[id].Stop()
		}
	})
	return c
}

// fireNext advances the clock to the next election timeout, runs it, and
// waits until every RPC it caused has been answered. It then checks the
// election safety property.
func (c *cluster) fireNext() {
	c.t.Helper()
	if !c.clock.AdvanceToNext() {
		c.t.Fatal("no timer pending")
	}
	c.settle()
}

// settle waits for every node's outstanding RPCs, then checks that no term
// has had two leaders at any point in the run (§5.2, Figure 3: "Election
// Safety: at most one leader can be elected in a given term").
func (c *cluster) settle() {
	c.t.Helper()
	for _, id := range c.ids {
		c.nodes[id].WaitForRPCs()
	}
	for _, id := range c.ids {
		s := c.nodes[id].Status()
		if s.Role != raft.Leader {
			continue
		}
		if other, ok := c.leaderOf[s.Term]; ok && other != id {
			c.t.Fatalf("two leaders in term %d: %s and %s", s.Term, other, id)
		}
		c.leaderOf[s.Term] = id
	}
}

// leaders returns the status of every node that thinks it is leader.
func (c *cluster) leaders() []raft.Status {
	var out []raft.Status
	for _, id := range c.ids {
		if s := c.nodes[id].Status(); s.Role == raft.Leader {
			out = append(out, s)
		}
	}
	return out
}

// TestClusterElectsOneLeader checks the first acceptance criterion of #4
// across many seeds: in a 3-node cluster, the first node to time out wins
// term 1, and the others become its followers.
func TestClusterElectsOneLeader(t *testing.T) {
	for seed := range uint64(25) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			c.fireNext()

			leaders := c.leaders()
			if len(leaders) != 1 {
				t.Fatalf("%d leaders after the first timeout, want 1: %+v", len(leaders), leaders)
			}
			l := leaders[0]
			if l.Term != 1 {
				t.Errorf("leader %s elected in term %d, want 1", l.ID, l.Term)
			}
			for _, id := range c.ids {
				if id == l.ID {
					continue
				}
				s := c.nodes[id].Status()
				if s.Role != raft.Follower || s.Term != 1 || s.VotedFor != l.ID {
					t.Errorf("%s: Status = %+v, want a follower in term 1 that voted for %s", id, s, l.ID)
				}
			}
		})
	}
}

// TestClusterSplitVoteResolvesInLaterTerm checks the second acceptance
// criterion of #4. All three nodes time out before any RequestVote is
// delivered, so each votes for itself and refuses the others: no one wins
// term 1. Their next timeouts are drawn independently, so one of them
// times out first in term 2 and wins.
func TestClusterSplitVoteResolvesInLaterTerm(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)

			c.gate.hold()
			// Initial timeouts are in [150ms, 300ms) and a candidate's next
			// one is at least 150ms after its first, so these three fires
			// are the three nodes' first timeouts.
			for range 3 {
				c.clock.AdvanceToNext()
			}
			c.gate.release()
			c.settle()

			if leaders := c.leaders(); len(leaders) != 0 {
				t.Fatalf("split vote produced leaders: %+v", leaders)
			}
			for _, id := range c.ids {
				s := c.nodes[id].Status()
				if s.Role != raft.Candidate || s.Term != 1 || s.VotedFor != id {
					t.Fatalf("%s: Status = %+v, want a candidate in term 1 that voted for itself", id, s)
				}
			}

			c.fireNext()
			leaders := c.leaders()
			if len(leaders) != 1 || leaders[0].Term != 2 {
				t.Fatalf("leaders after the next timeout = %+v, want exactly one, in term 2", leaders)
			}
			for _, id := range c.ids {
				if s := c.nodes[id].Status(); s.Term != 2 {
					t.Errorf("%s is in term %d, want 2", id, s.Term)
				}
			}
		})
	}
}

// TestClusterIsolatedNodeCannotWin isolates n1 from the other two nodes.
// n1 keeps timing out and raising its term, but can never collect a
// majority; n2 and n3 together are a majority and elect a leader.
func TestClusterIsolatedNodeCannotWin(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			c.net.Partition([]string{"n1"}, []string{"n2", "n3"})

			majorityLeader := false
			for range 20 {
				c.fireNext()
				if c.nodes["n1"].Status().Role == raft.Leader {
					t.Fatal("isolated n1 became leader")
				}
				for _, l := range c.leaders() {
					if l.ID == "n2" || l.ID == "n3" {
						majorityLeader = true
					}
				}
			}
			if s := c.nodes["n1"].Status(); s.Term < 2 {
				t.Errorf("n1 is in term %d after 20 timeouts, want it to have kept starting elections", s.Term)
			}
			if !majorityLeader {
				t.Error("n2 and n3 never elected a leader")
			}
		})
	}
}

// TestClusterLeaderStepsDownWhenCandidateHasHigherTerm checks the "step
// down on higher term" rule end to end. Without heartbeats (#5), a
// follower eventually times out, and the old leader, seeing its higher
// term, becomes a follower and votes for it.
func TestClusterLeaderStepsDownWhenCandidateHasHigherTerm(t *testing.T) {
	c := newCluster(t, 3, 7)
	c.fireNext()
	first := c.leaders()
	if len(first) != 1 {
		t.Fatalf("leaders = %+v, want one", first)
	}

	// Leaders do not time out; the leader's own timer may fire first and
	// only re-arm, so fire until some node reaches term 2.
	for i := 0; c.nodes[first[0].ID].Status().Term == 1; i++ {
		if i == 10 {
			t.Fatal("no node started an election in term 2 after 10 timeouts")
		}
		c.fireNext()
	}
	second := c.leaders()
	if len(second) != 1 || second[0].Term != 2 || second[0].ID == first[0].ID {
		t.Fatalf("leaders after a follower timed out = %+v, want one new leader in term 2", second)
	}
	if s := c.nodes[first[0].ID].Status(); s.Role != raft.Follower || s.Term != 2 || s.VotedFor != second[0].ID {
		t.Errorf("old leader %s: Status = %+v, want a follower in term 2 that voted for %s", first[0].ID, s, second[0].ID)
	}
}

// TestClusterFiveNodesElectALeaderWithMessageLoss runs a larger cluster
// through many timeouts with message loss. Elections may fail and terms
// may be skipped, but no term may ever have two leaders (checked by
// settle), and a leader must eventually emerge. Which of a candidate's
// parallel RPCs is dropped depends on goroutine scheduling (DECISIONS.md
// D006), so unlike the tests above this one does not replay exactly; it
// asserts only properties that hold on every interleaving.
func TestClusterFiveNodesElectALeaderWithMessageLoss(t *testing.T) {
	c := newCluster(t, 5, 3)
	c.net.SetDropRate(0.3)
	elected := false
	for range 50 {
		c.fireNext()
		if len(c.leaders()) > 0 {
			elected = true
		}
	}
	if !elected {
		t.Error("no leader elected in 50 timeouts with 30% message loss")
	}
}

// TestClusterOnSystemClock runs a 3-node cluster on the real clock with
// short timeouts, so the race detector sees the production timer path:
// time.AfterFunc callbacks on their own goroutines racing with RPC
// handlers and Stop. Unlike the tests above it is not step by step; it
// polls until some node is leader, and checks Election Safety on every
// poll.
func TestClusterOnSystemClock(t *testing.T) {
	net := transport.NewNetwork(1)
	ids := []string{"n1", "n2", "n3"}
	nodes := make([]*raft.Node, len(ids))
	for i, id := range ids {
		var peers []string
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n, err := raft.NewNode(raft.Config{
			ID:              id,
			Peers:           peers,
			Transport:       net.Endpoint(id),
			StateMachine:    nopStateMachine{},
			Persister:       &raft.MemoryPersister{},
			Logger:          slog.New(slog.DiscardHandler),
			ElectionTimeout: 5 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		net.Register(id, electionHandler{n})
		nodes[i] = n
	}
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	leaderOf := make(map[int]string)
	deadline := time.Now().Add(10 * time.Second)
	for elected := false; !elected; {
		if time.Now().After(deadline) {
			t.Fatal("no leader within 10s on the real clock")
		}
		for _, n := range nodes {
			s := n.Status()
			if s.Role != raft.Leader {
				continue
			}
			if other, ok := leaderOf[s.Term]; ok && other != s.ID {
				t.Fatalf("two leaders in term %d: %s and %s", s.Term, other, s.ID)
			}
			leaderOf[s.Term] = s.ID
			elected = true
		}
		time.Sleep(time.Millisecond)
	}
}
