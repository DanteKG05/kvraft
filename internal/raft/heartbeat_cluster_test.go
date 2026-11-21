package raft_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Multi-node heartbeat tests (§5.2), on the cluster harness in
// election_cluster_test.go.

// electLeader fires timers until exactly one node is leader and returns
// its status.
func (c *cluster) electLeader() raft.Status {
	c.t.Helper()
	for range 50 {
		if l := c.leaders(); len(l) == 1 {
			return l[0]
		}
		c.fireNext()
	}
	c.t.Fatalf("no single leader after 50 timers: %+v", c.leaders())
	return raft.Status{}
}

// TestClusterHeartbeatsKeepLeader checks that a live leader's heartbeats
// stop its followers from timing out: across many timers, nobody starts
// another election, so the term never moves past the first leader's.
func TestClusterHeartbeatsKeepLeader(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 5, seed)
			l := c.electLeader()
			start := c.clock.Now()
			for range 100 {
				c.fireNext()
			}
			if elapsed := c.clock.Now().Sub(start); elapsed < 10*300*time.Millisecond {
				t.Fatalf("100 timers covered only %v; want well over an election timeout", elapsed)
			}
			for _, id := range c.ids {
				s := c.nodes[id].Status()
				if s.Term != l.Term {
					t.Errorf("%s: term %d, want %d: someone started an election under a live leader", id, s.Term, l.Term)
				}
				if id != l.ID && s.Role != raft.Follower {
					t.Errorf("%s: role %v, want follower", id, s.Role)
				}
			}
			if s := c.nodes[l.ID].Status(); s.Role != raft.Leader {
				t.Errorf("%s: Status = %+v, want still leader", l.ID, s)
			}
		})
	}
}

// TestClusterPartitionedLeaderIsReplaced covers the acceptance criteria of
// #5. Cutting the leader off from the rest stops its heartbeats; the
// majority side times out and elects a new leader in a higher term. The
// old leader cannot know and stays leader of its old term, which is safe:
// no two leaders share a term (settle checks this after every timer).
// When the partition heals, the old leader hears the higher term, from
// the new leader's heartbeat or from the reply to its own, and steps down.
func TestClusterPartitionedLeaderIsReplaced(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(10) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c := newCluster(t, size, seed)
				old := c.electLeader()
				rest := otherIDs(c.ids, old.ID)

				c.net.Partition([]string{old.ID}, rest)
				var replacement raft.Status
				for i := 0; replacement.ID == ""; i++ {
					if i == 50 {
						t.Fatalf("majority %v elected no leader in 50 timers", rest)
					}
					c.fireNext()
					for _, l := range c.leaders() {
						if l.ID != old.ID {
							replacement = l
						}
					}
				}
				if replacement.Term <= old.Term {
					t.Fatalf("new leader %s in term %d, want a term above the old leader's %d",
						replacement.ID, replacement.Term, old.Term)
				}
				if s := c.nodes[old.ID].Status(); s.Role != raft.Leader || s.Term != old.Term {
					t.Fatalf("cut-off old leader: Status = %+v, want still leader of term %d (it cannot know yet)", s, old.Term)
				}

				// The next heartbeat round in either direction carries the new
				// term, so the old leader steps down within one heartbeat
				// interval.
				c.net.Heal()
				for i := 0; c.nodes[old.ID].Status().Role == raft.Leader; i++ {
					if i == size+1 {
						t.Fatalf("old leader %s still leader %d timers after the heal", old.ID, i)
					}
					c.fireNext()
				}
				s := c.nodes[old.ID].Status()
				if s.Role != raft.Follower || s.Term != replacement.Term {
					t.Errorf("old leader after heal: Status = %+v, want follower in term %d", s, replacement.Term)
				}
				if l := c.leaders(); len(l) != 1 || l[0].ID != replacement.ID {
					t.Errorf("leaders after heal = %+v, want only %s", l, replacement.ID)
				}
			})
		}
	}
}
