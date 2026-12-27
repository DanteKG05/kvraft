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

// TestClusterPartitionedLeaderIsReplaced is the acceptance test of #5, as
// changed by CheckQuorum (D041). Cutting the leader off from the rest stops
// its heartbeats; the majority side times out and elects a new leader in a
// higher term. The old leader hears nobody, so after an election timeout it
// steps down by itself: it is a follower of its old term, which it cannot
// know is over, and no longer names itself as the leader. No two leaders
// share a term (settle checks this after every timer). When the partition
// heals, the new leader's heartbeat carries the higher term and the old
// leader adopts it.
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
				// Its last reply is an election timeout old at the latest by the
				// time a follower has timed out and won, so it has stepped down;
				// a timer or two more is only for the one that fires at the same
				// instant as the follower's.
				c.fireUntil(5, old.ID+" stepping down for lack of replies", func() bool {
					return c.nodes[old.ID].Status().Role != raft.Leader
				})
				if s := c.nodes[old.ID].Status(); s.Role != raft.Follower || s.Term != old.Term || s.LeaderID != "" {
					t.Fatalf("cut-off old leader: Status = %+v, want a follower of term %d that knows no leader", s, old.Term)
				}

				// The next heartbeat round carries the new term to it (it may
				// learn the term a moment earlier, from the reply to its own
				// pre-vote, but not who leads it).
				c.net.Heal()
				c.fireUntil(size+1, old.ID+" following "+replacement.ID, func() bool {
					s := c.nodes[old.ID].Status()
					return s.Term == replacement.Term && s.LeaderID == replacement.ID
				})
				if s := c.nodes[old.ID].Status(); s.Role != raft.Follower {
					t.Errorf("old leader after heal: Status = %+v, want a follower of %s in term %d", s, replacement.ID, replacement.Term)
				}
				if l := c.leaders(); len(l) != 1 || l[0].ID != replacement.ID {
					t.Errorf("leaders after heal = %+v, want only %s", l, replacement.ID)
				}
			})
		}
	}
}
