package raft_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Cluster tests with links cut in one direction only
// (transport.Network.CutLink, DECISIONS.md D032). settle checks Election
// Safety and State Machine Safety after every step, as in every cluster test.

// TestClusterFollowerThatCannotReceive cuts everything sent to one follower,
// which can still send. It hears no heartbeat, so it keeps starting elections.
// Each RequestVote reaches the others, whose term it raises, deposing their
// leader, but no vote comes back, so it cannot win. The other two, a majority,
// elect a leader again each time and go on committing. This is the disruption
// that the Pre-Vote extension prevents, which this implementation does not
// have.
func TestClusterFollowerThatCannotReceive(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			leader := c.electLeader()
			first := leader.Term
			c.propose(leader.ID, "a")

			deaf := otherIDs(c.ids, leader.ID)[0]
			rest := otherIDs(c.ids, deaf)
			for _, id := range rest {
				c.net.CutLink(id, deaf)
			}

			want := []string{"a"}
			for round := 1; round <= 3; round++ {
				c.fireUntil(100, "deposed by "+deaf, func() bool {
					return c.nodes[deaf].Status().Term > leader.Term
				})
				deafTerm := c.nodes[deaf].Status().Term
				for _, id := range rest {
					if s := c.nodes[id].Status(); s.Role == raft.Leader || s.Term != deafTerm {
						t.Fatalf("%s: Status = %+v, want it to have stepped down to term %d", id, s, deafTerm)
					}
				}

				c.fireUntil(100, "a leader among "+fmt.Sprint(rest), func() bool {
					var ok bool
					leader, ok = c.leaderAmong(rest, deafTerm)
					return ok
				})
				cmd := fmt.Sprintf("round%d", round)
				want = append(want, cmd)
				index := c.propose(leader.ID, cmd)
				if s := c.nodes[leader.ID].Status(); s.CommitIndex < index {
					t.Fatalf("leader %s CommitIndex = %d, want %q at %d committed", leader.ID, s.CommitIndex, cmd, index)
				}
			}
			for term, id := range c.leaderOf {
				if term > first && id == deaf {
					t.Errorf("%s led term %d without receiving a single vote", deaf, term)
				}
			}

			c.net.Heal()
			got := slices.DeleteFunc(commands(c.converge()), func(cmd string) bool { return cmd == "" })
			if !slices.Equal(got, want) {
				t.Errorf("final log holds commands %v, want %v", got, want)
			}
		})
	}
}

// TestClusterLeaderWithRepliesCut cuts the direction from each follower to the
// leader. The leader's requests still arrive, so the followers store what it
// sends and, hearing its heartbeats, do not campaign; but it never learns that
// they did, so nothing commits. It stays leader for as long as the cut lasts,
// since a leader does not check that a majority still answers it, and commits
// once the replies get through again.
func TestClusterLeaderWithRepliesCut(t *testing.T) {
	for _, size := range []int{3, 5} {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%d nodes, seed %d", size, seed), func(t *testing.T) {
				c := newCluster(t, size, seed)
				leader := c.electLeader()
				c.propose(leader.ID, "a")
				c.fireNext() // a heartbeat tells the followers "a" is committed
				followers := otherIDs(c.ids, leader.ID)
				for _, id := range followers {
					c.net.CutLink(id, leader.ID)
				}

				stuck := c.propose(leader.ID, "stuck")
				start := c.clock.Now()
				// Long enough that a follower hearing nothing would have timed
				// out many times over.
				for range 40 {
					c.fireNext()
				}
				if d := c.clock.Now().Sub(start); d < 10*c.opts.electionTimeout {
					t.Fatalf("40 timers advanced the clock only %v", d)
				}
				for _, id := range c.ids {
					s := c.nodes[id].Status()
					if s.Term != leader.Term || s.LeaderID != leader.ID {
						t.Errorf("%s: Status = %+v, want leader %s still in term %d", id, s, leader.ID, leader.Term)
					}
					if s.LastLogIndex != stuck || s.CommitIndex != stuck-1 {
						t.Errorf("%s: LastLogIndex %d, CommitIndex %d, want the entry stored at %d and not committed",
							id, s.LastLogIndex, s.CommitIndex, stuck)
					}
				}

				for _, id := range followers {
					c.net.RestoreLink(id, leader.ID)
				}
				final := c.converge()
				if got := commands(final); got[stuck-1] != "stuck" {
					t.Errorf("final log %q, want \"stuck\" at index %d", got, stuck)
				}
				if s := c.nodes[leader.ID].Status(); s.Role != raft.Leader || s.Term != leader.Term {
					t.Errorf("%s: Status = %+v, want still leader in term %d", leader.ID, s, leader.Term)
				}
			})
		}
	}
}
