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
// which can still send. It hears no heartbeat, so it keeps timing out and
// asking for pre-votes (D040). Each request reaches the others, whose answers
// are lost, and they refuse it anyway while they hear the leader, so it never
// gets a majority and never raises its term. The leader stays leader of the
// same term, and the cluster goes on committing. Before Pre-Vote, each of its
// RequestVotes deposed the leader (D032, #104); this test used to show that.
func TestClusterFollowerThatCannotReceive(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			leader := c.electLeader()
			c.propose(leader.ID, "a")

			deaf := otherIDs(c.ids, leader.ID)[0]
			rest := otherIDs(c.ids, deaf)
			for _, id := range rest {
				c.net.CutLink(id, deaf)
			}

			want := []string{"a"}
			asked := c.preVoteCount(deaf)
			for round := 1; round <= 3; round++ {
				start := c.clock.Now()
				// Long enough that the deaf node, hearing nothing, would have
				// timed out many times over.
				for range 100 {
					c.fireNext()
				}
				if d := c.clock.Now().Sub(start); d < 10*c.opts.electionTimeout {
					t.Fatalf("100 timers advanced the clock only %v", d)
				}
				if got := c.preVoteCount(deaf); got <= asked {
					t.Fatalf("round %d: %s asked for no more pre-votes (%d), so it did not time out", round, deaf, got)
				}
				asked = c.preVoteCount(deaf)
				for _, id := range c.ids {
					s := c.nodes[id].Status()
					if s.Term != leader.Term {
						t.Errorf("round %d, %s: Status = %+v, want the leader's term %d untouched", round, id, s, leader.Term)
					}
					if id == leader.ID && s.Role != raft.Leader {
						t.Errorf("round %d, %s: Status = %+v, want it to stay leader", round, id, s)
					}
					if id == deaf && (s.Role != raft.Follower || s.VotedFor == deaf) {
						t.Errorf("round %d, %s: Status = %+v, want a follower that never became a candidate or voted for itself", round, id, s)
					}
				}

				cmd := fmt.Sprintf("round%d", round)
				want = append(want, cmd)
				index := c.propose(leader.ID, cmd)
				if s := c.nodes[leader.ID].Status(); s.CommitIndex < index {
					t.Fatalf("leader %s CommitIndex = %d, want %q at %d committed", leader.ID, s.CommitIndex, cmd, index)
				}
			}
			for term, id := range c.leaderOf {
				if term > leader.Term {
					t.Errorf("%s led term %d, but no election should have happened after term %d", id, term, leader.Term)
				}
			}

			c.net.Heal()
			got := slices.DeleteFunc(commands(c.converge()), func(cmd string) bool { return cmd == "" })
			if !slices.Equal(got, want) {
				t.Errorf("final log holds commands %v, want %v", got, want)
			}
			if s := c.nodes[leader.ID].Status(); s.Role != raft.Leader || s.Term != leader.Term {
				t.Errorf("%s: Status = %+v after the heal, want still leader of term %d", leader.ID, s, leader.Term)
			}
		})
	}
}

// TestClusterFollowerThatCannotHearTheLeader cuts only the way from the leader
// to one follower. That follower hears no heartbeat, so it times out and asks
// for pre-votes; unlike in the test above, it can reach the other follower and
// hear its answer. The other follower, which still hears the leader, refuses
// (D040), so the round fails and the term stays as it is. This is the rule
// that "a receiver that has heard from a leader within the minimum election
// timeout answers no" of #104, which a node that hears nobody does not reach.
// Without it the other follower would grant, and the cut-off one would depose a
// leader that is working.
func TestClusterFollowerThatCannotHearTheLeader(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			leader := c.electLeader()
			c.propose(leader.ID, "a")

			others := otherIDs(c.ids, leader.ID)
			cutOff, other := others[0], others[1]
			c.net.CutLink(leader.ID, cutOff)

			asked := c.preVoteCount(cutOff)
			for range 100 {
				c.fireNext()
			}
			if got := c.preVoteCount(cutOff); got <= asked {
				t.Fatalf("%s asked for no pre-votes, so it did not time out", cutOff)
			}
			for _, id := range c.ids {
				if s := c.nodes[id].Status(); s.Term != leader.Term {
					t.Errorf("%s: Status = %+v, want the leader's term %d untouched", id, s, leader.Term)
				}
			}
			if s := c.nodes[leader.ID].Status(); s.Role != raft.Leader {
				t.Errorf("%s: Status = %+v, want it to stay leader", leader.ID, s)
			}
			// The leader still commits with the other follower.
			index := c.propose(leader.ID, "b")
			if s := c.nodes[other].Status(); s.CommitIndex < index-1 || s.LastLogIndex < index {
				t.Errorf("%s: Status = %+v, want %d replicated", other, s, index)
			}

			c.net.Heal()
			got := slices.DeleteFunc(commands(c.converge()), func(cmd string) bool { return cmd == "" })
			if want := []string{"a", "b"}; !slices.Equal(got, want) {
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
