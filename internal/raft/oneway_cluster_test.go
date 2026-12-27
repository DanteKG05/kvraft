package raft_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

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

// fireFor fires timers until at least d of simulated time has passed since the
// call, failing the test if that takes more than a thousand.
func (c *cluster) fireFor(d time.Duration) {
	c.t.Helper()
	start := c.clock.Now()
	for i := 0; c.clock.Now().Sub(start) < d; i++ {
		if i == 1000 {
			c.t.Fatalf("1000 timers advanced the clock only %v of %v", c.clock.Now().Sub(start), d)
		}
		c.fireNext()
	}
}

// TestClusterLeaderWithRepliesCut cuts the direction from each follower to the
// leader. The leader's requests still arrive, so the followers store what it
// sends, but it never learns that they did, so it cannot commit. Before
// CheckQuorum (D041) it stayed leader for as long as the cut lasted, and its
// heartbeats kept the followers from campaigning, so nothing committed
// although they were a majority that could reach one another. Now it steps
// down after an election timeout, the followers elect a leader among
// themselves, and that leader commits the entry the old one stored. The old
// leader is then a node that can send but not receive: it keeps asking for
// pre-votes, which the followers refuse while they hear their new leader
// (D040), so the new leader stays in place for as long as the cut lasts. Once
// the replies get through again the old leader follows it.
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
				if s := c.nodes[leader.ID].Status(); s.CommitIndex != stuck-1 {
					t.Fatalf("%s: CommitIndex %d right after the proposal, want %d: its replies are cut", leader.ID, s.CommitIndex, stuck-1)
				}
				var next raft.Status
				c.fireUntil(50, "a new leader among "+fmt.Sprint(followers), func() bool {
					var ok bool
					next, ok = c.leaderAmong(followers, leader.Term)
					return ok
				})
				// The no-op the new leader appends commits "stuck" before it.
				c.fireUntil(20, "\"stuck\" committed on every follower", func() bool {
					for _, id := range followers {
						if c.nodes[id].Status().CommitIndex <= stuck {
							return false
						}
					}
					return true
				})
				if s := c.nodes[leader.ID].Status(); s.Role != raft.Follower || s.Term != leader.Term || s.LeaderID != "" {
					t.Errorf("%s: Status = %+v, want a follower of term %d that knows no leader: it steps down and hears no one",
						leader.ID, s, leader.Term)
				}

				// The cut lasts: far longer than any follower waits, the new
				// leader stays and nobody's term moves, although the old leader
				// keeps asking for votes.
				asked := c.preVoteCount(leader.ID)
				// Long enough that a follower hearing nothing would have timed
				// out many times over.
				c.fireFor(10 * c.opts.electionTimeout)
				if got := c.preVoteCount(leader.ID); got <= asked {
					t.Errorf("%s asked for no pre-votes while cut off, so the test did not show them refused", leader.ID)
				}
				for _, id := range followers {
					s := c.nodes[id].Status()
					if s.Term != next.Term || s.LeaderID != next.ID || (id == next.ID) != (s.Role == raft.Leader) {
						t.Errorf("%s: Status = %+v, want %s still leading term %d", id, s, next.ID, next.Term)
					}
				}
				if s := c.nodes[leader.ID].Status(); s.Role != raft.Follower || s.Term != leader.Term {
					t.Errorf("%s: Status = %+v, want a follower still in term %d", leader.ID, s, leader.Term)
				}

				for _, id := range followers {
					c.net.RestoreLink(id, leader.ID)
				}
				final := c.converge()
				if got := commands(final); got[stuck-1] != "stuck" {
					t.Errorf("final log %q, want \"stuck\" at index %d", got, stuck)
				}
				if l := c.leaders(); len(l) != 1 || l[0].ID != next.ID || l[0].Term != next.Term {
					t.Errorf("leaders after the heal = %+v, want only %s in term %d", l, next.ID, next.Term)
				}
			})
		}
	}
}

// TestClusterLeaderKeepsLeadingWhileAMajorityAnswers shows that CheckQuorum
// does not depose a leader that has a majority: it needs the replies of a
// majority, counting itself, not of everyone, and a reply lost now and then
// does not matter. In one run the replies of as many followers as can be
// missing are cut for good; in the other, every other AppendEntries to each
// follower is lost, so each follower answers only every second heartbeat.
func TestClusterLeaderKeepsLeadingWhileAMajorityAnswers(t *testing.T) {
	for _, size := range []int{3, 5} {
		for _, lossy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d nodes, lossy %v", size, lossy), func(t *testing.T) {
				c := newCluster(t, size, 1)
				leader := c.electLeader()
				followers := otherIDs(c.ids, leader.ID)
				if lossy {
					var mu sync.Mutex
					seen := make(map[string]int)
					c.setDrop(func(to string, _ raft.AppendEntriesArgs) bool {
						mu.Lock()
						defer mu.Unlock()
						seen[to]++
						return seen[to]%2 == 0
					})
				} else {
					// The leader and a majority of the followers' answers, less
					// one: size 3 loses one follower, size 5 two.
					for _, id := range followers[:len(followers)/2] {
						c.net.CutLink(id, leader.ID)
					}
				}

				c.fireFor(20 * c.opts.electionTimeout)
				for _, id := range c.ids {
					s := c.nodes[id].Status()
					if s.Term != leader.Term || s.LeaderID != leader.ID || (id == leader.ID) != (s.Role == raft.Leader) {
						t.Errorf("%s: Status = %+v, want %s still leading term %d", id, s, leader.ID, leader.Term)
					}
				}
			})
		}
	}
}
