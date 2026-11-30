package raft_test

import (
	"fmt"
	"testing"
)

// TestClusterNewLeaderCommitsOldEntriesWithoutAProposal is the case §8 adds
// the no-op for (D018). The leader of term 1 proposes "x", which a majority
// stores, and is then cut off before its followers have learned that "x" is
// committed. The new leader holds "x" but, without a no-op, could not tell
// that it is committed until a client wrote something else; with one, it
// commits "x" within the round trip that follows its election, and no
// Propose happens in between.
func TestClusterNewLeaderCommitsOldEntriesWithoutAProposal(t *testing.T) {
	for seed := range uint64(5) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)
			old := c.electLeader()
			index := c.propose(old.ID, "x") // the no-op is index 1, "x" index 2
			if index != 2 {
				t.Fatalf("\"x\" got index %d, want 2", index)
			}
			rest := otherIDs(c.ids, old.ID)
			c.net.Partition([]string{old.ID}, rest)
			for _, id := range rest {
				if s := c.nodes[id].Status(); s.CommitIndex >= index {
					t.Fatalf("%s already knows \"x\" is committed (CommitIndex %d), so the test proves nothing", id, s.CommitIndex)
				}
				if got := commands(c.nodes[id].Log()); len(got) != 2 || got[1] != "x" {
					t.Fatalf("%s holds %v, want \"x\" at index 2: the test needs it on a majority", id, got)
				}
			}

			c.fireUntil(100, "a new leader among "+fmt.Sprint(rest), func() bool {
				_, ok := c.leaderAmong(rest, old.Term)
				return ok
			})
			next, _ := c.leaderAmong(rest, old.Term)
			// The new leader's no-op is index 3. Everything up to it is
			// committed on the new leader as soon as one follower has stored it.
			if s := c.nodes[next.ID].Status(); s.LastLogIndex != 3 || s.CommitIndex != 3 {
				t.Fatalf("new leader %s: Status = %+v, want its no-op at index 3 and CommitIndex 3, with no Propose", next.ID, s)
			}
			if got := c.committed[index]; string(got.Command) != "x" || got.Term != old.Term {
				t.Errorf("committed entry at index %d = %+v, want \"x\" of term %d", index, got, old.Term)
			}
		})
	}
}
