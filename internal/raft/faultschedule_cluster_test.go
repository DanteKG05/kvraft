package raft_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Randomized fault schedules (#97, DECISIONS.md D033). The other cluster tests
// inject one kind of fault at a time; this one mixes them, in an order that
// comes from a seed, and relies on the checks the cluster harness already
// makes after every step (Election Safety, State Machine Safety, each node's
// log equal to what its Persister holds) to notice when a mixture breaks
// something.

const (
	// faultSeeds is how many seeds each configuration of the schedule test
	// runs. A seed that fails is reproduced by running that subtest alone.
	faultSeeds = 20
	// faultSteps is how many steps each schedule has before the cluster is
	// healed and checked for convergence.
	faultSteps = 60
)

// faultRun is one schedule being played against a cluster.
type faultRun struct {
	c    *cluster
	logs map[string]*appliedLog
	// rng draws every choice of the schedule, and only the schedule: the nodes'
	// random timeouts and the network's faults have generators of their own,
	// seeded from the same seed (startCluster).
	rng *rand.Rand
	// steps describes each step taken so far, the one in progress last, so a
	// failure can print how it was reached.
	steps []string
	// writes counts the commands the schedule has proposed, for their names.
	writes int
}

// faultStats says what a schedule did, so the test can tell that a set of
// seeds exercised the faults it exists to combine.
type faultStats struct {
	writes     int // proposals a leader accepted
	restarts   int
	compacted  bool // some node discarded part of its log
	partitions int
	cuts       int
}

// faultDropRates and faultDuplicateRates are the rates the schedule chooses
// from; 0 turns the fault off again.
var (
	faultDropRates      = []float64{0, 0.05, 0.2}
	faultDuplicateRates = []float64{0, 0.3, 1}
)

// step chooses the next step from the schedule's generator and takes it. The
// choices depend only on the generator, never on what the cluster looks like,
// so the sequence of choices is the same on every run of a seed. What a step
// does can still depend on the cluster: a write goes to whichever node leads at
// that moment, and is skipped if none does.
func (r *faultRun) step(stats *faultStats) {
	c := r.c
	c.t.Helper()
	switch k := r.rng.IntN(20); {
	case k < 6: // write through the leader
		r.writes++
		cmd := fmt.Sprintf("w%d", r.writes)
		leader, ok := r.currentLeader()
		if !ok {
			r.note("write %s: no node thinks it leads", cmd)
			return
		}
		// A leader that is cut off or deposed without knowing it still accepts
		// the entry; it will never commit, which is part of the point.
		index, _, ok := c.nodes[leader.ID].Propose([]byte(cmd))
		if !ok {
			c.t.Fatalf("%s: Propose refused %q although Status = %+v", leader.ID, cmd, c.nodes[leader.ID].Status())
		}
		stats.writes++
		r.note("write %s through %s (term %d) at index %d", cmd, leader.ID, leader.Term, index)
		c.settle()
	case k < 12: // advance the clock
		n := 1 + r.rng.IntN(4)
		r.note("fire %d timers", n)
		for range n {
			c.fireNext()
		}
	case k < 14: // partition a minority from the rest
		size := 1 + r.rng.IntN((len(c.ids)-1)/2)
		order := r.rng.Perm(len(c.ids))
		var minority, rest []string
		for i, j := range order {
			if i < size {
				minority = append(minority, c.ids[j])
			} else {
				rest = append(rest, c.ids[j])
			}
		}
		stats.partitions++
		r.note("partition %v from %v", minority, rest)
		c.net.Partition(minority, rest)
	case k == 14: // cut one direction of one link
		i := r.rng.IntN(len(c.ids))
		j := (i + 1 + r.rng.IntN(len(c.ids)-1)) % len(c.ids)
		stats.cuts++
		r.note("cut %s -> %s", c.ids[i], c.ids[j])
		c.net.CutLink(c.ids[i], c.ids[j])
	case k == 15:
		r.note("heal")
		c.net.Heal()
	case k == 16:
		p := faultDropRates[r.rng.IntN(len(faultDropRates))]
		r.note("drop rate %v", p)
		c.net.SetDropRate(p)
	case k == 17:
		p := faultDuplicateRates[r.rng.IntN(len(faultDuplicateRates))]
		r.note("duplicate rate %v", p)
		c.net.SetDuplicateRate(p)
	default: // restart a node
		id := c.ids[r.rng.IntN(len(c.ids))]
		stats.restarts++
		r.note("restart %s", id)
		c.restart(id)
	}
	// Every step ends with the checks, also the ones that send nothing.
	c.settle()
}

// note records the step being taken.
func (r *faultRun) note(format string, args ...any) {
	r.steps = append(r.steps, fmt.Sprintf("%d: ", len(r.steps)+1)+fmt.Sprintf(format, args...))
}

// currentLeader returns the node that thinks it leads the highest term. In a
// partition more than one may lead; the one with the higher term is the one a
// client that could reach any node would most likely find.
func (r *faultRun) currentLeader() (raft.Status, bool) {
	var best raft.Status
	for _, l := range r.c.leaders() {
		if l.Term > best.Term {
			best = l
		}
	}
	return best, best.ID != ""
}

// runFaultSchedule plays steps steps from seed against a cluster of size nodes
// over the storage that open returns, then lifts every fault and checks that
// the cluster converges on one log that every node has applied, and that no
// entry committed during the run was lost on the way.
func runFaultSchedule(t *testing.T, size int, seed uint64, open func(*testing.T) persisterOpener, steps int) faultStats {
	t.Helper()
	r := &faultRun{
		logs: make(map[string]*appliedLog),
		rng:  rand.New(rand.NewPCG(seed, 0x6661756c74)), // "fault"
	}
	r.c = startCluster(t, size, seed, nodeOptions{
		openPersister:     open(t),
		snapshotThreshold: testThreshold,
		sm: func(id string) raft.StateMachine {
			r.logs[id] = &appliedLog{} // a new, empty one at every start
			return r.logs[id]
		},
	})
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("seed %d, %d nodes; the steps taken, the last one in progress:\n  %s",
				seed, size, strings.Join(r.steps, "\n  "))
		}
	})

	var stats faultStats
	for range steps {
		r.step(&stats)
	}

	// Lift every fault. Requests held back for a second delivery (D031) stay
	// held and arrive behind later ones, as they would after any partition.
	r.note("lift every fault")
	c := r.c
	c.net.Heal()
	c.net.SetDropRate(0)
	c.net.SetDuplicateRate(0)
	leader := c.currentLeader()
	r.note("final write through %s (term %d)", leader.ID, leader.Term)
	c.propose(leader.ID, "final")
	checkSameState(c, r.logs, c.nodes[leader.ID].Status())

	// State Machine Safety over the whole run: what any node was seen to have
	// committed is what every node applied at that index, including the
	// entries that nodes have since discarded behind a snapshot.
	applied := r.logs[leader.ID].get()
	for index, e := range c.committed {
		if index > len(applied) {
			t.Errorf("index %d was committed as %q, but only %d entries were applied", index, e.Command, len(applied))
			continue
		}
		if got := applied[index-1]; got.index != index || got.cmd != string(e.Command) {
			t.Errorf("index %d was committed as %q, but the nodes applied %+v there", index, e.Command, got)
		}
	}
	for _, id := range c.ids {
		if c.nodes[id].BaseIndex() > 0 {
			stats.compacted = true
		}
	}
	return stats
}

// TestClusterSurvivesRandomFaultSchedules runs the schedules of
// runFaultSchedule on 3 and 5 nodes, over memory and over files, with
// snapshots every few entries so that compaction, InstallSnapshot and
// restarts from a snapshot all fall among the faults. Time moves only through
// the cluster's fake clock.
func TestClusterSurvivesRandomFaultSchedules(t *testing.T) {
	for _, storage := range []struct {
		name string
		open func(*testing.T) persisterOpener
	}{{"memory", memoryStorage}, {"file", fileStorage}} {
		for _, size := range []int{3, 5} {
			t.Run(fmt.Sprintf("%s/%d nodes", storage.name, size), func(t *testing.T) {
				var total faultStats
				var compactedRuns int
				for seed := range uint64(faultSeeds) {
					t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
						s := runFaultSchedule(t, size, seed, storage.open, faultSteps)
						total.writes += s.writes
						total.restarts += s.restarts
						total.partitions += s.partitions
						total.cuts += s.cuts
						if s.compacted {
							compactedRuns++
						}
					})
				}
				// A schedule that drew none of a fault, or whose writes never
				// reached a snapshot, tests nothing about it; across the seeds
				// each must have happened.
				if t.Failed() {
					return // a failed seed leaves the totals incomplete
				}
				if total.writes == 0 || total.restarts == 0 || total.partitions == 0 || total.cuts == 0 {
					t.Errorf("the %d schedules did too little between them: %+v", faultSeeds, total)
				}
				if compactedRuns < faultSeeds/2 {
					t.Errorf("only %d of %d schedules compacted a log; they do not exercise snapshots", compactedRuns, faultSeeds)
				}
			})
		}
	}
}
