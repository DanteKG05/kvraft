package raft_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/DanteKG05/kvraft/internal/linearize"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

// Randomized fault schedules (#97, DECISIONS.md D033). The other cluster tests
// inject one kind of fault at a time; this one mixes them, in an order that
// comes from a seed, and relies on the checks the cluster harness already
// makes after every step (Election Safety, State Machine Safety, each node's
// log equal to what its Persister holds) to notice when a mixture breaks
// something. Clients read and write while the faults happen, and the run ends
// with a check that what they saw is linearizable (#120, D037; the clients are
// in faultclient_cluster_test.go).

const (
	// faultSeeds is how many seeds each configuration of the schedule test
	// runs. A seed that fails gives the step list to rebuild the situation
	// from; with loss or duplication on it may need -count to fail again
	// (D033). Adding draws to a step, as D042 did, changes every seed's
	// schedule, so a seed noted in an earlier issue or PR no longer reproduces
	// its failure.
	faultSeeds = 150
	// faultSteps is how many steps each schedule has before the cluster is
	// healed and checked for convergence.
	faultSteps = 60
)

// faultRun is one schedule being played against a cluster.
type faultRun struct {
	c    *cluster
	logs map[string]*appliedLog
	// stores holds the key-value store of each node's state machine, the one
	// that node's current process started with.
	stores map[string]*store.Store
	// rng draws every choice of the schedule, and only the schedule: the nodes'
	// random timeouts and the network's faults have generators of their own,
	// seeded from the same seed (startCluster).
	rng *rand.Rand
	// steps describes each step taken so far, the one in progress last, so a
	// failure can print how it was reached.
	steps []string
	// writes counts the writes the schedule's clients have drawn, for the names
	// of their values.
	writes int
	// stepNo is the number of steps started, the one in progress included.
	stepNo int
	// clock is the last timestamp tick gave out. ops are the operations the
	// clients have sent and have no answer to yet, in call order, and history
	// the ones whose outcome is known (see faultclient_cluster_test.go).
	clock   int64
	ops     []*clientOp
	history []linearize.Op
	// lastNode is the node each client's last request reached.
	lastNode map[string]string
	// requests is the ID of the last request each client had a node accept
	// (D020); retryVia the node a retry of each client would start at in the
	// step in progress (drawRetryNodes).
	requests map[string]uint64
	retryVia map[string]string
	// lastIndexAtCrash is the index of the last entry in the log of each node
	// that is crashed, read from the stopped node's stored log after the crash:
	// what the node will recover with. Recovery removes the entry.
	lastIndexAtCrash map[string]int
}

// faultStats says what schedules did, so the test can tell that a set of seeds
// exercised the faults it exists to combine. A run's stats count its steps;
// add sums runs.
type faultStats struct {
	writes     int // writes a node accepted as leader, puts and deletes
	reads      int // reads a node accepted a barrier for
	restarts   int
	crashes    int
	recoveries int
	partitions int
	cuts       int
	// compactedWhileDown counts the recoveries of a node whose log ended before
	// the base of some running node's log: entries it lacks were discarded
	// while it was down, so it may need a snapshot to catch up (whether one is
	// sent depends on which node leads, #114). Only recoveries made by steps of
	// the schedule count, not the ones that end it.
	compactedWhileDown int
	// compacted is 1 if, when the run ended, some node's log started after
	// index 0, whether it discarded entries itself, installed a snapshot or
	// came back from one; summed over runs it counts the runs that did.
	compacted int
	// writesReturned and readsReturned count the operations of the history that
	// a client got an answer to; lost counts the writes in it that it did not
	// (NoReturn).
	writesReturned, readsReturned, lost int
	// retries counts the attempts after the first that a node accepted;
	// duplicated counts the requests that reached the log twice or more and
	// were committed in more than one entry, which the store applies once. It
	// is added to once, at the end of the run.
	retries, duplicated int
	// replacedAfterRetry counts the writes sent more than once whose latest
	// attempt's entry another leader replaced, which are recorded as NoReturn
	// because an earlier attempt may have taken effect (finishWrite);
	// retriedAfterCrash counts the retries that a node accepted after the node
	// of the write's previous attempt had crashed, or had been replaced by a
	// restart (resolve, retryStalled). Each
	// is also counted in lost or retries. They are separate because the weights
	// of the steps could stop reaching either path without failing anything else.
	replacedAfterRetry, retriedAfterCrash int
}

func (s *faultStats) add(o faultStats) {
	s.writes += o.writes
	s.reads += o.reads
	s.writesReturned += o.writesReturned
	s.readsReturned += o.readsReturned
	s.lost += o.lost
	s.retries += o.retries
	s.duplicated += o.duplicated
	s.replacedAfterRetry += o.replacedAfterRetry
	s.retriedAfterCrash += o.retriedAfterCrash
	s.restarts += o.restarts
	s.crashes += o.crashes
	s.recoveries += o.recoveries
	s.compactedWhileDown += o.compactedWhileDown
	s.partitions += o.partitions
	s.cuts += o.cuts
	s.compacted += o.compacted
}

// faultDropRates and faultDuplicateRates are the rates the schedule chooses
// from; 0 turns the fault off again.
var (
	faultDropRates      = []float64{0, 0.05, 0.2}
	faultDuplicateRates = []float64{0, 0.3, 1}
)

// step chooses the next step from the schedule's generator and takes it. The
// choices depend only on the generator and on which nodes the schedule has
// itself crashed so far, never on what else the cluster looks like, so the
// sequence of choices is the same on every run of a seed. What a step does can
// still depend on the cluster: a client's request goes to whichever node leads
// at that moment, as far as the node it first asked knows, and is skipped if
// none does.
func (r *faultRun) step(stats *faultStats) {
	c := r.c
	c.t.Helper()
	r.stepNo++
	r.drawRetryNodes()
	r.retryStalled(stats)
	switch k := r.rng.IntN(31); {
	case k < 9: // a client writes
		r.clientWrite(stats)
	case k < 13: // a client reads
		r.clientRead(stats)
	case k < 19: // advance the clock
		n := 1 + r.rng.IntN(4)
		r.note("fire %d timers", n)
		for range n {
			c.fireNext()
		}
	case k < 21: // partition a minority from the rest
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
	case k == 21: // cut one direction of one link
		i := r.rng.IntN(len(c.ids))
		j := (i + 1 + r.rng.IntN(len(c.ids)-1)) % len(c.ids)
		stats.cuts++
		r.note("cut %s -> %s", c.ids[i], c.ids[j])
		c.net.CutLink(c.ids[i], c.ids[j])
	case k == 22:
		r.note("heal")
		c.net.Heal()
	case k == 23:
		p := faultDropRates[r.rng.IntN(len(faultDropRates))]
		r.note("drop rate %v", p)
		c.net.SetDropRate(p)
	case k == 24:
		p := faultDuplicateRates[r.rng.IntN(len(faultDuplicateRates))]
		r.note("duplicate rate %v", p)
		c.net.SetDuplicateRate(p)
	case k < 27: // restart a running node, in one step
		up := c.running()
		id := up[r.rng.IntN(len(up))]
		stats.restarts++
		r.note("restart %s", id)
		c.restart(id)
	case k < 29: // crash a running node, and leave it down
		up := c.running()
		id := up[r.rng.IntN(len(up))]
		if len(c.down) >= (len(c.ids)-1)/2 {
			// A majority must stay up, or nothing could commit while the
			// nodes are down. The draw is made anyway, so that the
			// generator's sequence does not depend on this check.
			r.note("crash %s: skipped, a minority is down already", id)
			break
		}
		stats.crashes++
		r.note("crash %s", id)
		c.crash(id)
		base, log, _, err := c.nodes[id].LogState()
		if err != nil {
			c.t.Fatalf("%s: reading its stored log after the crash: %v", id, err)
		}
		r.lastIndexAtCrash[id] = base + len(log)
	default: // recover a crashed node
		down := c.crashed()
		if len(down) == 0 {
			r.note("recover: skipped, no node is down")
			break
		}
		r.recoverNode(down[r.rng.IntN(len(down))], stats)
	}
	// Every step ends with the checks, also the ones that send nothing, and
	// then with a look at what the clients are waiting for.
	c.settle()
	r.pollOps(stats)
}

// compactedPast reports whether some running node has discarded entries that
// the crashed node id lacks: its base is above the last index id had.
func (r *faultRun) compactedPast(id string) bool {
	for _, other := range r.c.running() {
		if r.c.nodes[other].BaseIndex() > r.lastIndexAtCrash[id] {
			return true
		}
	}
	return false
}

// recoverNode recovers the crashed node id and counts the recovery in stats,
// and counts it as one across a compaction if the log it comes back to ends
// before the base of a running node's.
func (r *faultRun) recoverNode(id string, stats *faultStats) {
	c := r.c
	c.t.Helper()
	if r.compactedPast(id) {
		stats.compactedWhileDown++
	}
	stats.recoveries++
	delete(r.lastIndexAtCrash, id)
	r.note("recover %s", id)
	c.recover(id)
}

// replayApplied runs the entries a node applied through a plain map with its
// own table of client sessions, and returns the map and how many requests the
// entries hold more than once. A request whose ID is not higher than the last
// one taken for its client is skipped. Keep this in step with Store.Apply
// (D020): it exists to be a second statement of that rule.
func replayApplied(applied []appliedEntry) (want map[string]string, twice int, err error) {
	type request struct {
		client string
		id     uint64
	}
	want = make(map[string]string)
	sessions := make(map[string]uint64)
	entries := make(map[request]int)
	for _, e := range applied {
		if e.cmd == "" {
			continue // a no-op
		}
		cmd, err := store.DecodeCommand([]byte(e.cmd))
		if err != nil {
			return nil, 0, fmt.Errorf("entry %d does not decode: %w", e.index, err)
		}
		if cmd.ClientID != "" {
			entries[request{cmd.ClientID, cmd.RequestID}]++
			if last, ok := sessions[cmd.ClientID]; ok && cmd.RequestID <= last {
				continue
			}
			sessions[cmd.ClientID] = cmd.RequestID
		}
		switch cmd.Op {
		case store.OpPut:
			want[cmd.Key] = cmd.Value
		case store.OpDelete:
			delete(want, cmd.Key)
		}
	}
	for _, n := range entries {
		if n > 1 {
			twice++
		}
	}
	return want, twice, nil
}

// checkStoreAgainstLog replays the leader's applied log through replayApplied
// and fails the test if the leader's store holds anything else under a key the
// clients or the final write used. It returns how many requests the log holds
// in more than one entry: retries that reached the log twice, which the model,
// like the store, applies once.
//
// The history check cannot see a request applied twice: both entries come
// after the request's call and before the answer to its last attempt, so a
// second application looks like a write that took effect later, which the
// check allows. The model sees it, as a key that holds an earlier value than
// the writes the store was given since. It was shown to fail only with the
// change described in D042 (the session test of Store.Apply skipped); the
// deterministic cases of TestReplayAppliedMatchesStore cover the rule itself.
func (r *faultRun) checkStoreAgainstLog(leader string, applied []appliedEntry) int {
	c := r.c
	c.t.Helper()
	want, twice, err := replayApplied(applied)
	if err != nil {
		c.t.Fatalf("%s: %v", leader, err)
	}
	for _, key := range append(slices.Clone(faultKeys), finalKey) {
		got, err := r.stores[leader].Get(key)
		w, wantFound := want[key]
		if gotFound := err == nil; gotFound != wantFound || got != w {
			c.t.Errorf("%s's store holds %q (found %v) under %q, but the entries it applied leave %q (found %v), applying each request once",
				leader, got, gotFound, key, w, wantFound)
		}
	}
	return twice
}

// note records the step being taken.
func (r *faultRun) note(format string, args ...any) {
	r.steps = append(r.steps, fmt.Sprintf("%d: ", len(r.steps)+1)+fmt.Sprintf(format, args...))
}

// runFaultSchedule plays steps steps from seed against a cluster of size nodes
// over the storage that open returns, then lifts every fault and checks that
// the cluster converges on one log that every node has applied, that no
// entry committed during the run was lost on the way, and that what the
// clients saw is a linearizable history.
func runFaultSchedule(t *testing.T, size int, seed uint64, open func(*testing.T) persisterOpener, steps int) faultStats {
	t.Helper()
	r := &faultRun{
		logs:             make(map[string]*appliedLog),
		stores:           make(map[string]*store.Store),
		lastNode:         make(map[string]string),
		requests:         make(map[string]uint64),
		retryVia:         make(map[string]string),
		lastIndexAtCrash: make(map[string]int),
		rng:              rand.New(rand.NewPCG(seed, 0x6661756c74)), // "fault"
	}
	r.c = startCluster(t, size, seed, nodeOptions{
		openPersister:     open(t),
		snapshotThreshold: testThreshold,
		sm: func(id string) raft.StateMachine {
			m := newKVMachine() // a new, empty one at every start
			r.logs[id], r.stores[id] = m.log, m.kv
			return m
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
	// A crashed node has to come back before the nodes can be compared. These
	// recoveries are not steps of the schedule, so they are not counted: the
	// stats say what the steps did.
	for _, id := range c.crashed() {
		r.recoverNode(id, new(faultStats))
	}
	r.note("fire timers until one leader is followed by every node")
	leader := c.currentLeader()
	r.note("final write through %s (term %d)", leader.ID, leader.Term)
	c.propose(leader.ID, string(store.EncodePut(finalKey, finalKey)))
	checkSameState(c, r.logs, c.nodes[leader.ID].Status())
	want := r.stores[leader.ID].Snapshot()
	for _, id := range c.ids {
		if got := r.stores[id].Snapshot(); !bytes.Equal(got, want) {
			t.Errorf("%s's store holds %q, but %s's holds %q", id, got, leader.ID, want)
		}
	}

	// State Machine Safety over the whole run: what any node was seen to have
	// committed is what every node applied at that index, including the
	// entries that nodes have since discarded behind a snapshot.
	applied := r.logs[leader.ID].get()
	stats.duplicated += r.checkStoreAgainstLog(leader.ID, applied)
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
			stats.compacted = 1
			break
		}
	}

	// What the clients saw. Nothing outstanding can still be answered, so each
	// operation ends here; the final reads then see what is left of every key.
	r.note("end the clients' requests, then read every key through %s", leader.ID)
	r.finishClients(&stats)
	r.finalReads(leader.ID, &stats)
	r.checkHistory(seed)
	return stats
}

// TestClusterSurvivesRandomFaultSchedules runs the schedules of
// runFaultSchedule on 3 and 5 nodes, over memory and over files, with
// snapshots every few entries so that compaction, InstallSnapshot and
// restarts from a snapshot all fall among the faults. Time moves only through
// the cluster's fake clock.
func TestClusterSurvivesRandomFaultSchedules(t *testing.T) {
	// all sums the configurations that ran, for the one count that is too rare
	// to require of each (replacedAfterRetry, D046); ran counts them, so that a
	// run narrowed with -run to fewer than four does not apply the floor.
	var all faultStats
	ran := 0
	for _, storage := range []struct {
		name string
		open func(*testing.T) persisterOpener
	}{{"memory", memoryStorage}, {"file", fileStorage}} {
		for _, size := range []int{3, 5} {
			t.Run(fmt.Sprintf("%s/%d nodes", storage.name, size), func(t *testing.T) {
				var total faultStats
				for seed := range uint64(faultSeeds) {
					t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
						s := runFaultSchedule(t, size, seed, storage.open, faultSteps)
						total.add(s)
					})
				}
				// A schedule that drew none of a fault, or whose writes never
				// reached a snapshot, tests nothing about it, and a history with no
				// returned read or no write of unknown outcome tests little of the
				// linearizability check; across the seeds each must have happened.
				// A failed seed leaves the totals incomplete, and is what to look
				// at first.
				if t.Failed() {
					return
				}
				for _, f := range []struct {
					name string
					n    int
				}{
					{"writes", total.writes}, {"reads", total.reads},
					{"writes that returned", total.writesReturned},
					{"reads that returned", total.readsReturned},
					{"writes whose outcome stayed unknown", total.lost},
					{"retries of a write", total.retries},
					{"requests committed in two entries", total.duplicated},
					{"retries of a write after the node of its attempt crashed", total.retriedAfterCrash},
					{"restarts", total.restarts},
					{"crashes", total.crashes}, {"recoveries", total.recoveries},
					{"partitions", total.partitions}, {"cuts", total.cuts},
				} {
					if f.n == 0 {
						t.Errorf("the %d schedules took no %s between them: %+v (a floor on what the schedules cover: if only the retries or the requests in two entries are short, raise faultSeeds, see D042 and D046)", faultSeeds, f.name, total)
					}
				}
				// The point of keeping a node down: the others compact their logs
				// behind a snapshot while it is gone, so that it comes back to a
				// log that ends before theirs begin.
				if total.compactedWhileDown == 0 {
					t.Errorf("no node of the %d schedules was recovered by a step with a log compacted past its end, so they do not exercise a crash across a compaction: %+v", faultSeeds, total)
				}
				if total.compacted < faultSeeds/2 {
					t.Errorf("only %d of %d schedules compacted a log; they do not exercise snapshots", total.compacted, faultSeeds)
				}
				all.add(total)
				ran++
			})
		}
	}
	// A write that was sent again and whose latest entry another leader
	// replaced needs a deposed leader that accepted an attempt, a retry that
	// reaches the new leader, and a heal before the write's wait runs out. A
	// configuration often has none, so it cannot be required of each; the four
	// together can (D046). A run narrowed to fewer configurations skips the
	// floor, since it would fail by chance.
	if ran == 4 && !t.Failed() && all.replacedAfterRetry == 0 {
		t.Errorf("the %d schedules of each of the four configurations took no retried write whose latest entry was replaced between them: %+v (raise faultSeeds, see D046)", faultSeeds, all)
	}
}
