package raft_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/DanteKG05/kvraft/internal/linearize"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

// Clients for the randomized fault schedules (#120, DECISIONS.md D037). The
// schedules used to propose opaque commands on the leader and look only at
// Raft's own invariants. Here the commands are puts and deletes on a real
// store, a few logical clients read it too, and every operation a client
// sent is recorded as a linearize.Op, so that the run ends with a judgement
// of what the clients could see (D035).
//
// A client does what the HTTP API's handlers do (cmd/kvraft/main.go): a write
// is Propose and then WaitApplied, a read is ReadBarrier and then a Get on the
// node's store, and a node that does not lead sends the client on to the
// leader it names. The steps of a schedule are instants and nothing in them
// waits, so an operation is started in one step and looked at again after
// every later step, until it has an answer or the client gives up.
//
// A write carries its client's ID and a request ID (store.EncodeRequest,
// D020), and a client whose write has waited too long sends it again, with the
// same two IDs, to whichever node it reaches next (#128, D042). The retry
// may therefore reach the log while the first attempt is still in another log,
// and both entries may commit; the store applies the request once. The history
// still holds one operation per request, from the first attempt's call.

const (
	// faultClients is how many logical clients the schedules have. Each has at
	// most one operation outstanding, as D020 asks of a client, so at most this
	// many operations on one key are in flight, plus the ones given up.
	faultClients = 3
	// faultOpTimeout is how many steps a client waits for an answer before it
	// gives up, as the HTTP API's commit timeout makes a client do (a 504). The
	// operation's outcome is then unknown.
	faultOpTimeout = 10
	// faultAttempts is how many times a client sends one write, the first
	// attempt included, before it gives the request up for good (D042). Each
	// attempt waits faultOpTimeout steps, so a request can keep its client busy
	// for faultAttempts*faultOpTimeout steps of a schedule's faultSteps.
	faultAttempts = 3
	// finalClient names the reads made once the cluster is healed and
	// converged; they are not drawn by the schedule. A final read that is dropped
	// or not served is a failure of the test, not an outcome to record: nothing is
	// faulty by then, so it can only mean a node refuses or hangs on a healthy
	// cluster. giveUp and finishRead check that.
	finalClient = "final"
	// finalKey is the key of the write the schedules end with, after the
	// clients' keys.
	finalKey = "final"
)

// faultClient returns the name of logical client i, from 0, which is also its
// client ID (D020).
func faultClient(i int) string { return fmt.Sprintf("c%d", 1+i) }

// faultKeys are the keys the clients use. Few keys, so that operations meet.
var faultKeys = []string{"a", "b"}

// kvMachine is the state machine of a node in the schedules: a key-value
// store, which the clients read and which the writes change, and the appliedLog
// that the schedules' other checks compare across nodes.
type kvMachine struct {
	log *appliedLog
	kv  *store.Store
}

func newKVMachine() *kvMachine {
	return &kvMachine{log: &appliedLog{}, kv: store.NewWithLogger(slog.New(slog.DiscardHandler))}
}

// kvSnapshot is kvMachine's snapshot: the snapshots of its two parts.
type kvSnapshot struct {
	Log   []byte
	Store []byte
}

func (m *kvMachine) Apply(index int, command []byte) {
	m.log.Apply(index, command)
	m.kv.Apply(index, command)
}

func (m *kvMachine) Snapshot() []byte {
	data, err := json.Marshal(kvSnapshot{Log: m.log.Snapshot(), Store: m.kv.Snapshot()})
	if err != nil {
		panic(err)
	}
	return data
}

// Restore loads a snapshot of both parts. Both parts come from Snapshot, so
// neither load fails on a snapshot the node made itself.
func (m *kvMachine) Restore(data []byte) error {
	var s kvSnapshot
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if err := m.kv.Restore(s.Store); err != nil {
		return err
	}
	return m.log.Restore(s.Log)
}

// clientOp is an operation that a client has sent and that has no answer yet.
type clientOp struct {
	// op is what the history will hold: everything but Return, which is set
	// when the outcome is known.
	op linearize.Op
	// id and node are the node the request reached, and the Node object that
	// was running as id then, so that a crash is noticed even when the node
	// recovers within the same step.
	id   string
	node *raft.Node
	// index and term identify the entry of a write; of a read, index is the
	// entry its barrier added to the node's log. Of a write that has been
	// retried they identify the entry of the latest attempt, the one the client
	// is waiting for; id and node are that attempt's node.
	index, term int
	// step is the step the client sent the request, or its latest attempt, in.
	step int
	// cmd is what every attempt of a write proposes: the put or delete wrapped
	// in the client's ID and the request's ID (D020). attempts is how many
	// attempts a node has accepted, and stalled says that the latest one has
	// waited too long, or lost its node, and the client will send the request
	// again at the start of the next step if it has attempts left. A write
	// goes: sent, then stalled, then sent again (stalled false, one more
	// attempt), until it is answered or has no attempt left and is given up.
	// Only the latest attempt is waited for.
	cmd      []byte
	attempts int
	stalled  bool
	// nodeLost says that the node of an attempt crashed or was replaced while
	// the write waited, whether or not the attempt had stalled by time first.
	// retryStalled counts the retry that follows (faultStats.retriedAfterCrash)
	// and clears it.
	nodeLost bool
	// done and cancel belong to a read: ReadBarrier's result, and the way to
	// end it.
	done   <-chan error
	cancel context.CancelFunc
}

// tick returns the next timestamp: the schedule's own counter, which every
// call and every return of an operation takes one of (D037).
func (r *faultRun) tick() int64 {
	r.clock++
	return r.clock
}

// target returns the node a request reaches when a client starts with the node
// via and moves on to the next node whenever it gets no leader: a node that is
// down, or that names no leader or one that is down, is skipped. A node that
// thinks it leads is the target, and one that does not sends the client to the
// leader it names, as the HTTP API's redirect does. It returns "" if no node
// sends the client to a leader.
//
// It does not say whether the target will take the request: a node that is
// still leader of an old term does, and one that no longer leads does not. A
// follower in a minority that names a leader of an old term sends the client
// to a node that cannot commit, which is what the clients are there to meet.
func (r *faultRun) target(via string) string {
	c := r.c
	start := slices.Index(c.ids, via)
	for i := range c.ids {
		id := c.ids[(start+i)%len(c.ids)]
		if c.down[id] {
			continue
		}
		s := c.nodes[id].Status()
		switch {
		case s.Role == raft.Leader:
			return id
		case s.LeaderID != "" && !c.down[s.LeaderID]:
			return s.LeaderID
		}
	}
	return ""
}

// clientVia draws the node a client sends its next request to first: half the
// time the node it last reached, which a client that has found the leader keeps
// using until told otherwise, and so goes on using after the node has been
// deposed without knowing it; otherwise any node. Both draws are always made
// (D033).
func (r *faultRun) clientVia(client string) string {
	random := r.c.ids[r.rng.IntN(len(r.c.ids))]
	sticky := r.rng.IntN(2) == 0
	if last := r.lastNode[client]; last != "" && sticky {
		return last
	}
	return random
}

// busy reports whether the client has an operation outstanding.
func (r *faultRun) busy(client string) bool {
	for _, p := range r.ops {
		if p.op.Client == client {
			return true
		}
	}
	return false
}

// clientWrite is a step: a client puts a new value under a key, or deletes
// it, through a node. Every draw is made whether or not the request can be
// sent, so that the sequence of draws is the seed's alone (D033).
func (r *faultRun) clientWrite(stats *faultStats) {
	c := r.c
	c.t.Helper()
	client := faultClient(r.rng.IntN(faultClients))
	key := faultKeys[r.rng.IntN(len(faultKeys))]
	via := r.clientVia(client)
	del := r.rng.IntN(4) == 0
	r.writes++
	op := linearize.Op{Client: client, Key: key, Kind: linearize.Delete}
	cmd := store.EncodeDelete(key)
	if !del {
		// Every put has a value of its own, which keeps the check cheap and lets
		// a read say which write it saw (D035).
		op.Kind, op.Input = linearize.Put, fmt.Sprintf("v%d", r.writes)
		cmd = store.EncodePut(key, op.Input)
	}
	// A client numbers its requests 1, 2, 3, ...: the next number is used up
	// only once a node has accepted the request, since a request that no log
	// has seen cannot be replayed by a late copy (D020).
	request := r.requests[client] + 1
	cmd = store.EncodeRequest(client, request, cmd)
	id := r.target(via)
	switch {
	case r.busy(client):
		r.note("%v: %s is still waiting for an answer", op, client)
		return
	case id == "":
		r.note("%v via %s: no node names a leader", op, via)
		return
	}
	r.lastNode[client] = id
	node := c.nodes[id]
	op.Call = r.tick()
	index, term, ok := node.Propose(cmd)
	if !ok {
		r.note("%v via %s: %s does not lead, so nothing was proposed", op, via, id)
		return
	}
	r.requests[client] = request
	r.note("%v via %s: request %d proposed by %s as entry %d of term %d", op, via, request, id, index, term)
	stats.writes++
	r.ops = append(r.ops, &clientOp{op: op, id: id, node: node, index: index, term: term, step: r.stepNo, cmd: cmd, attempts: 1})
}

// drawRetryNodes draws, for every client, the node a retry sent in this step
// would start at, whether or not any client retries: the draws belong to the
// step, so that the sequence of draws stays the seed's alone (D033).
func (r *faultRun) drawRetryNodes() {
	for i := range faultClients {
		r.retryVia[faultClient(i)] = r.c.ids[r.rng.IntN(len(r.c.ids))]
	}
}

// retryStalled sends again, in the step that starts, every write whose latest
// attempt has stalled and has attempts left. The retry goes where a request
// sent from the node drawn for the client goes (target); if no node names a
// leader, or the node refuses, the write stays stalled and is tried again
// at the start of the next step. It runs before the step's own action so that
// the RPCs a Propose starts are settled by the step's end (see startRead).
func (r *faultRun) retryStalled(stats *faultStats) {
	c := r.c
	c.t.Helper()
	for _, p := range r.ops {
		if !p.stalled {
			continue
		}
		via := r.retryVia[p.op.Client]
		id := r.target(via)
		if id == "" {
			r.note("%v: retry via %s: no node names a leader", p.op, via)
			continue
		}
		node := c.nodes[id]
		index, term, ok := node.Propose(p.cmd)
		if !ok {
			r.note("%v: retry via %s: %s does not lead, so nothing was proposed", p.op, via, id)
			continue
		}
		p.attempts++
		r.lastNode[p.op.Client] = id
		p.id, p.node, p.index, p.term, p.step, p.stalled = id, node, index, term, r.stepNo, false
		stats.retries++
		if p.nodeLost {
			stats.retriedAfterCrash++
			p.nodeLost = false
		}
		r.note("%v: retry %d via %s: proposed by %s as entry %d of term %d", p.op, p.attempts, via, id, index, term)
	}
}

// clientRead is a step: a client reads a key through a node, with a read
// barrier on the node that the request reaches.
func (r *faultRun) clientRead(stats *faultStats) {
	c := r.c
	c.t.Helper()
	client := faultClient(r.rng.IntN(faultClients))
	key := faultKeys[r.rng.IntN(len(faultKeys))]
	via := r.clientVia(client)
	op := linearize.Op{Client: client, Key: key, Kind: linearize.Get}
	id := r.target(via)
	switch {
	case r.busy(client):
		r.note("%v: %s is still waiting for an answer", op, client)
		return
	case id == "":
		r.note("%v via %s: no node names a leader", op, via)
		return
	}
	r.lastNode[client] = id
	if r.startRead(op, id) {
		r.note("%v via %s: barrier at entry %d of %s", op, via, r.ops[len(r.ops)-1].index, id)
		stats.reads++
	} else {
		r.note("%v via %s: %s does not lead, so there was no barrier", op, via, id)
	}
}

// startRead calls ReadBarrier on node id for the read op, on a goroutine of its
// own because it does not return until the barrier's entry commits, which
// takes steps. It returns false if the node refused, and otherwise once the
// barrier's entry is in the node's log, adding the operation to r.ops.
//
// Waiting for the entry matters: Propose starts the RPCs for it, which must
// not race with the settle that ends the step (see WaitForRPCs).
//
// This is cluster.startBarrier (read_cluster_test.go) with two differences
// that a shared helper would have to carry: a node that refuses is a result
// here, not a failure, and the caller needs the index of the entry. Change the
// polling of one and look at the other. startBarrier never looks at the
// result before the entry is in the log, so it does not have the race that
// the second Status call below closes: a barrier that finished between two
// polls just ends its loop one poll earlier.
func (r *faultRun) startRead(op linearize.Op, id string) bool {
	c := r.c
	c.t.Helper()
	node := c.nodes[id]
	before := node.Status().LastLogIndex
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	op.Call = r.tick()
	go func() { done <- node.ReadBarrier(ctx) }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) { // only the poll interval
		s := node.Status()
		if s.LastLogIndex <= before {
			select {
			case err := <-done:
				if errors.Is(err, raft.ErrNotLeader) {
					cancel()
					return false
				}
				// The barrier may have proposed its entry, committed it and been
				// answered between the Status call above and this receive (the
				// network delivers synchronously, so one poll can be enough). The
				// entry went into the log before the result was sent, so look again.
				if s = node.Status(); s.LastLogIndex <= before {
					cancel()
					c.t.Fatalf("%s: ReadBarrier returned %v without adding an entry", id, err)
					return false // not reached: Fatalf ends the test
				}
				// Hand the result back for finishRead. The send cannot block: the
				// sender goroutine has returned, nothing else reads done until
				// finishRead, and the receive above emptied its one slot.
				done <- err
			default:
				if time.Now().After(deadline) {
					c.t.Fatalf("%s: ReadBarrier neither refused nor added an entry to the log", id)
				}
				continue
			}
		}
		r.ops = append(r.ops, &clientOp{op: op, id: id, node: node, index: s.LastLogIndex, step: r.stepNo, done: done, cancel: cancel})
		return true
	}
}

// pollOps looks at every operation still outstanding, after a step, and
// records the ones that have an answer or that the client gives up on.
func (r *faultRun) pollOps(stats *faultStats) {
	r.c.t.Helper()
	pending := r.ops[:0]
	for _, p := range r.ops {
		if !r.resolve(p, false, stats) {
			pending = append(pending, p)
		}
	}
	clear(r.ops[len(pending):]) // drop the pointers of the ones removed
	r.ops = pending
}

// resolve records the outcome of p if there is one and reports whether there
// was. With final set an operation that is not answered is given up at once.
//
// What each outcome says about the history:
//   - A write whose entry applied on the node it was sent to returned, with
//     the time it was noticed, which is not before it happened: a later Return
//     only makes the operation overlap more others.
//   - A write sent once whose entry was replaced by another leader's certainly
//     changed nothing, and is left out. One that was sent again may have
//     taken effect through an earlier attempt, so it is NoReturn.
//   - A write whose node crashed, or that has waited too long, with no attempt
//     left, or whose entry a snapshot covered before the node could say which
//     it was, may have taken effect at any time after its call: NoReturn. A
//     write that has attempts left is not given up but marked stalled, and is
//     sent again (retryStalled).
//   - A read that was served returned the value it read; any other read is left
//     out, because a read that returned nothing constrains nothing.
func (r *faultRun) resolve(p *clientOp, final bool, stats *faultStats) bool {
	c := r.c
	c.t.Helper()
	gone := c.down[p.id] || c.nodes[p.id] != p.node
	switch {
	case gone && !final && p.retryable():
		p.stalled, p.nodeLost = true, true
		return false
	case gone:
		r.giveUp(p, "its node crashed", stats)
	case p.node.Status().CommitIndex >= p.index:
		// The entry is committed on the node: the answer is on its way. Only a
		// hang makes the deadline matter.
		if p.op.Kind == linearize.Get {
			r.finishRead(p, stats)
		} else {
			r.finishWrite(p, stats)
		}
	case !final && r.stepNo-p.step >= faultOpTimeout && p.retryable():
		p.stalled = true
		return false
	case final || r.stepNo-p.step >= faultOpTimeout:
		r.giveUp(p, "no answer in time", stats)
	default:
		return false
	}
	return true
}

// retryable reports whether p is a write that may still be sent again: a read
// is never retried, and a write is sent at most faultAttempts times.
func (p *clientOp) retryable() bool {
	return p.op.Kind != linearize.Get && p.attempts < faultAttempts
}

// giveUp ends p with no answer: a write whose outcome is unknown is recorded
// as such, a read is dropped. why says it in the notes.
func (r *faultRun) giveUp(p *clientOp, why string, stats *faultStats) {
	if p.op.Kind == linearize.Get {
		p.cancel()
		r.note("%v: dropped, %s", p.op, why)
		if p.op.Client == finalClient {
			r.c.t.Fatalf("a final read was dropped: %s", why)
		}
		return
	}
	p.op.Return = linearize.NoReturn
	r.history = append(r.history, p.op)
	stats.lost++
	r.note("%v: unknown, %s", p.op, why)
}

// finishWrite records a write whose entry is committed on its node.
func (r *faultRun) finishWrite(p *clientOp, stats *faultStats) {
	c := r.c
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	switch err := p.node.WaitApplied(ctx, p.index, p.term); {
	case err == nil:
		p.op.Return = r.tick()
		r.history = append(r.history, p.op)
		stats.writesReturned++
		r.note("%v: returned", p.op)
	case errors.Is(err, raft.ErrEntryReplaced) && p.attempts == 1:
		r.note("%v: its entry was replaced, left out", p.op)
	case errors.Is(err, raft.ErrEntryReplaced):
		// The entry of the latest attempt is gone, but an earlier attempt's may
		// still commit and apply, so the request may have taken effect.
		p.op.Return = linearize.NoReturn
		r.history = append(r.history, p.op)
		stats.lost++
		stats.replacedAfterRetry++
		r.note("%v: unknown, the entry of attempt %d was replaced and an earlier one may not have been", p.op, p.attempts)
	case errors.Is(err, raft.ErrEntryCompacted):
		p.op.Return = linearize.NoReturn
		r.history = append(r.history, p.op)
		stats.lost++
		r.note("%v: unknown, a snapshot covered its entry", p.op)
	default:
		c.t.Fatalf("%s: WaitApplied(%d, %d) for a committed write: %v", p.id, p.index, p.term, err)
	}
}

// finishRead records a read whose barrier entry is committed on its node: it
// reads the node's store if the barrier passed. The store is read once the
// node has applied everything it has committed, which the barrier does not
// ask for but which takes away one source of difference between runs of a
// seed (how many of the entries committed in the same step the apply loop has
// reached); the read is still after the barrier, so it is still current. It
// does not make runs of a seed identical: see D037.
func (r *faultRun) finishRead(p *clientOp, stats *faultStats) {
	c := r.c
	c.t.Helper()
	defer p.cancel()
	var err error
	select {
	case err = <-p.done:
	case <-time.After(10 * time.Second):
		c.t.Fatalf("%s: ReadBarrier did not return, though its entry %d is committed: Status = %+v", p.id, p.index, p.node.Status())
	}
	if err != nil {
		r.note("%v: not served, %v", p.op, err)
		if p.op.Client == finalClient {
			c.t.Fatalf("a final read was not served: %v", err)
		}
		return
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) { // only the poll interval
		if s := p.node.Status(); s.LastApplied >= s.CommitIndex {
			break
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("%s: never applied what it had committed: Status = %+v", p.id, p.node.Status())
		}
	}
	v, err := r.stores[p.id].Get(p.op.Key)
	switch {
	case err == nil:
		p.op.Output, p.op.Found = v, true
	case !errors.Is(err, store.ErrNotFound):
		c.t.Fatalf("%s: Get(%q): %v", p.id, p.op.Key, err)
	}
	p.op.Return = r.tick()
	r.history = append(r.history, p.op)
	if p.op.Client != finalClient {
		// The final reads are made in every run; counting them would let the
		// assertion on returned reads pass with every client read dropped.
		stats.readsReturned++
	}
	r.note("%v: returned", p.op)
}

// finishClients ends every operation still outstanding, at the end of a run
// whose faults are lifted and whose nodes have converged: whatever is not
// answered now never will be.
func (r *faultRun) finishClients(stats *faultStats) {
	r.c.t.Helper()
	for _, p := range r.ops {
		r.resolve(p, true, stats)
	}
	r.ops = nil
}

// finalReads reads every key through the leader, with a client of its own,
// once everything else has ended. A write that was answered and then lost
// shows here, as a value that no history can explain, even if no client
// happened to read the key afterwards.
func (r *faultRun) finalReads(leader string, stats *faultStats) {
	c := r.c
	c.t.Helper()
	for _, key := range faultKeys {
		op := linearize.Op{Client: finalClient, Key: key, Kind: linearize.Get}
		if !r.startRead(op, leader) {
			c.t.Fatalf("%s refused a final read although it leads", leader)
		}
	}
	c.settle()
	c.fireUntil(100, "the final reads returned", func() bool {
		r.pollOps(stats)
		return len(r.ops) == 0
	})
}

// checkHistory fails the test if the operations the clients recorded cannot
// be explained as a linearizable history, and prints the witness the checker
// found. The seed fixes the steps, not the history (D033, D037), so the witness
// and the steps that the test logs are the evidence; the seed is where to start
// looking, and a rerun may need -count to fail again.
func (r *faultRun) checkHistory(seed uint64) {
	c := r.c
	c.t.Helper()
	ok, witness := linearize.Check(r.history)
	if ok {
		return
	}
	lines := make([]string, len(witness))
	for i, op := range witness {
		lines[i] = op.String()
	}
	c.t.Errorf("seed %d, %d nodes: the history of %d operations is not linearizable. One key's operations, up to the read whose answer cannot be explained (the last):\n  %s",
		seed, len(c.ids), len(r.history), strings.Join(lines, "\n  "))
}
