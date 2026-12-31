package raft_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Multi-node election tests, and the cluster harness that the heartbeat
// and replication tests (heartbeat_cluster_test.go,
// replication_cluster_test.go) share. They run whole clusters over
// the in-memory transport.Network, so they live in the external raft_test
// package (DECISIONS.md D006). All nodes share one fake clock: the test
// fires one timer (an election timeout or a leader's heartbeat) at a time
// and waits for the RPCs it caused, so every run follows the same sequence
// of events.

// *raft.Node is what transport.Network delivers RPCs to.
var _ transport.Handler = (*raft.Node)(nil)

type nopStateMachine struct{}

func (nopStateMachine) Apply(int, []byte)    {}
func (nopStateMachine) Snapshot() []byte     { return nil }
func (nopStateMachine) Restore([]byte) error { return nil }

// gate holds RPCs back until it is released, so a test can let several nodes
// reach the same point before any of them hears from another. A cluster has
// two: one for PreVote and one for RequestVote, so that a test can let the
// pre-vote round finish and stop the elections it leads to.
type gate struct {
	mu   sync.Mutex
	open chan struct{} // nil when not holding; closed by release
	// arrived receives a value each time an RPC reaches the gate while it
	// is holding, so a test can wait until the RPCs it expects are held
	// instead of polling.
	arrived chan struct{}
}

func newGate() *gate { return &gate{arrived: make(chan struct{}, 256)} }

// waitHeld waits until n RPCs have reached the gate since it began
// holding, and fails the test if they do not come.
func (g *gate) waitHeld(t *testing.T, n int) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for range n {
		select {
		case <-g.arrived:
		case <-timeout:
			t.Fatalf("timed out waiting for %d RPCs to reach the gate", n)
		}
	}
}

func (g *gate) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.open = make(chan struct{})
	for len(g.arrived) > 0 { // tokens of an earlier holding period
		<-g.arrived
	}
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
	case g.arrived <- struct{}{}:
	default: // a test that never waits must not block the sender
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// gatedTransport passes RPCs to the network once the gate lets them, and
// loses the AppendEntries RPCs that the cluster's drop function selects.
type gatedTransport struct {
	raft.Transport
	gate *gate
	c    *cluster
}

// errDropped is what a lost AppendEntries returns, as the network would
// for a dropped message.
var errDropped = errors.New("test: AppendEntries dropped")

func (g gatedTransport) AppendEntries(ctx context.Context, peer string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	if g.c.shouldDrop(peer, args) {
		return raft.AppendEntriesReply{}, errDropped
	}
	return g.Transport.AppendEntries(ctx, peer, args)
}

// PreVote delivers the request at once and holds the reply back, unlike
// RequestVote, which holds the request. A node that has won its pre-vote round
// is a candidate in term 1, and from then on it refuses the pre-votes of the
// others (their term is not ahead of its own), so a test can only get several
// nodes into the same election if every pre-vote has been answered, by nodes
// still in term 0, before any of them hears its answers.
func (g gatedTransport) PreVote(ctx context.Context, peer string, args raft.PreVoteArgs) (raft.PreVoteReply, error) {
	g.c.statsMu.Lock()
	g.c.preVotesSent[args.CandidateID]++
	g.c.statsMu.Unlock()
	reply, err := g.Transport.PreVote(ctx, peer, args)
	if err != nil {
		return reply, err
	}
	if err := g.c.preGate.wait(ctx); err != nil {
		return raft.PreVoteReply{}, err
	}
	return reply, nil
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
	// clocks are the nodes' views of clock, which stall and resume freeze
	// and thaw one by one.
	clocks map[string]*fakeclock.Stallable
	net    *transport.Network
	gate   *gate // holds RequestVote
	// preGate holds the replies to PreVote.
	preGate *gate
	// preVotesSent counts the PreVote RPCs each node has sent, to every
	// peer, so a test can show that a node tried and got nowhere.
	statsMu      sync.Mutex
	preVotesSent map[string]int
	// ids lists every node, crashed or not; use running for the ones that are up.
	ids   []string
	nodes map[string]*raft.Node
	// leaderOf records, for every term, the node seen leading it at any
	// settle so far, so Election Safety is checked across the whole run.
	leaderOf map[int]string
	// committed records, for every index, the first entry any node was
	// seen to have committed there, so State Machine Safety is checked
	// across the whole run too.
	committed map[int]raft.LogEntry
	// opts are the settings startNodes used; recover builds a node again
	// with them, over the storage opts.openPersister opens for it.
	opts nodeOptions
	// restarts counts the recoveries of each node, so a recovered node's
	// random timeouts differ from those of the node it replaces.
	restarts map[string]int
	// down holds the nodes that are crashed: stopped, and unregistered from
	// the network, until recover builds a new node for each. nodes keeps the
	// stopped Node of each, for a test that wants to see what it held, but
	// its Status is that of a process that is gone, so settle and leaders
	// skip it.
	down map[string]bool
	// killed holds the nodes whose process a test has killed in the middle of
	// a write (killmidwrite_cluster_test.go): they answer nothing and
	// settle and leaders skip them, but they stay in nodes until the test
	// calls crash for them, which stops them, and recover. killMu guards it,
	// since the kill happens on the node's own goroutine. A killed node is
	// deliberately not in down: only running and settle know about it, and
	// crashed and the helpers that read down (the fault clients, the
	// schedules) do not, so a test that kills a node uses none of those until
	// it has called kill.crash for it (not cluster.crash, which would not put
	// back the temporary file the dead process left).
	killMu sync.Mutex
	killed map[string]bool
	// dropMu guards drop, which, if set, selects the AppendEntries RPCs the
	// cluster loses (see setDrop).
	dropMu sync.Mutex
	drop   func(to string, args raft.AppendEntriesArgs) bool
}

// setDrop makes the cluster lose every AppendEntries for which f(to, args)
// is true, where to is the receiver and args.LeaderID the sender, until it
// is called again; nil loses none. It is finer than a partition: a test can
// let a new leader's first requests reach one peer only, which is how
// Figure 8 is built with a leader that appends a no-op (D018). A call
// affects the RPCs sent after it.
func (c *cluster) setDrop(f func(to string, args raft.AppendEntriesArgs) bool) {
	c.dropMu.Lock()
	defer c.dropMu.Unlock()
	c.drop = f
}

func (c *cluster) shouldDrop(to string, args raft.AppendEntriesArgs) bool {
	c.dropMu.Lock()
	f := c.drop
	c.dropMu.Unlock()
	return f != nil && f(to, args)
}

// newCluster starts nodes n1..n<size> on a shared fake clock, with
// ElectionTimeout 150ms and so the default heartbeat interval of 50ms.
// seed fixes every node's random timeouts (n1 uses seed, n2 seed+1, and
// so on).
func newCluster(t *testing.T, size int, seed uint64) *cluster {
	t.Helper()
	return newClusterWith(t, size, seed, nil)
}

// newClusterWith is newCluster with the state machine of each node chosen
// by sm (see nodeOptions.sm); nil gives every node a discarding one.
func newClusterWith(t *testing.T, size int, seed uint64, sm func(id string) raft.StateMachine) *cluster {
	t.Helper()
	return startCluster(t, size, seed, nodeOptions{sm: sm})
}

// startCluster does the work of newCluster. A test that needs something
// newCluster does not offer sets it in o (sm, openPersister); startCluster
// fills in the settings every cluster shares.
func startCluster(t *testing.T, size int, seed uint64, o nodeOptions) *cluster {
	t.Helper()
	c := &cluster{
		t:            t,
		clock:        fakeclock.New(time.Unix(1_000_000, 0)),
		clocks:       make(map[string]*fakeclock.Stallable),
		net:          transport.NewNetwork(seed),
		gate:         newGate(),
		preGate:      newGate(),
		preVotesSent: make(map[string]int),
		leaderOf:     make(map[int]string),
		committed:    make(map[int]raft.LogEntry),
		restarts:     make(map[string]int),
		down:         make(map[string]bool),
		killed:       make(map[string]bool),
	}
	for i := 1; i <= size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.clocks[id] = fakeclock.NewStallable(c.clock)
	}
	o.clockOf = func(id string) raft.Clock { return c.clocks[id] }
	o.electionTimeout = 150 * time.Millisecond
	o.seed = &seed
	o.wrap = func(tr raft.Transport) raft.Transport { return gatedTransport{tr, c.gate, c} }
	if o.openPersister == nil {
		o.openPersister = memoryStorage(t)
	}
	c.opts = o
	c.nodes = startNodes(t, c.net, c.ids, c.opts)
	return c
}

// crash stops node id and makes the network treat it as gone: RPCs sent to
// it fail with transport.ErrUnreachable, as they did before it registered,
// and it sends none, until recover brings it back. Its storage is as it was
// at the last step, and the rest of the cluster carries on without it:
// timers fire, entries commit, a new leader can be elected by the majority.
// A crash is not a partition: a partitioned node keeps running, and keeps
// its timers and its memory, while a crashed node loses them.
//
// The stopped node's Persister is not closed (a FilePersister stays open
// until the test ends), and recover opens another one on the same files; that
// is safe while nothing writes through the old one, and a test that makes
// writes fail through it will have to close it here.
//
// The crash happens between two steps in simulated time, so no write is cut
// short; cutting one short is what kill does (killmidwrite_cluster_test.go,
// D044), and crash is how a killed node is then stopped. crash then settles
// the others. The node must be running or killed.
func (c *cluster) crash(id string) {
	c.t.Helper()
	n, ok := c.nodes[id]
	if !ok {
		c.t.Fatalf("crash: unknown node %q", id)
	}
	if c.down[id] {
		c.t.Fatalf("crash: node %q is already crashed", id)
	}
	// Unregister first, so that nothing new reaches the node while it stops.
	c.net.Unregister(id)
	n.Stop()
	c.down[id] = true
	c.settle()
}

// recover replaces the crashed node id with a new Node built over the same
// storage, opened again by opts.openPersister, registers it on the network
// in its place and starts it, as a process that came back would be (a
// stopped Node cannot be started again, D009). The new node resumes as a
// follower with the term, vote and log it had saved; its commit index and
// applied index start at 0, and its random timeouts come from a stream of
// its own, seeded by the cluster's seed and the number of times id has
// recovered (stream 0 is the first start).
//
// A recovered node gets its state machine from the same constructor as the
// first one, so a stateful state machine that the constructor returns again
// sees the log applied from index 1 once more, unless the node saved a
// snapshot (nodeOptions.snapshotThreshold) and restores it from that.
//
// recover then settles the cluster. The node must be crashed.
func (c *cluster) recover(id string) {
	c.t.Helper()
	if _, ok := c.nodes[id]; !ok {
		c.t.Fatalf("recover: unknown node %q", id)
	}
	if !c.down[id] {
		c.t.Fatalf("recover: node %q is not crashed", id)
	}
	c.restarts[id]++
	n := buildNode(c.t, c.net, id, c.ids, c.opts.openPersister(id), c.opts, c.restarts[id])
	c.net.Register(id, n)
	c.nodes[id] = n
	delete(c.down, id)
	c.killMu.Lock()
	delete(c.killed, id)
	c.killMu.Unlock()
	n.Start()
	c.t.Cleanup(n.Stop) // Stop is idempotent, so this does not depend on startNodes' cleanup
	c.settle()
}

// stall freezes node id's timers, as a process that is paused would be: no
// election or heartbeat timeout of its runs, and its clock stands still,
// until resume. It still answers the RPCs that reach it and a test can still
// call it. A leader that is cut off and stalled stays leader, which is how a
// test reaches a leader that has been replaced and does not know it: a
// leader that runs steps down after an election timeout without a majority's
// replies (D041). A node's clock is stalled whole, so a stalled node sends no
// heartbeat and, if it is leader, no longer checks that a majority answers.
func (c *cluster) stall(id string) {
	c.t.Helper()
	cl, ok := c.clocks[id]
	if !ok {
		c.t.Fatalf("stall: unknown node %q", id)
	}
	cl.Stall()
}

// resume thaws node id after stall: its clock follows the cluster's again and
// the timers that came due meanwhile run, late.
func (c *cluster) resume(id string) {
	c.t.Helper()
	cl, ok := c.clocks[id]
	if !ok {
		c.t.Fatalf("resume: unknown node %q", id)
	}
	cl.Resume()
	c.settle()
}

// restart crashes node id and recovers it at once, in the same step of
// simulated time, so the others never run without it. To keep a node down
// while they run, call crash and recover with the steps between them.
func (c *cluster) restart(id string) {
	c.t.Helper()
	c.crash(id)
	c.recover(id)
}

// running returns the IDs of the nodes that are neither crashed nor killed, in
// the order of c.ids.
func (c *cluster) running() []string {
	c.killMu.Lock()
	defer c.killMu.Unlock()
	var out []string
	for _, id := range c.ids {
		if !c.down[id] && !c.killed[id] {
			out = append(out, id)
		}
	}
	return out
}

// crashed returns the IDs of the nodes that are crashed, in the order of c.ids:
// the ones running leaves out.
func (c *cluster) crashed() []string {
	var out []string
	for _, id := range c.ids {
		if c.down[id] {
			out = append(out, id)
		}
	}
	return out
}

// nodeOptions are the settings startNodes varies between tests.
type nodeOptions struct {
	// clock is shared by every node; nil means raft.SystemClock.
	clock raft.Clock
	// clockOf, if set, returns the clock of the node with the given ID, and
	// takes precedence over clock.
	clockOf func(id string) raft.Clock
	// electionTimeout is every node's ElectionTimeout.
	electionTimeout time.Duration
	// seed, if set, seeds the Rand of the node at ids[i] with *seed+i; nil
	// leaves Rand to its random default.
	seed *uint64
	// wrap, if set, wraps each node's network endpoint.
	wrap func(raft.Transport) raft.Transport
	// sm, if set, returns the state machine of the node with the given
	// ID; nil gives every node a state machine that discards commands.
	sm func(id string) raft.StateMachine
	// snapshotThreshold is every node's SnapshotThreshold.
	snapshotThreshold int
	// openPersister opens the storage of the node with the given ID.
	// startNodes requires it; startCluster fills in memoryStorage if the
	// test chose none.
	openPersister persisterOpener
}

// persisterOpener returns a Persister over the stable storage of node id, as
// a process starting up would open it. A node's first start and each of its
// restarts call it once, and every call for one id must see what the
// Persisters returned for that id before have saved.
type persisterOpener func(id string) raft.Persister

// memoryStorage keeps one MemoryPersister per node and hands the same one
// back at every restart: the object is the storage.
func memoryStorage(*testing.T) persisterOpener {
	stored := make(map[string]*raft.MemoryPersister)
	return func(id string) raft.Persister {
		if stored[id] == nil {
			stored[id] = &raft.MemoryPersister{}
		}
		return stored[id]
	}
}

// fileStorage keeps each node's state and log files in a directory of the
// test's own. Every open is a new FilePersister on the node's paths, so a
// restarted node knows only what the files hold.
func fileStorage(t *testing.T) persisterOpener {
	dir := t.TempDir()
	return func(id string) raft.Persister {
		p := raft.NewFilePersister(filepath.Join(dir, id))
		// Cleanups run last-registered first, and the node's Stop is
		// registered after its Persister is opened, so it runs before this.
		t.Cleanup(func() {
			if err := p.Close(); err != nil {
				t.Errorf("closing %s's persister: %v", id, err)
			}
		})
		return p
	}
}

// startNodes builds one node per ID, each with every other ID as a peer,
// registers it on net, starts them all, and stops them when the test
// ends. Each node's Persister comes from o.openPersister.
func startNodes(t *testing.T, net *transport.Network, ids []string, o nodeOptions) map[string]*raft.Node {
	t.Helper()
	nodes := make(map[string]*raft.Node, len(ids))
	for _, id := range ids {
		n := buildNode(t, net, id, ids, o.openPersister(id), o, 0)
		net.Register(id, n)
		nodes[id] = n
	}
	for _, id := range ids {
		nodes[id].Start()
	}
	t.Cleanup(func() {
		for _, id := range ids {
			nodes[id].Stop()
		}
	})
	return nodes
}

// clockFor returns the clock of the node with the given ID.
func (o nodeOptions) clockFor(id string) raft.Clock {
	if o.clockOf != nil {
		return o.clockOf(id)
	}
	return o.clock
}

// buildNode builds, without registering or starting it, the node id of a
// cluster whose members are ids, over persister p. If o.seed is set, the
// node's Rand is seeded with *o.seed plus the node's position in ids, on a
// PCG stream numbered by restarts: 0 for a node's first start (what
// startNodes uses), a different one after each restart.
func buildNode(t *testing.T, net *transport.Network, id string, ids []string, p raft.Persister, o nodeOptions, restarts int) *raft.Node {
	t.Helper()
	var peers []string
	for _, other := range ids {
		if other != id {
			peers = append(peers, other)
		}
	}
	var tr raft.Transport = net.Endpoint(id)
	if o.wrap != nil {
		tr = o.wrap(tr)
	}
	var sm raft.StateMachine = nopStateMachine{}
	if o.sm != nil {
		sm = o.sm(id)
	}
	cfg := raft.Config{
		ID:              id,
		Peers:           peers,
		Transport:       tr,
		StateMachine:    sm,
		Persister:       p,
		Clock:           o.clockFor(id),
		Logger:          slog.New(slog.DiscardHandler),
		ElectionTimeout: o.electionTimeout,

		SnapshotThreshold: o.snapshotThreshold,
	}
	if o.seed != nil {
		cfg.Rand = rand.New(rand.NewPCG(*o.seed+uint64(slices.Index(ids, id)), uint64(restarts)))
	}
	n, err := raft.NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// fireNext advances the clock to the next timer (an election timeout or a
// heartbeat), runs it, and waits until every RPC it caused has been
// answered. It then checks the election safety property.
func (c *cluster) fireNext() {
	c.t.Helper()
	if !c.clock.AdvanceToNext() {
		c.t.Fatal("no timer pending")
	}
	c.settle()
}

// settle waits for every node's outstanding RPCs, then checks two of the
// properties of Figure 3 across the whole run so far:
//
//   - Election Safety: at most one leader can be elected in a given term
//     (§5.2).
//   - State Machine Safety: once any node has committed an entry at an
//     index, no node ever commits a different entry there (§5.4.3). This is
//     checked on the committed prefix of every log; apply_cluster_test.go
//     checks what reached the state machines.
//
// It also checks that every node's Persister holds exactly the node's log,
// since a restarted node resumes from the Persister (DECISIONS.md D016). A
// crashed node is skipped: it has no process to check, and what its storage
// holds is checked again once it recovers.
func (c *cluster) settle() {
	c.t.Helper()
	for _, id := range c.running() {
		c.nodes[id].WaitForRPCs()
	}
	// A node can be killed while the RPCs are finishing (kill.die), so the
	// nodes to check are the ones still running afterwards.
	for _, id := range c.running() {
		s := c.nodes[id].Status()
		base, log, stored, err := c.nodes[id].LogState()
		if err != nil {
			c.t.Fatalf("%s: reading its stored log: %v", id, err)
		}
		if len(stored) != len(log) || !slices.EqualFunc(stored, log, func(a, b raft.LogEntry) bool {
			return a.Term == b.Term && bytes.Equal(a.Command, b.Command)
		}) {
			c.t.Fatalf("%s: stored log %v differs from its log %v", id, stored, log)
		}
		for i := base + 1; i <= s.CommitIndex; i++ {
			e := log[i-base-1]
			first, ok := c.committed[i]
			if !ok {
				c.committed[i] = e
				continue
			}
			if e.Term != first.Term || !bytes.Equal(e.Command, first.Command) {
				c.t.Fatalf("%s committed {term %d %q} at index %d, where {term %d %q} was committed before",
					id, e.Term, e.Command, i, first.Term, first.Command)
			}
		}
		if s.Role != raft.Leader {
			continue
		}
		if other, ok := c.leaderOf[s.Term]; ok && other != id {
			c.t.Fatalf("two leaders in term %d: %s and %s", s.Term, other, id)
		}
		c.leaderOf[s.Term] = id
	}
}

// leaders returns the status of every running node that thinks it is leader.
func (c *cluster) leaders() []raft.Status {
	var out []raft.Status
	for _, id := range c.running() {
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
			voters := 0
			for _, id := range c.ids {
				if id == l.ID {
					continue
				}
				s := c.nodes[id].Status()
				if s.VotedFor == l.ID {
					voters++
				}
				// A follower that heard the new leader's first AppendEntries before
				// its RequestVote has not voted: it already holds the leader's
				// no-op (D018), so the candidate's log is no longer as up to
				// date as its own (§5.4.1) and the late request is refused.
				// What it must never have done is vote for someone else.
				if s.Role != raft.Follower || s.Term != 1 || s.LeaderID != l.ID || (s.VotedFor != l.ID && s.VotedFor != "") {
					t.Errorf("%s: Status = %+v, want a follower in term 1 of leader %s that did not vote for anyone else", id, s, l.ID)
				}
			}
			// The leader won a majority, itself and at least one follower in a
			// 3-node cluster, and a granted vote is never cleared within a term.
			if voters < 1 {
				t.Errorf("no follower voted for leader %s, which cannot have won", l.ID)
			}
		})
	}
}

// TestClusterSplitVoteResolvesInLaterTerm checks the second acceptance
// criterion of #4. All three nodes time out and win their pre-vote rounds
// before any RequestVote is delivered, so each votes for itself and refuses
// the others: no one wins term 1. Their next timeouts are drawn
// independently, so one of them times out first in term 2 and wins.
func TestClusterSplitVoteResolvesInLaterTerm(t *testing.T) {
	for seed := range uint64(10) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := newCluster(t, 3, seed)

			// Initial timeouts are in [150ms, 300ms) and a candidate's next
			// one is at least 150ms after its first, so these three fires
			// are the three nodes' first timeouts. A pre-vote is granted
			// while nobody has been elected, so each node's round is won
			// whatever the others are doing.
			c.preGate.hold()
			c.gate.hold()
			for range 3 {
				c.clock.AdvanceToNext()
			}
			c.preGate.waitHeld(t, 6) // 3 nodes, 2 peers each
			c.preGate.release()
			c.gate.waitHeld(t, 6) // all three are candidates, with their requests held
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

// TestClusterIsolatedNodeCannotWin isolates n1 from the other two nodes. n1
// keeps timing out, but nobody answers its pre-vote rounds (D040), so it
// never raises its term; n2 and n3 together are a majority and elect a
// leader. Without Pre-Vote n1 would have been in a term of its own by then,
// and its first message after the partition would have deposed that leader.
// When the partition heals n1 follows the leader and the term is untouched.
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
			if s := c.nodes["n1"].Status(); s.Role != raft.Follower || s.Term != 0 || s.VotedFor != "" {
				t.Errorf("n1: Status = %+v after 20 timeouts, want a follower still in term 0 that voted for no one", s)
			}
			if !majorityLeader {
				t.Fatal("n2 and n3 never elected a leader")
			}
			leader := c.leaders()[0]

			c.net.Heal()
			c.fireUntil(20, "n1 following "+leader.ID, func() bool {
				return c.nodes["n1"].Status().LeaderID == leader.ID
			})
			if s := c.nodes[leader.ID].Status(); s.Role != raft.Leader || s.Term != leader.Term {
				t.Errorf("%s: Status = %+v, want still leader of term %d", leader.ID, s, leader.Term)
			}
			if s := c.nodes["n1"].Status(); s.Role != raft.Follower || s.Term != leader.Term {
				t.Errorf("n1: Status = %+v, want a follower in term %d", s, leader.Term)
			}
		})
	}
}

// TestClusterLeaderStepsDownWhenCandidateHasHigherTerm checks the "step
// down on higher term" rule end to end. The leader is cut off from the
// others, who stop hearing heartbeats, time out and elect a leader of a
// higher term. The old leader is stalled, so it cannot know and stays leader
// of term 1 (one that ran would step down by itself, D041; see
// TestClusterPartitionedLeaderIsReplaced). Once it can reach the others again,
// the first message of the new term that reaches it makes it step down.
//
// Before Pre-Vote (D040) a follower cut off from the leader raised its term at
// every timeout and deposed the leader when it came back, which is what this
// test showed; now it takes a majority that cannot hear the leader.
func TestClusterLeaderStepsDownWhenCandidateHasHigherTerm(t *testing.T) {
	c := newCluster(t, 3, 7)
	c.fireNext()
	first := c.leaders()
	if len(first) != 1 {
		t.Fatalf("leaders = %+v, want one", first)
	}
	old := first[0]
	rest := otherIDs(c.ids, old.ID)

	// Stalled, the old leader does not run its heartbeat timer, so it does not
	// notice that no majority answers it (D041), and stays leader of its term.
	c.stall(old.ID)
	c.net.Partition([]string{old.ID}, rest)
	var next raft.Status
	c.fireUntil(50, "a new leader among "+fmt.Sprint(rest), func() bool {
		var ok bool
		next, ok = c.leaderAmong(rest, old.Term)
		return ok
	})
	if s := c.nodes[old.ID].Status(); s.Role != raft.Leader || s.Term != old.Term {
		t.Fatalf("old leader %s: Status = %+v, want still leader of term %d while it is cut off", old.ID, s, old.Term)
	}

	c.net.Heal()
	c.fireUntil(10, old.ID+" stepping down", func() bool {
		return c.nodes[old.ID].Status().Term == next.Term
	})
	if s := c.nodes[old.ID]; s.Status().Role != raft.Follower {
		t.Errorf("old leader %s: Status = %+v, want a follower in term %d", old.ID, s.Status(), next.Term)
	}
	if s := c.nodes[next.ID].Status(); s.Role != raft.Leader || s.Term != next.Term {
		t.Errorf("new leader %s: Status = %+v, want it to stay leader of term %d", next.ID, s, next.Term)
	}
}

// otherIDs returns ids without the given ones.
func otherIDs(ids []string, without ...string) []string {
	var out []string
	for _, id := range ids {
		if !slices.Contains(without, id) {
			out = append(out, id)
		}
	}
	return out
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
// time.AfterFunc callbacks for elections and heartbeats on their own
// goroutines, racing with RPC handlers and Stop. Unlike the tests above it
// is not step by step; it polls until some node is leader, and checks
// Election Safety on every poll.
func TestClusterOnSystemClock(t *testing.T) {
	ids := []string{"n1", "n2", "n3"}
	nodes := startNodes(t, transport.NewNetwork(1), ids, nodeOptions{electionTimeout: 5 * time.Millisecond, openPersister: memoryStorage(t)})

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

// preVoteCount returns how many PreVote RPCs node id has sent so far.
func (c *cluster) preVoteCount(id string) int {
	c.statsMu.Lock()
	defer c.statsMu.Unlock()
	return c.preVotesSent[id]
}
