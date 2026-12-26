package transport

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// Network is an in-memory network connecting the nodes of one cluster in a
// single process. Each node registers its Handler under its ID and sends
// RPCs through the Endpoint for that ID.
//
// Delivery is a direct function call: an RPC runs the receiver's handler
// on the sender's goroutine and returns its reply, after optional faults:
//
//   - Partition cuts links between nodes until Heal or RestoreLink.
//   - CutLink cuts one direction of a link until RestoreLink or Heal.
//   - SetDropRate loses requests and replies with a given probability.
//   - SetMaxDelay delays each request by a random duration.
//   - SetDuplicateRate delivers some requests a second time, later.
//   - Unregister removes a node's handler, as a crash does, until Register
//     gives the node a new one.
//
// Because the handler runs on the sender's goroutine, a sender must not
// hold a lock the receiver's handler needs while it waits for a reply. A
// Raft node should not hold its mutex across an RPC in any case: RPCs to
// peers are issued in parallel and can be slow (§5.1).
//
// Faults fail fast with ErrUnreachable or ErrDropped rather than blocking
// until the caller's context expires, so tests do not wait on timeouts;
// Raft's own timers decide when to retry.
//
// Random choices (drops, delays, duplicates) come from a generator seeded in
// NewNetwork, so a sequence of RPCs sent one after another sees the same
// faults on every run. RPCs sent concurrently, as a Raft candidate or
// leader sends them, draw from the generator in scheduling order, so for
// them the seed fixes the fault rates but not which RPC gets which fault.
//
// A Network is safe for concurrent use. The zero value is not usable; use
// NewNetwork.
type Network struct {
	// sleep waits for d or until ctx is done. It is time-based in
	// production and replaced in tests so delay paths run without real
	// waiting.
	sleep func(ctx context.Context, d time.Duration) error

	mu       sync.Mutex
	handlers map[string]Handler
	// cut holds the directions that carry nothing, neither requests nor
	// replies. Partition cuts both directions of a link, CutLink one.
	cut      map[direction]bool
	dropRate float64
	maxDelay time.Duration
	dupRate  float64
	// held is, for each direction of a link, the second delivery waiting
	// for the next request to arrive there (SetDuplicateRate). swapHeld
	// takes it and puts the new one in its place in one step, so there is
	// never more than one.
	held map[direction]func(Handler)
	rng  *rand.Rand
}

// direction is one way along a link: from a sender to a receiver.
type direction struct{ from, to string }

// NewNetwork returns a network with no nodes, no cuts, no drops, no delay and
// no duplicates. seed fixes the random choices made once drops,
// delays or duplicates are enabled.
func NewNetwork(seed uint64) *Network {
	return &Network{
		sleep:    sleepCtx,
		handlers: make(map[string]Handler),
		cut:      make(map[direction]bool),
		held:     make(map[direction]func(Handler)),
		rng:      rand.New(rand.NewPCG(seed, seed)),
	}
}

// Register makes h the handler for RPCs sent to id, replacing any handler
// previously registered for id. Until a node registers, RPCs to it fail
// with ErrUnreachable, and so they do after Unregister.
func (n *Network) Register(id string, h Handler) {
	if h == nil {
		panic("transport: Register with nil handler")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister removes the handler for id, so that RPCs sent to id fail with
// ErrUnreachable, as they did before id registered: the network of a node
// whose process is gone. Cuts, which describe links and not nodes, are not
// touched, and neither are the copies held for later delivery
// (SetDuplicateRate): a copy held for id waits for the next request that
// reaches id, which is one to the handler that Register then installs. A
// request that was routed to the old handler before the call still runs on
// it and gets its reply. Unregister of an id with no handler does nothing.
func (n *Network) Unregister(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Endpoint returns the raft.Transport that node id uses to send RPCs. The
// sender's ID is what cuts are checked against. Endpoint can be
// called before id registers, which is what lets a raft.Node be built with
// its transport and then registered as the handler.
func (n *Network) Endpoint(id string) *Endpoint {
	return &Endpoint{net: n, id: id}
}

// Partition cuts every link between a node in a and a node in b, in both
// directions. Links within a or within b are unaffected, and a node that
// appears in both sets is not cut off from itself. Partitions accumulate
// until Heal, or RestoreLink undoes one direction of them. For example, Partition([]string{"n1"},
// []string{"n2", "n3"}) isolates n1 from the rest of a 3-node cluster.
func (n *Network) Partition(a, b []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, x := range a {
		for _, y := range b {
			if x != y {
				n.cut[direction{x, y}] = true
				n.cut[direction{y, x}] = true
			}
		}
	}
}

// CutLink cuts the direction from node from to node to, and leaves the
// opposite one as it is. Replies are cut like any other message: after
// CutLink("a", "b"), a request from a to b fails before b's handler runs, and
// a request from b to a is handled by a but its reply is lost. Cuts
// accumulate with each other and with those of Partition, until RestoreLink
// or Heal.
func (n *Network) CutLink(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[direction{from, to}] = true
}

// RestoreLink restores the direction from from to to, whether CutLink or
// Partition cut it, and leaves the opposite direction as it is.
func (n *Network) RestoreLink(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.cut, direction{from, to})
}

// Heal restores every direction cut by Partition or CutLink. It does not
// change the drop rate, delay or duplicate rate.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	clear(n.cut)
}

// SetDropRate makes the network lose each request, and independently each
// reply, with probability p. A lost request never reaches the receiver; a
// lost reply is lost after the receiver has handled the request. It panics
// unless 0 <= p <= 1.
func (n *Network) SetDropRate(p float64) {
	if !(p >= 0 && p <= 1) { // also rejects NaN
		panic(fmt.Sprintf("transport: drop rate %v not in [0, 1]", p))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetMaxDelay delays each request by a duration drawn uniformly from
// [0, d] before it is delivered. Zero, the default, disables delay. It
// panics if d is negative.
func (n *Network) SetMaxDelay(d time.Duration) {
	if d < 0 {
		panic(fmt.Sprintf("transport: negative max delay %v", d))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.maxDelay = d
}

// SetDuplicateRate makes the network deliver each request, with probability
// p, a second time. The first delivery is made as usual. The second is held
// until the next request from the same sender reaches the same receiver, and
// is made right after that one, so the receiver gets an old request after a
// newer one. That order holds for requests sent one at a time on a link; of
// two in flight together, the copy of either may follow the other in the
// order their handlers return. The sender of the releasing request waits for
// both. The reply to a second delivery is discarded: a call returns one reply,
// the one to its own request's first delivery.
//
// Only a request that reaches its receiver is duplicated, and only such a
// request releases the copy held for its direction. A held copy therefore
// outlasts a cut, Heal, later rate changes (0 makes no new copies) and
// Register, which hands it to the new handler. A copy that no later request
// follows is never delivered.
//
// It panics unless 0 <= p <= 1.
func (n *Network) SetDuplicateRate(p float64) {
	if !(p >= 0 && p <= 1) { // also rejects NaN
		panic(fmt.Sprintf("transport: duplicate rate %v not in [0, 1]", p))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dupRate = p
}

// fate is what the network decided for one RPC before sending it.
type fate struct {
	dropRequest bool
	dropReply   bool
	delay       time.Duration
	duplicate   bool
}

// decide draws the random faults for one RPC. It draws the same number of
// values for every RPC (given the current settings), whatever the outcome,
// so one RPC's fate does not shift the random sequence for the next.
func (n *Network) decide() fate {
	n.mu.Lock()
	defer n.mu.Unlock()
	var f fate
	if n.dropRate > 0 {
		f.dropRequest = n.rng.Float64() < n.dropRate
		f.dropReply = n.rng.Float64() < n.dropRate
	}
	if n.maxDelay > 0 {
		f.delay = time.Duration(n.rng.Int64N(int64(n.maxDelay) + 1))
	}
	if n.dupRate > 0 {
		f.duplicate = n.rng.Float64() < n.dupRate
	}
	return f
}

// route returns the handler registered for to if the direction from -> to is
// not cut. Only the receiver has to be registered: a sender may be an endpoint
// with no handler (a test probing a node directly, or a node that has not
// registered yet).
func (n *Network) route(from, to string) (Handler, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.handlers[to]
	if !ok || n.cut[direction{from, to}] {
		return nil, fmt.Errorf("%w: %s -> %s", ErrUnreachable, from, to)
	}
	return h, nil
}

// isCut reports whether the direction from -> to is cut. The reply path uses
// it, from the receiver back to the sender: the reply goes to the sender's
// endpoint, whether or not the sender has registered a handler.
func (n *Network) isCut(from, to string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.cut[direction{from, to}]
}

// swapHeld holds next for d and returns the copy it replaces, which the
// caller must now deliver. A nil next holds nothing, and a nil result means
// that no copy was waiting.
func (n *Network) swapHeld(d direction, next func(Handler)) func(Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	due := n.held[d]
	if next != nil {
		n.held[d] = next
	} else {
		delete(n.held, d)
	}
	return due
}

// Endpoint is one node's view of a Network: it sends RPCs from that node.
// It implements raft.Transport.
type Endpoint struct {
	net *Network
	id  string
}

var _ raft.Transport = (*Endpoint)(nil)

// RequestVote delivers args to peer's HandleRequestVote (§5.2).
func (e *Endpoint) RequestVote(ctx context.Context, peer string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	return call(ctx, e, peer, func(h Handler) raft.RequestVoteReply {
		return h.HandleRequestVote(args)
	})
}

// PreVote delivers args to peer's HandlePreVote (§9.6 of the dissertation).
func (e *Endpoint) PreVote(ctx context.Context, peer string, args raft.PreVoteArgs) (raft.PreVoteReply, error) {
	return call(ctx, e, peer, func(h Handler) raft.PreVoteReply {
		return h.HandlePreVote(args)
	})
}

// AppendEntries delivers a deep copy of args to peer's HandleAppendEntries
// (§5.3). The copy is taken before any delay, so the receiver never shares
// Entries or any Command with the sender, as raft.Transport requires. A
// duplicated request's two deliveries do not share them with each other
// either.
func (e *Endpoint) AppendEntries(ctx context.Context, peer string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	args.Entries = cloneEntries(args.Entries)
	return call(ctx, e, peer, func(h Handler) raft.AppendEntriesReply {
		delivered := args
		delivered.Entries = cloneEntries(args.Entries)
		return h.HandleAppendEntries(delivered)
	})
}

// InstallSnapshot delivers a deep copy of args to peer's
// HandleInstallSnapshot (§7). As for AppendEntries, the copy is taken before
// any delay, so the receiver never shares the snapshot's Data with the
// sender, and each delivery of it gets its own.
func (e *Endpoint) InstallSnapshot(ctx context.Context, peer string, args raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	args.Snapshot.Data = bytes.Clone(args.Snapshot.Data)
	return call(ctx, e, peer, func(h Handler) raft.InstallSnapshotReply {
		delivered := args
		delivered.Snapshot.Data = bytes.Clone(args.Snapshot.Data)
		return h.HandleInstallSnapshot(delivered)
	})
}

// call is the delivery path shared by the RPCs. handle invokes the right
// Handler method; for a duplicated request it is kept, and called again when a
// later request releases it. Reply is the RPC's reply type.
//
// The way there is checked when the request is delivered and the way back when
// the reply comes back, so a cut made while a request is delayed, or while
// the receiver is handling it, still stops the message.
func call[Reply any](ctx context.Context, e *Endpoint, peer string, handle func(Handler) Reply) (Reply, error) {
	var zero Reply
	// Draw before checking ctx so that a call with a cancelled context
	// still consumes its random values and does not shift the faults of
	// the calls after it.
	f := e.net.decide()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if f.dropRequest {
		return zero, fmt.Errorf("%w: request %s -> %s", ErrDropped, e.id, peer)
	}
	if f.delay > 0 {
		if err := e.net.sleep(ctx, f.delay); err != nil {
			return zero, err
		}
	}
	h, err := e.net.route(e.id, peer)
	if err != nil {
		return zero, err
	}
	reply := handle(h)
	// The request has arrived, so a copy of an earlier one that is on its
	// way arrives behind it, whatever then happens to its reply.
	var second func(Handler)
	if f.duplicate {
		second = func(h Handler) { handle(h) }
	}
	if earlier := e.net.swapHeld(direction{e.id, peer}, second); earlier != nil {
		earlier(h)
	}
	if e.net.isCut(peer, e.id) {
		return zero, fmt.Errorf("%w: reply %s -> %s", ErrUnreachable, peer, e.id)
	}
	if f.dropReply {
		return zero, fmt.Errorf("%w: reply %s -> %s", ErrDropped, peer, e.id)
	}
	return reply, nil
}

// cloneEntries deep-copies entries, including each Command. nil stays nil,
// so a heartbeat (no entries) looks the same to the receiver.
func cloneEntries(entries []raft.LogEntry) []raft.LogEntry {
	if entries == nil {
		return nil
	}
	out := make([]raft.LogEntry, len(entries))
	for i, ent := range entries {
		out[i] = ent
		out[i].Command = bytes.Clone(ent.Command)
	}
	return out
}

// sleepCtx waits for d, returning early with ctx.Err() if ctx is done
// first.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
