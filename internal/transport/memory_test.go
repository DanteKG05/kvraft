package transport

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
)

// recorder is a Handler that records what it receives and answers with a
// reply that identifies it, so tests can check which node handled an RPC.
type recorder struct {
	id string

	mu    sync.Mutex
	votes []raft.RequestVoteArgs
	// preVotes are the PreVote requests received.
	preVotes []raft.PreVoteArgs
	appends  []raft.AppendEntriesArgs
	// installs are the InstallSnapshot requests received.
	installs []raft.InstallSnapshotArgs
	// onAppend, if set, runs inside HandleAppendEntries before it
	// returns, to simulate events that happen while the receiver works.
	onAppend func()
}

func (r *recorder) HandleRequestVote(args raft.RequestVoteArgs) raft.RequestVoteReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.votes = append(r.votes, args)
	return raft.RequestVoteReply{Term: args.Term, VoteGranted: r.id == "n2"}
}

func (r *recorder) HandlePreVote(args raft.PreVoteArgs) raft.PreVoteReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.preVotes = append(r.preVotes, args)
	return raft.PreVoteReply{Term: args.Term - 1, VoteGranted: r.id == "n2"}
}

func (r *recorder) HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply {
	r.mu.Lock()
	r.appends = append(r.appends, args)
	hook := r.onAppend
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return raft.AppendEntriesReply{Term: args.Term, Success: true}
}

func (r *recorder) HandleInstallSnapshot(args raft.InstallSnapshotArgs) raft.InstallSnapshotReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.installs = append(r.installs, args)
	return raft.InstallSnapshotReply{Term: args.Term, Success: true}
}

func (r *recorder) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.votes) + len(r.preVotes) + len(r.appends) + len(r.installs)
}

// newCluster returns a network with nodes n1..n<size> registered.
func newCluster(t *testing.T, seed uint64, size int) (*Network, map[string]*recorder) {
	t.Helper()
	net := NewNetwork(seed)
	nodes := make(map[string]*recorder, size)
	for i := 1; i <= size; i++ {
		id := fmt.Sprintf("n%d", i)
		nodes[id] = &recorder{id: id}
		net.Register(id, nodes[id])
	}
	return net, nodes
}

// ping sends an empty AppendEntries from -> to and returns the error.
func ping(net *Network, from, to string) error {
	_, err := net.Endpoint(from).AppendEntries(context.Background(), to, raft.AppendEntriesArgs{Term: 1, LeaderID: from})
	return err
}

func TestDelivery(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	ep := net.Endpoint("n1")
	ctx := context.Background()

	voteArgs := raft.RequestVoteArgs{Term: 3, CandidateID: "n1", LastLogIndex: 4, LastLogTerm: 2}
	vr, err := ep.RequestVote(ctx, "n2", voteArgs)
	if err != nil {
		t.Fatalf("RequestVote: %v", err)
	}
	if want := (raft.RequestVoteReply{Term: 3, VoteGranted: true}); vr != want {
		t.Errorf("RequestVote reply = %+v, want %+v (n2's reply)", vr, want)
	}
	if got := nodes["n2"].votes; len(got) != 1 || got[0] != voteArgs {
		t.Errorf("n2 received votes %+v, want [%+v]", got, voteArgs)
	}

	appendArgs := raft.AppendEntriesArgs{
		Term: 3, LeaderID: "n1", PrevLogIndex: 1, PrevLogTerm: 1,
		Entries:      []raft.LogEntry{{Term: 3, Command: []byte("put x 1")}},
		LeaderCommit: 1,
	}
	ar, err := ep.AppendEntries(ctx, "n3", appendArgs)
	if err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if want := (raft.AppendEntriesReply{Term: 3, Success: true}); ar != want {
		t.Errorf("AppendEntries reply = %+v, want %+v", ar, want)
	}
	got := nodes["n3"].appends
	if len(got) != 1 || got[0].Term != 3 || got[0].LeaderID != "n1" || got[0].PrevLogIndex != 1 ||
		got[0].PrevLogTerm != 1 || got[0].LeaderCommit != 1 || len(got[0].Entries) != 1 ||
		got[0].Entries[0].Term != 3 || string(got[0].Entries[0].Command) != "put x 1" {
		t.Errorf("n3 received %+v, want one copy of %+v", got, appendArgs)
	}

	if n := nodes["n1"].calls(); n != 0 {
		t.Errorf("sender n1 handled %d RPCs, want 0", n)
	}
}

// TestPreVoteDelivery checks that PreVote reaches HandlePreVote, not
// HandleRequestVote, and that a cut stops it in the direction it is cut, as for
// the other RPCs.
func TestPreVoteDelivery(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	ep := net.Endpoint("n1")
	args := raft.PreVoteArgs{Term: 4, CandidateID: "n1", LastLogIndex: 2, LastLogTerm: 3}

	reply, err := ep.PreVote(context.Background(), "n2", args)
	if err != nil {
		t.Fatalf("PreVote: %v", err)
	}
	if want := (raft.PreVoteReply{Term: 3, VoteGranted: true}); reply != want {
		t.Errorf("PreVote reply = %+v, want %+v (n2's reply)", reply, want)
	}
	if got := nodes["n2"].preVotes; len(got) != 1 || got[0] != args {
		t.Errorf("n2 received pre-votes %+v, want [%+v]", got, args)
	}
	if got := nodes["n2"].votes; len(got) != 0 {
		t.Errorf("n2 received votes %+v for a pre-vote, want none", got)
	}

	net.CutLink("n1", "n3")
	if _, err := ep.PreVote(context.Background(), "n3", args); !errors.Is(err, ErrUnreachable) {
		t.Errorf("PreVote over a cut link: err = %v, want ErrUnreachable", err)
	}
	if got := nodes["n3"].preVotes; len(got) != 0 {
		t.Errorf("n3 received %+v over a cut link, want nothing", got)
	}
}

func TestUnknownPeerIsUnreachable(t *testing.T) {
	net, _ := newCluster(t, 1, 2)
	ep := net.Endpoint("n1")
	if _, err := ep.RequestVote(context.Background(), "n9", raft.RequestVoteArgs{}); !errors.Is(err, ErrUnreachable) {
		t.Errorf("RequestVote to unknown peer: err = %v, want ErrUnreachable", err)
	}
	if err := ping(net, "n1", "n9"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("AppendEntries to unknown peer: err = %v, want ErrUnreachable", err)
	}
}

// TestUnregisteredSenderGetsReply checks that only the receiver has to be
// registered: an endpoint with no handler (a test probing a node, or a
// node not yet registered) still gets its reply.
func TestUnregisteredSenderGetsReply(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	reply, err := net.Endpoint("probe").RequestVote(context.Background(), "n2", raft.RequestVoteArgs{Term: 4, CandidateID: "probe"})
	if err != nil {
		t.Fatalf("RequestVote from unregistered sender: %v", err)
	}
	if want := (raft.RequestVoteReply{Term: 4, VoteGranted: true}); reply != want {
		t.Errorf("reply = %+v, want %+v", reply, want)
	}
	if n := nodes["n2"].calls(); n != 1 {
		t.Errorf("n2 handled %d RPCs, want 1", n)
	}

	// Partitions still apply to it.
	net.Partition([]string{"probe"}, []string{"n2"})
	if err := ping(net, "probe", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("after partition: err = %v, want ErrUnreachable", err)
	}
}

func TestRegisterReplacesHandler(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	restarted := &recorder{id: "n2"}
	net.Register("n2", restarted)

	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if nodes["n2"].calls() != 0 || restarted.calls() != 1 {
		t.Errorf("old handler got %d calls, new handler %d; want 0 and 1", nodes["n2"].calls(), restarted.calls())
	}
}

// TestUnregisterMakesNodeUnreachable checks that a node whose handler is
// removed is unreachable from every other node, whatever the links are,
// that its own endpoint still sends (a stopped node's last RPCs, or a test
// probing from it), that unregistering twice or an unknown ID changes
// nothing, and that Register brings it back.
func TestUnregisterMakesNodeUnreachable(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	net.Unregister("n2")
	net.Unregister("n2")
	net.Unregister("n9")

	for _, from := range []string{"n1", "n3", "probe"} {
		if err := ping(net, from, "n2"); !errors.Is(err, ErrUnreachable) {
			t.Errorf("%s -> n2 after Unregister: err = %v, want ErrUnreachable", from, err)
		}
		if _, err := net.Endpoint(from).RequestVote(context.Background(), "n2", raft.RequestVoteArgs{Term: 1}); !errors.Is(err, ErrUnreachable) {
			t.Errorf("RequestVote %s -> n2 after Unregister: err = %v, want ErrUnreachable", from, err)
		}
	}
	if n := nodes["n2"].calls(); n != 0 {
		t.Errorf("n2 handled %d RPCs after Unregister, want 0", n)
	}
	// The others are not affected.
	if err := ping(net, "n1", "n3"); err != nil {
		t.Errorf("n1 -> n3: %v", err)
	}
	// An unregistered node can still send, and gets its reply.
	if err := ping(net, "n2", "n3"); err != nil {
		t.Errorf("n2 -> n3: %v", err)
	}

	back := &recorder{id: "n2"}
	net.Register("n2", back)
	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatalf("n1 -> n2 after Register: %v", err)
	}
	if back.calls() != 1 || nodes["n2"].calls() != 0 {
		t.Errorf("new handler got %d calls, old handler %d; want 1 and 0", back.calls(), nodes["n2"].calls())
	}
}

// TestUnregisterDuringRequest checks what Unregister's doc says about a
// request already in a handler: it finishes and its reply comes back, and
// only the requests after it find the node gone.
func TestUnregisterDuringRequest(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	nodes["n2"].onAppend = func() { net.Unregister("n2") }
	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatalf("request in the handler when n2 was unregistered: %v, want its reply", err)
	}
	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("request after Unregister: err = %v, want ErrUnreachable", err)
	}
	if n := len(nodes["n2"].appends); n != 1 {
		t.Errorf("n2 handled %d AppendEntries, want 1", n)
	}
}

// TestUnregisterKeepsCutsAndHeldCopies checks what Unregister leaves alone:
// a cut still applies after the node registers again, and a copy held for
// the node goes to its new handler, as it would to a restarted process.
func TestUnregisterKeepsCutsAndHeldCopies(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	net.SetDuplicateRate(1)
	sendNumbered(t, net, 1, 1) // the copy of term 1 is held for n1 -> n2
	net.SetDuplicateRate(0)
	net.CutLink("n3", "n2")

	net.Unregister("n2")
	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("n1 -> n2 while unregistered: err = %v, want ErrUnreachable", err)
	}
	back := &recorder{id: "n2"}
	net.Register("n2", back)

	if err := ping(net, "n3", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("n3 -> n2 after Register: err = %v, want the cut to still apply", err)
	}
	sendNumbered(t, net, 2, 2)
	if got, want := back.appendTerms(), []int{2, 1}; !slices.Equal(got, want) {
		t.Errorf("the new handler received requests %v, want %v: the held copy arrives behind the next request", got, want)
	}
	if got, want := nodes["n2"].appendTerms(), []int{1}; !slices.Equal(got, want) {
		t.Errorf("the old handler received requests %v, want %v", got, want)
	}
}

func TestPartitionAndHeal(t *testing.T) {
	net, _ := newCluster(t, 1, 5)
	// A minority {n1, n2} and a majority {n3, n4, n5}.
	minority, majority := []string{"n1", "n2"}, []string{"n3", "n4", "n5"}
	net.Partition(minority, majority)

	ids := append(append([]string(nil), minority...), majority...)
	side := map[string]int{"n1": 0, "n2": 0, "n3": 1, "n4": 1, "n5": 1}
	check := func(healed bool) {
		t.Helper()
		for _, from := range ids {
			for _, to := range ids {
				if from == to {
					continue
				}
				err := ping(net, from, to)
				if healed || side[from] == side[to] {
					if err != nil {
						t.Errorf("healed=%v: %s -> %s: err = %v, want delivered", healed, from, to, err)
					}
				} else if !errors.Is(err, ErrUnreachable) {
					t.Errorf("healed=%v: %s -> %s: err = %v, want ErrUnreachable", healed, from, to, err)
				}
			}
		}
	}

	check(false)
	net.Heal()
	check(true)
}

func TestPartitionsAccumulate(t *testing.T) {
	net, _ := newCluster(t, 1, 3)
	net.Partition([]string{"n1"}, []string{"n2"})
	net.Partition([]string{"n1"}, []string{"n3"})

	for _, to := range []string{"n2", "n3"} {
		if err := ping(net, "n1", to); !errors.Is(err, ErrUnreachable) {
			t.Errorf("n1 -> %s: err = %v, want ErrUnreachable", to, err)
		}
	}
	if err := ping(net, "n2", "n3"); err != nil {
		t.Errorf("n2 -> n3: err = %v, want delivered", err)
	}
}

// TestOverlappingPartitionKeepsSelfLinks checks that a node listed on both
// sides is cut from the other side but not from itself.
func TestOverlappingPartitionKeepsSelfLinks(t *testing.T) {
	net, _ := newCluster(t, 1, 3)
	net.Partition([]string{"n1", "n2"}, []string{"n2", "n3"})

	if err := ping(net, "n2", "n2"); err != nil {
		t.Errorf("n2 -> n2: err = %v, want delivered", err)
	}
	for _, l := range [][2]string{{"n1", "n2"}, {"n2", "n3"}, {"n1", "n3"}} {
		if err := ping(net, l[0], l[1]); !errors.Is(err, ErrUnreachable) {
			t.Errorf("%s -> %s: err = %v, want ErrUnreachable", l[0], l[1], err)
		}
	}
}

// A one-way cut n1 -> n2 stops n1's requests before n2 sees them, and stops
// n1's replies, so n2's requests are handled and then reported lost. No other
// link is touched.
func TestCutLinkIsOneWay(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	net.CutLink("n1", "n2")

	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("n1 -> n2 = %v, want ErrUnreachable", err)
	}
	if got := nodes["n2"].calls(); got != 0 {
		t.Errorf("n2 handled %d requests sent along the cut, want 0", got)
	}
	if err := ping(net, "n2", "n1"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("n2 -> n1 = %v, want ErrUnreachable for the lost reply", err)
	}
	if got := nodes["n1"].calls(); got != 1 {
		t.Errorf("n1 handled %d requests, want 1: only the reply is cut", got)
	}
	for _, p := range [][2]string{{"n1", "n3"}, {"n3", "n1"}, {"n2", "n3"}, {"n3", "n2"}} {
		if err := ping(net, p[0], p[1]); err != nil {
			t.Errorf("%s -> %s = %v, want nil", p[0], p[1], err)
		}
	}
}

// RestoreLink restores one direction only, however it was cut, and Heal
// restores them all.
func TestRestoreLinkAndHeal(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	// handled sends from -> to and reports whether the request arrived.
	handled := func(from, to string) bool {
		before := nodes[to].calls()
		_ = ping(net, from, to)
		return nodes[to].calls() > before
	}
	check := func(when string, there, back bool) {
		t.Helper()
		if got := handled("n1", "n2"); got != there {
			t.Errorf("%s: n1's request arrived = %v, want %v", when, got, there)
		}
		if got := handled("n2", "n1"); got != back {
			t.Errorf("%s: n2's request arrived = %v, want %v", when, got, back)
		}
	}

	net.CutLink("n1", "n2")
	net.CutLink("n2", "n1")
	check("both directions cut", false, false)
	net.RestoreLink("n2", "n1")
	check("n2 -> n1 restored", false, true)
	net.RestoreLink("n1", "n2")
	check("both restored", true, true)

	net.Partition([]string{"n1"}, []string{"n2"})
	net.RestoreLink("n1", "n2")
	check("one direction of a partition restored", true, false)

	net.Heal()
	net.CutLink("n1", "n2")
	net.Heal()
	check("healed", true, true)
	if err := ping(net, "n1", "n2"); err != nil {
		t.Errorf("after Heal, n1 -> n2 = %v, want nil", err)
	}
}

// A cut of the way back made while the receiver is handling a request loses
// the reply; a cut of the way there, which the request has already taken,
// does not.
func TestCutLinkWhileHandling(t *testing.T) {
	for _, tt := range []struct {
		name     string
		from, to string
		lost     bool
	}{
		{"way back", "n2", "n1", true},
		{"way there", "n1", "n2", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			net, nodes := newCluster(t, 1, 2)
			nodes["n2"].onAppend = func() { net.CutLink(tt.from, tt.to) }
			err := ping(net, "n1", "n2")
			if got := errors.Is(err, ErrUnreachable); got != tt.lost {
				t.Errorf("ping = %v, want reply lost = %v", err, tt.lost)
			}
			if got := nodes["n2"].calls(); got != 1 {
				t.Errorf("n2 handled %d requests, want 1", got)
			}
		})
	}
}

// TestPartitionedSenderHandlerNotCalled checks that a cut link stops the
// request itself, not only the reply.
func TestPartitionedSenderHandlerNotCalled(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.Partition([]string{"n1"}, []string{"n2"})
	_ = ping(net, "n1", "n2")
	if n := nodes["n2"].calls(); n != 0 {
		t.Errorf("n2 handled %d RPCs across a partition, want 0", n)
	}
}

// TestPartitionWhileHandling cuts the link while the receiver is handling
// the request: the receiver's side effects happen, but the reply is lost.
func TestPartitionWhileHandling(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	nodes["n2"].onAppend = func() { net.Partition([]string{"n1"}, []string{"n2"}) }

	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("err = %v, want ErrUnreachable for the reply", err)
	}
	if n := nodes["n2"].calls(); n != 1 {
		t.Errorf("n2 handled %d RPCs, want 1", n)
	}
}

// TestPartitionDuringDelay cuts the link while the request is in flight:
// it must not be delivered.
func TestPartitionDuringDelay(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetMaxDelay(time.Second)
	net.sleep = func(context.Context, time.Duration) error {
		net.Partition([]string{"n1"}, []string{"n2"})
		return nil
	}

	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Errorf("err = %v, want ErrUnreachable", err)
	}
	if n := nodes["n2"].calls(); n != 0 {
		t.Errorf("n2 handled %d RPCs, want 0", n)
	}
}

// TestAppendEntriesDeepCopies checks the raft.Transport requirement that
// the receiver never shares memory with the sender's args.
func TestAppendEntriesDeepCopies(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	entries := []raft.LogEntry{
		{Term: 1, Command: []byte("put a 1")},
		{Term: 2, Command: nil},
		{Term: 2, Command: []byte{}},
	}
	args := raft.AppendEntriesArgs{Term: 2, LeaderID: "n1", Entries: entries}
	if _, err := net.Endpoint("n1").AppendEntries(context.Background(), "n2", args); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	got := nodes["n2"].appends[0].Entries

	// Sender mutates its log after sending.
	entries[0].Term = 99
	entries[0].Command[0] = 'X'
	if got[0].Term != 1 || string(got[0].Command) != "put a 1" {
		t.Errorf("receiver saw sender's mutation: %+v", got[0])
	}

	// Receiver mutates what it received.
	got[0].Command[1] = 'Y'
	if string(entries[0].Command) != "Xut a 1" {
		t.Errorf("sender saw receiver's mutation: %q", entries[0].Command)
	}

	// nil and empty commands keep their shape.
	if got[1].Command != nil {
		t.Errorf("nil Command arrived as %#v, want nil", got[1].Command)
	}
	if got[2].Command == nil || len(got[2].Command) != 0 {
		t.Errorf("empty Command arrived as %#v, want non-nil empty", got[2].Command)
	}
}

func TestHeartbeatEntriesStayNil(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if e := nodes["n2"].appends[0].Entries; e != nil {
		t.Errorf("heartbeat Entries = %#v, want nil", e)
	}
}

func TestDropRateExtremes(t *testing.T) {
	tests := []struct {
		rate      float64
		wantErr   error
		wantCalls int
	}{
		{0, nil, 20},
		{1, ErrDropped, 0}, // every request is lost before delivery
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.rate), func(t *testing.T) {
			net, nodes := newCluster(t, 1, 2)
			net.SetDropRate(tt.rate)
			for i := 0; i < 20; i++ {
				if err := ping(net, "n1", "n2"); !errors.Is(err, tt.wantErr) {
					t.Fatalf("ping %d: err = %v, want %v", i, err, tt.wantErr)
				}
			}
			if n := nodes["n2"].calls(); n != tt.wantCalls {
				t.Errorf("n2 handled %d RPCs, want %d", n, tt.wantCalls)
			}
		})
	}
}

// outcome is what the sender and receiver saw for one RPC.
type outcome struct {
	handled bool // the receiver's handler ran
	err     error
}

// runLossy sends n sequential pings over a network with the given seed and
// a 50% drop rate and records each outcome.
func runLossy(t *testing.T, seed uint64, n int) []outcome {
	t.Helper()
	net, nodes := newCluster(t, seed, 2)
	net.SetDropRate(0.5)
	out := make([]outcome, n)
	for i := range out {
		before := nodes["n2"].calls()
		err := ping(net, "n1", "n2")
		if err != nil && !errors.Is(err, ErrDropped) {
			t.Fatalf("ping %d: unexpected error %v", i, err)
		}
		out[i] = outcome{handled: nodes["n2"].calls() > before, err: err}
	}
	return out
}

func sameOutcomes(a, b []outcome) bool {
	for i := range a {
		if a[i].handled != b[i].handled || (a[i].err == nil) != (b[i].err == nil) {
			return false
		}
	}
	return len(a) == len(b)
}

func TestDropsAreSeededAndLoseBothDirections(t *testing.T) {
	const n = 400
	first := runLossy(t, 42, n)

	if again := runLossy(t, 42, n); !sameOutcomes(first, again) {
		t.Error("same seed produced a different sequence of drops")
	}
	if other := runLossy(t, 43, n); sameOutcomes(first, other) {
		t.Error("different seeds produced the same sequence of drops")
	}

	var requestLost, replyLost, delivered int
	for _, o := range first {
		switch {
		case !o.handled:
			requestLost++
		case o.err != nil:
			replyLost++ // handled, but the caller saw ErrDropped
		default:
			delivered++
		}
	}
	// Each direction is lost with probability 0.5, so expect roughly
	// 1/2 lost requests, 1/4 lost replies and 1/4 round trips. The seed
	// is fixed, so these loose bounds only catch a broken drop model.
	if requestLost < n*2/5 || requestLost > n*3/5 {
		t.Errorf("lost requests = %d of %d, want about half", requestLost, n)
	}
	if replyLost < n/8 || replyLost > n*3/8 {
		t.Errorf("lost replies = %d of %d, want about a quarter", replyLost, n)
	}
	if delivered < n/8 || delivered > n*3/8 {
		t.Errorf("round trips = %d of %d, want about a quarter", delivered, n)
	}
}

// TestCancelledCallKeepsSequence checks that a call that fails on its
// context still draws its random values, so it does not shift the faults
// seen by the calls after it.
func TestCancelledCallKeepsSequence(t *testing.T) {
	const n, cancelAt = 100, 10
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	run := func(cancelOne bool) []bool {
		net, _ := newCluster(t, 9, 2)
		net.SetDropRate(0.5)
		ep := net.Endpoint("n1")
		dropped := make([]bool, n)
		for i := range dropped {
			ctx := context.Background()
			if cancelOne && i == cancelAt {
				ctx = cancelled
			}
			_, err := ep.AppendEntries(ctx, "n2", raft.AppendEntriesArgs{})
			dropped[i] = errors.Is(err, ErrDropped)
		}
		return dropped
	}

	want, got := run(false), run(true)
	for i := cancelAt + 1; i < n; i++ {
		if got[i] != want[i] {
			t.Fatalf("call %d: dropped = %v after a cancelled call, want %v as without it", i, got[i], want[i])
		}
	}
}

func TestDelayIsBoundedAndSeeded(t *testing.T) {
	const max = 10 * time.Millisecond
	delays := func(seed uint64) []time.Duration {
		net, _ := newCluster(t, seed, 2)
		net.SetMaxDelay(max)
		var got []time.Duration
		net.sleep = func(_ context.Context, d time.Duration) error {
			got = append(got, d)
			return nil
		}
		for i := 0; i < 50; i++ {
			if err := ping(net, "n1", "n2"); err != nil {
				t.Fatalf("ping: %v", err)
			}
		}
		return got
	}

	a, b := delays(7), delays(7)
	if len(a) == 0 {
		t.Fatal("no request was delayed")
	}
	distinct := map[time.Duration]bool{}
	for i, d := range a {
		if d < 0 || d > max {
			t.Errorf("delay %v outside [0, %v]", d, max)
		}
		if i >= len(b) || b[i] != d {
			t.Fatalf("same seed produced different delays: %v vs %v", a, b)
		}
		distinct[d] = true
	}
	if len(distinct) < 2 {
		t.Errorf("all %d delays were %v, want them drawn at random", len(a), a[0])
	}
}

// TestRealDelayDelivers uses the real sleep with a short delay: the request
// waits, then arrives.
func TestRealDelayDelivers(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetMaxDelay(time.Millisecond)
	for i := 0; i < 5; i++ {
		if err := ping(net, "n1", "n2"); err != nil {
			t.Fatalf("ping %d: %v", i, err)
		}
	}
	if n := nodes["n2"].calls(); n != 5 {
		t.Errorf("n2 handled %d RPCs, want 5", n)
	}
}

func TestNoDelayByDefault(t *testing.T) {
	net, _ := newCluster(t, 1, 2)
	net.sleep = func(context.Context, time.Duration) error {
		t.Fatal("request delayed with max delay 0")
		return nil
	}
	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatalf("ping: %v", err)
	}
}

func TestContextCancelledBeforeSend(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := net.Endpoint("n1").RequestVote(ctx, "n2", raft.RequestVoteArgs{}); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if n := nodes["n2"].calls(); n != 0 {
		t.Errorf("n2 handled %d RPCs, want 0", n)
	}
}

// TestContextExpiresDuringDelay uses the real sleep: a delay of up to an
// hour is cut short by the caller's deadline, and the request is never
// delivered.
func TestContextExpiresDuringDelay(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetMaxDelay(time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := net.Endpoint("n1").AppendEntries(ctx, "n2", raft.AppendEntriesArgs{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("call took %v, want it to return at the deadline", elapsed)
	}
	if n := nodes["n2"].calls(); n != 0 {
		t.Errorf("n2 handled %d RPCs, want 0", n)
	}
}

func TestSettersRejectInvalidValues(t *testing.T) {
	net := NewNetwork(1)
	tests := []struct {
		name string
		fn   func()
	}{
		{"negative drop rate", func() { net.SetDropRate(-0.1) }},
		{"drop rate above 1", func() { net.SetDropRate(1.5) }},
		{"NaN drop rate", func() { net.SetDropRate(nanFloat()) }},
		{"negative delay", func() { net.SetMaxDelay(-time.Millisecond) }},
		{"negative duplicate rate", func() { net.SetDuplicateRate(-0.1) }},
		{"duplicate rate above 1", func() { net.SetDuplicateRate(1.5) }},
		{"NaN duplicate rate", func() { net.SetDuplicateRate(nanFloat()) }},
		{"nil handler", func() { net.Register("n1", nil) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("did not panic")
				}
			}()
			tt.fn()
		})
	}
}

func nanFloat() float64 {
	zero := 0.0
	return zero / zero
}

// TestConcurrentUse exercises the network from many goroutines while the
// topology and fault settings change. Run with -race. Every call must
// either succeed or fail with a network fault, and once the churn stops
// and the network is healed, every link must work again.
func TestConcurrentUse(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	ids := []string{"n1", "n2", "n3"}
	errs := make(chan error, 6*2*200)
	var wg sync.WaitGroup
	net.SetDuplicateRate(0.5)
	for _, from := range ids {
		for _, to := range ids {
			if from == to {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				ep := net.Endpoint(from)
				for i := 0; i < 200; i++ {
					args := raft.AppendEntriesArgs{Term: i, Entries: []raft.LogEntry{{Term: i, Command: []byte("c")}}}
					_, err := ep.AppendEntries(context.Background(), to, args)
					errs <- err
					_, err = ep.RequestVote(context.Background(), to, raft.RequestVoteArgs{Term: i})
					errs <- err
				}
			}()
		}
	}
	for i := 0; i < 100; i++ {
		net.Partition([]string{"n1"}, []string{"n2", "n3"})
		net.SetDropRate(0.2)
		net.SetMaxDelay(time.Microsecond)
		net.Heal()
		net.SetDropRate(0)
		net.SetMaxDelay(0)
		net.SetDuplicateRate(float64(i%2) / 2)
		net.Register("n3", nodes["n3"])
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil && !errors.Is(err, ErrUnreachable) && !errors.Is(err, ErrDropped) {
			t.Errorf("unexpected error %v, want nil or a network fault", err)
		}
	}
	for _, from := range ids {
		for _, to := range ids {
			if from != to {
				if err := ping(net, from, to); err != nil {
					t.Errorf("after churn: %s -> %s: %v", from, to, err)
				}
			}
		}
	}
}

// TestInstallSnapshotDelivery checks that InstallSnapshot is delivered with a
// copy of the snapshot's data and is subject to the same faults as the other
// RPCs.
func TestInstallSnapshotDelivery(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	ep := net.Endpoint("n1")
	ctx := context.Background()
	data := []byte("state")
	args := raft.InstallSnapshotArgs{
		Term: 3, LeaderID: "n1",
		Snapshot: raft.Snapshot{LastIncludedIndex: 7, LastIncludedTerm: 2, Data: data},
	}

	reply, err := ep.InstallSnapshot(ctx, "n2", args)
	if err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if want := (raft.InstallSnapshotReply{Term: 3, Success: true}); reply != want {
		t.Errorf("reply = %+v, want %+v", reply, want)
	}
	data[0] = 'X'
	got := nodes["n2"].installs
	if len(got) != 1 || got[0].Term != 3 || got[0].LeaderID != "n1" || got[0].Snapshot.LastIncludedIndex != 7 ||
		got[0].Snapshot.LastIncludedTerm != 2 || string(got[0].Snapshot.Data) != "state" {
		t.Errorf("n2 received %+v, want one request with its own copy of %q", got, "state")
	}

	net.Partition([]string{"n1"}, []string{"n3"})
	if _, err := ep.InstallSnapshot(ctx, "n3", args); !errors.Is(err, ErrUnreachable) {
		t.Errorf("across a partition: err = %v, want ErrUnreachable", err)
	}
	net.Heal()
	net.SetDropRate(1)
	if _, err := ep.InstallSnapshot(ctx, "n3", args); !errors.Is(err, ErrDropped) {
		t.Errorf("on a lossy link: err = %v, want ErrDropped", err)
	}
	if n := nodes["n3"].calls(); n != 0 {
		t.Errorf("n3 handled %d RPCs, want 0", n)
	}
}

// appendTerms returns the terms of the AppendEntries r has been given, in
// order. The duplication tests number their requests with Term.
func (r *recorder) appendTerms() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	var terms []int
	for _, a := range r.appends {
		terms = append(terms, a.Term)
	}
	return terms
}

// sendNumbered sends AppendEntries with terms from, from+1, ..., to from n1
// to n2, and checks that each call returns the reply to its own request.
func sendNumbered(t *testing.T, net *Network, from, to int) {
	t.Helper()
	for i := from; i <= to; i++ {
		reply, err := net.Endpoint("n1").AppendEntries(context.Background(), "n2", raft.AppendEntriesArgs{Term: i})
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if reply.Term != i {
			t.Errorf("request %d got the reply to request %d", i, reply.Term)
		}
	}
}

// TestDuplicateRateExtremes checks that rate 0, the default, never delivers
// a request twice, and that rate 1 delivers every one twice, the second time
// right after the next request.
func TestDuplicateRateExtremes(t *testing.T) {
	for _, tt := range []struct {
		name string
		set  func(*Network)
		want []int
	}{
		{"default", func(*Network) {}, []int{1, 2, 3, 4}},
		{"rate 0", func(n *Network) { n.SetDuplicateRate(0) }, []int{1, 2, 3, 4}},
		// The copy of the last request is still held.
		{"rate 1", func(n *Network) { n.SetDuplicateRate(1) }, []int{1, 2, 1, 3, 2, 4, 3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			net, nodes := newCluster(t, 1, 2)
			tt.set(net)
			sendNumbered(t, net, 1, 4)
			if got := nodes["n2"].appendTerms(); !slices.Equal(got, tt.want) {
				t.Errorf("n2 received requests %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDuplicatesAreSeeded(t *testing.T) {
	const n = 200
	run := func(seed uint64) []int {
		net, nodes := newCluster(t, seed, 2)
		net.SetDuplicateRate(0.5)
		sendNumbered(t, net, 1, n)
		return nodes["n2"].appendTerms()
	}

	first := run(42)
	if again := run(42); !slices.Equal(first, again) {
		t.Errorf("same seed delivered different sequences:\n%v\n%v", first, again)
	}
	if other := run(43); slices.Equal(first, other) {
		t.Errorf("seeds 42 and 43 delivered the same sequence: %v", first)
	}
	if second := len(first) - n; second < n/4 || second > 3*n/4 {
		t.Errorf("%d of %d requests delivered twice at rate 0.5", second, n)
	}
}

// TestDuplicateDirectionsAreSeparate checks that a held copy is released only
// by a request from the same sender to the same receiver.
func TestDuplicateDirectionsAreSeparate(t *testing.T) {
	net, nodes := newCluster(t, 1, 3)
	net.SetDuplicateRate(1)
	sendNumbered(t, net, 2, 2)
	net.SetDuplicateRate(0)
	// ping sends term 1. Only the first of these reaches n2.
	for _, other := range []struct{ from, to string }{{"n3", "n2"}, {"n2", "n1"}, {"n1", "n3"}} {
		if err := ping(net, other.from, other.to); err != nil {
			t.Fatal(err)
		}
	}
	sendNumbered(t, net, 3, 3)
	// n2 gets the copy of request 2 behind request 3, not behind n3's ping.
	if got, want := nodes["n2"].appendTerms(), []int{2, 1, 3, 2}; !slices.Equal(got, want) {
		t.Errorf("n2 received requests %v, want %v", got, want)
	}
}

// TestDuplicateHeldThroughFaults checks that a copy waits while nothing
// reaches its receiver, whether the link is cut or requests are lost, and
// then goes to whatever handler is registered. A request that does not arrive
// is not duplicated either, so it does not take the held copy's place.
func TestDuplicateHeldThroughFaults(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetDuplicateRate(1)
	sendNumbered(t, net, 1, 1)
	send := func(term int) error {
		_, err := net.Endpoint("n1").AppendEntries(context.Background(), "n2", raft.AppendEntriesArgs{Term: term})
		return err
	}

	net.Partition([]string{"n1"}, []string{"n2"})
	if err := send(8); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("across a partition: err = %v, want ErrUnreachable", err)
	}
	net.Heal()
	net.SetDropRate(1)
	if err := send(9); !errors.Is(err, ErrDropped) {
		t.Fatalf("on a lossy link: err = %v, want ErrDropped", err)
	}
	net.SetDropRate(0)
	net.SetDuplicateRate(0)
	restarted := &recorder{id: "n2"}
	net.Register("n2", restarted)

	sendNumbered(t, net, 2, 2)
	if got, want := restarted.appendTerms(), []int{2, 1}; !slices.Equal(got, want) {
		t.Errorf("the new handler received requests %v, want %v", got, want)
	}
	if got, want := nodes["n2"].appendTerms(), []int{1}; !slices.Equal(got, want) {
		t.Errorf("the old handler received requests %v, want %v", got, want)
	}
}

// TestDuplicateAfterLostReply checks that losing a reply does not affect the
// second delivery: the request reached the receiver, so it is duplicated.
func TestDuplicateAfterLostReply(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetDuplicateRate(1)
	nodes["n2"].onAppend = func() { net.Partition([]string{"n1"}, []string{"n2"}) }
	if err := ping(net, "n1", "n2"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("partitioned while handling: err = %v, want ErrUnreachable", err)
	}
	nodes["n2"].onAppend = nil
	net.Heal()
	net.SetDuplicateRate(0)
	sendNumbered(t, net, 2, 2)
	if got, want := nodes["n2"].appendTerms(), []int{1, 2, 1}; !slices.Equal(got, want) {
		t.Errorf("n2 received requests %v, want %v", got, want)
	}
}

// TestDuplicateEveryRPC checks that all three RPCs are duplicated, that a
// request of one kind releases the copy of another, and that the two
// deliveries of a request share no bytes with each other or the sender.
func TestDuplicateEveryRPC(t *testing.T) {
	net, nodes := newCluster(t, 1, 2)
	net.SetDuplicateRate(1)
	ep := net.Endpoint("n1")
	ctx := context.Background()
	n2 := nodes["n2"]

	command, data := []byte("cmd"), []byte("state")
	if _, err := ep.AppendEntries(ctx, "n2", raft.AppendEntriesArgs{Term: 1, Entries: []raft.LogEntry{{Term: 1, Command: command}}}); err != nil {
		t.Fatal(err)
	}
	// Neither the sender nor the receiver of the first delivery can reach
	// into the second.
	command[0] = 'X'
	n2.appends[0].Entries[0].Command[1] = 'X'
	if _, err := ep.InstallSnapshot(ctx, "n2", raft.InstallSnapshotArgs{Term: 2, Snapshot: raft.Snapshot{Data: data}}); err != nil {
		t.Fatal(err)
	}
	if len(n2.appends) != 2 || string(n2.appends[1].Entries[0].Command) != "cmd" {
		t.Fatalf("n2 received AppendEntries %+v, want a second copy with command %q", n2.appends, "cmd")
	}

	data[0] = 'X'
	n2.installs[0].Snapshot.Data[1] = 'X'
	vote := raft.RequestVoteArgs{Term: 3, CandidateID: "n1"}
	if _, err := ep.RequestVote(ctx, "n2", vote); err != nil {
		t.Fatal(err)
	}
	if len(n2.installs) != 2 || string(n2.installs[1].Snapshot.Data) != "state" {
		t.Fatalf("n2 received InstallSnapshot %+v, want a second copy with data %q", n2.installs, "state")
	}

	if err := ping(net, "n1", "n2"); err != nil {
		t.Fatal(err)
	}
	if want := []raft.RequestVoteArgs{vote, vote}; !slices.Equal(n2.votes, want) {
		t.Errorf("n2 received votes %+v, want %+v", n2.votes, want)
	}
}
