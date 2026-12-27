package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Integration tests of the whole request path, writes (#8) and reads (#40):
// HTTP server, Raft node and store on each of three nodes that talk over
// the in-memory network. Elections and heartbeats run on one fake clock that
// the test advances; the HTTP requests and the apply loops run in real time,
// so the test waits for them by polling, with a deadline that only a hang
// reaches.

// httpCluster is a started 3-node cluster with a server on each node.
type httpCluster struct {
	t     *testing.T
	clock *fakeclock.Clock
	// clocks are the nodes' views of clock; stallLeader freezes one.
	clocks map[string]*fakeclock.Stallable
	net    *transport.Network
	ids    []string
	nodes  map[string]*raft.Node
	stores map[string]*store.Store
	urls   map[string]string
}

// startHTTPCluster starts nodes n1..n3, each with a store and an HTTP
// server, and waits until one of them is the leader and the others know
// it. Requests wait commitTimeout for their log entry to be applied.
func startHTTPCluster(t *testing.T, seed uint64, commitTimeout time.Duration) *httpCluster {
	t.Helper()
	c := &httpCluster{
		t:      t,
		clock:  fakeclock.New(time.Unix(1_000_000, 0)),
		clocks: make(map[string]*fakeclock.Stallable),
		net:    transport.NewNetwork(seed),
		ids:    []string{"n1", "n2", "n3"},
		nodes:  make(map[string]*raft.Node),
		stores: make(map[string]*store.Store),
		urls:   make(map[string]string),
	}
	// The servers are created first, unstarted, so every handler can be
	// given the address of every server.
	servers := make(map[string]*httptest.Server)
	for _, id := range c.ids {
		servers[id] = httptest.NewUnstartedServer(nil)
		c.urls[id] = "http://" + servers[id].Listener.Addr().String()
	}
	logger := slog.New(slog.DiscardHandler)
	for i, id := range c.ids {
		var peers []string
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		c.stores[id] = store.NewWithLogger(logger.With("node", id))
		c.clocks[id] = fakeclock.NewStallable(c.clock)
		n, err := raft.NewNode(raft.Config{
			ID:           id,
			Peers:        peers,
			Transport:    c.net.Endpoint(id),
			StateMachine: c.stores[id],
			Persister:    &raft.MemoryPersister{},
			Clock:        c.clocks[id],
			Logger:       logger,
			Rand:         rand.New(rand.NewPCG(seed+uint64(i), 0)),
		})
		if err != nil {
			t.Fatal(err)
		}
		c.net.Register(id, n)
		c.nodes[id] = n
		a := &api{store: c.stores[id], node: n, addrs: c.urls, commitTimeout: commitTimeout}
		servers[id].Config.Handler = a.routes()
	}
	for _, id := range c.ids {
		c.nodes[id].Start()
		servers[id].Start()
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			servers[id].Close() // waits for requests in progress
		}
		for _, id := range c.ids {
			c.nodes[id].Stop()
		}
	})

	// The first timer to fire is one node's election timeout; the others'
	// timers are later, and its RequestVotes reset them.
	c.clock.AdvanceToNext()
	c.eventually("a leader that every node knows", nil, func() bool {
		l := c.leader()
		if l == "" {
			return false
		}
		for _, id := range c.ids {
			if c.nodes[id].Status().LeaderID != l {
				return false
			}
		}
		return true
	})
	return c
}

// eventually polls cond every few milliseconds until it holds, calling
// tick (if not nil) before each poll after the first, and fails the test
// after 10 seconds.
func (c *httpCluster) eventually(what string, tick func(), cond func() bool) {
	c.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
		if tick != nil {
			tick()
		}
		time.Sleep(2 * time.Millisecond) // only the poll interval
	}
}

// waitFor waits until wg is done, calling tick (if not nil) while it waits,
// and fails the test after the same 10 seconds as eventually.
func (c *httpCluster) waitFor(what string, tick func(), wg *sync.WaitGroup) {
	c.t.Helper()
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	c.eventually(what, tick, func() bool {
		select {
		case <-finished:
			return true
		default:
			return false
		}
	})
}

// leader returns the ID of the node that is leader, or "" if none is.
func (c *httpCluster) leader() string {
	for _, id := range c.ids {
		if c.nodes[id].Status().Role == raft.Leader {
			return id
		}
	}
	return ""
}

// converge fires heartbeats until every node's store has applied
// everything the leader has committed, and returns that index.
func (c *httpCluster) converge() int {
	c.t.Helper()
	want := c.nodes[c.leader()].Status().CommitIndex
	c.eventually(fmt.Sprintf("every store to reach LastApplied %d", want),
		func() { c.clock.AdvanceToNext() },
		func() bool {
			for _, id := range c.ids {
				if c.stores[id].LastApplied() < want {
					return false
				}
			}
			return true
		})
	return want
}

// TestClusterWritesReplicate sends writes to the leader and checks they
// are visible on all three nodes once committed, and that every store has
// applied exactly the leader's commitIndex (D013).
func TestClusterWritesReplicate(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := startHTTPCluster(t, seed, 10*time.Second)
			l := c.leader()
			cl := http.DefaultClient

			if code, _ := do(t, cl, "PUT", c.urls[l]+"/kv/a", "1"); code != http.StatusNoContent {
				t.Fatalf("PUT a: status %d, want 204", code)
			}
			if code, _ := do(t, cl, "PUT", c.urls[l]+"/kv/b", "2"); code != http.StatusNoContent {
				t.Fatalf("PUT b: status %d, want 204", code)
			}
			if code, _ := do(t, cl, "DELETE", c.urls[l]+"/kv/a", ""); code != http.StatusNoContent {
				t.Fatalf("DELETE a: status %d, want 204", code)
			}
			// The leader has applied the three writes, after its no-op at
			// index 1 (D018), before it answered.
			if got := c.stores[l].LastApplied(); got != 4 {
				t.Errorf("leader LastApplied = %d, want 4", got)
			}

			commit := c.converge()
			if commit != 4 {
				t.Fatalf("leader CommitIndex = %d, want 4", commit)
			}
			// Each store is read directly: a GET on a follower is redirected
			// and would only show the leader's.
			for _, id := range c.ids {
				if got := c.stores[id].LastApplied(); got != commit {
					t.Errorf("%s: LastApplied = %d, want the leader's CommitIndex %d", id, got, commit)
				}
				if v, err := c.stores[id].Get("b"); err != nil || v != "2" {
					t.Errorf("%s: Get(b) = (%q, %v), want \"2\"", id, v, err)
				}
				if v, err := c.stores[id].Get("a"); !errors.Is(err, store.ErrNotFound) {
					t.Errorf("%s: Get(a) = (%q, %v), want ErrNotFound (deleted)", id, v, err)
				}
			}
		})
	}
}

// TestClusterFollowerRedirectsWrites sends a write to a follower: the
// follower answers 307 with the leader's address, and a client that
// follows it, method and body included, gets the write committed.
func TestClusterFollowerRedirectsWrites(t *testing.T) {
	c := startHTTPCluster(t, 1, 10*time.Second)
	l := c.leader()
	follower := otherNode(c.ids, l)

	req, _ := http.NewRequest("PUT", c.urls[follower]+"/kv/k", strings.NewReader("v"))
	resp, err := noRedirectClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != c.urls[l]+"/kv/k" {
		t.Fatalf("PUT to follower %s: status %d, Location %q; want 307 to %s",
			follower, resp.StatusCode, resp.Header.Get("Location"), c.urls[l]+"/kv/k")
	}
	// At most the leader's no-op (D018), which may or may not be applied yet.
	if got := c.stores[l].LastApplied(); got > 1 {
		t.Fatalf("the redirected write changed the leader: LastApplied = %d", got)
	}
	if _, err := c.stores[l].Get("k"); err == nil {
		t.Fatal("the redirected write reached the leader's store")
	}

	if code, _ := do(t, http.DefaultClient, "PUT", c.urls[follower]+"/kv/k", "v"); code != http.StatusNoContent {
		t.Fatalf("PUT to follower, following the redirect: status %d, want 204", code)
	}
	c.converge()
	for _, id := range c.ids {
		if v, err := c.stores[id].Get("k"); err != nil || v != "v" {
			t.Errorf("%s: Get(k) = (%q, %v), want v", id, v, err)
		}
	}
}

// TestClusterWriteWithoutMajority cuts the leader off from both followers.
// It still accepts the write but cannot commit it, so the client gets a
// 504 and the value is not applied anywhere it can be read.
func TestClusterWriteWithoutMajority(t *testing.T) {
	c := startHTTPCluster(t, 1, 50*time.Millisecond)
	l := c.leader()
	c.net.Partition([]string{l}, otherIDs(c.ids, l))

	if code, _ := do(t, http.DefaultClient, "PUT", c.urls[l]+"/kv/k", "v"); code != http.StatusGatewayTimeout {
		t.Errorf("PUT without a majority: status %d, want 504", code)
	}
	if v, err := c.stores[l].Get("k"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("Get(k) after the failed PUT = (%q, %v), want ErrNotFound", v, err)
	}
	// Only the no-op of the leader's term (D018) can have been applied.
	if got := c.stores[l].LastApplied(); got > 1 {
		t.Errorf("LastApplied = %d, want at most 1: the write was not committed", got)
	}
}

// TestClusterFollowerRedirectsReads sends a read to a follower: the
// follower answers 307 with the leader's address rather than from its own
// store, and a client that follows it gets the value.
func TestClusterFollowerRedirectsReads(t *testing.T) {
	c := startHTTPCluster(t, 1, 10*time.Second)
	l := c.leader()
	follower := otherNode(c.ids, l)
	if code, _ := do(t, http.DefaultClient, "PUT", c.urls[l]+"/kv/k", "v"); code != http.StatusNoContent {
		t.Fatalf("PUT: status %d, want 204", code)
	}

	resp, err := noRedirectClient().Get(c.urls[follower] + "/kv/k")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || resp.Header.Get("Location") != c.urls[l]+"/kv/k" {
		t.Fatalf("GET on follower %s: status %d, Location %q; want 307 to %s",
			follower, resp.StatusCode, resp.Header.Get("Location"), c.urls[l]+"/kv/k")
	}
	if code, body := do(t, http.DefaultClient, "GET", c.urls[follower]+"/kv/k", ""); code != http.StatusOK || body != "v" {
		t.Errorf("GET on a follower, following the redirect = %d %q, want 200 \"v\"", code, body)
	}
}

// deposeLeader writes k=old, cuts the leader off and stalls it, waits for the
// other two nodes to elect a new one and writes k=new through it. It returns
// the old leader, which still calls itself leader and still has k=old in its
// store. It is stalled, as a paused process would be, because a leader that
// ran would step down after an election timeout without replies (D041) and
// would no longer be the deposed leader that does not know it.
func (c *httpCluster) deposeLeader() (old, next string) {
	c.t.Helper()
	old = c.leader()
	if code, _ := do(c.t, http.DefaultClient, "PUT", c.urls[old]+"/kv/k", "old"); code != http.StatusNoContent {
		c.t.Fatalf("PUT old: status %d, want 204", code)
	}
	rest := otherIDs(c.ids, old)
	c.clocks[old].Stall()
	c.net.Partition([]string{old}, rest)
	c.eventually("a new leader among the majority", func() { c.clock.AdvanceToNext() }, func() bool {
		for _, id := range rest {
			if c.nodes[id].Status().Role == raft.Leader {
				next = id
				return true
			}
		}
		return false
	})
	if code, _ := do(c.t, http.DefaultClient, "PUT", c.urls[next]+"/kv/k", "new"); code != http.StatusNoContent {
		c.t.Fatalf("PUT new through %s: status %d, want 204", next, code)
	}
	if st := c.nodes[old].Status(); st.Role != raft.Leader {
		c.t.Fatalf("the cut-off node is %v, want it to still call itself leader", st.Role)
	}
	if v, err := c.stores[old].Get("k"); err != nil || v != "old" {
		c.t.Fatalf("%s: Get(k) = (%q, %v), want the stale \"old\"", old, v, err)
	}
	return old, next
}

// TestClusterReadOnDeposedLeader checks that a leader that has been
// replaced without knowing it does not serve its stale value: while it is
// cut off the read times out with a 504, and the new leader serves the
// current value.
func TestClusterReadOnDeposedLeader(t *testing.T) {
	c := startHTTPCluster(t, 1, time.Second)
	old, next := c.deposeLeader()

	code, body := do(t, noRedirectClient(), "GET", c.urls[old]+"/kv/k", "")
	if code != http.StatusGatewayTimeout || strings.Contains(body, "old") {
		t.Errorf("GET on the deposed leader = %d %q, want 504 without the stale value", code, body)
	}
	if code, body := do(t, http.DefaultClient, "GET", c.urls[next]+"/kv/k", ""); code != http.StatusOK || body != "new" {
		t.Errorf("GET on the new leader = %d %q, want 200 \"new\"", code, body)
	}
}

// TestClusterReadPendingWhenPartitionHeals reads from a deposed leader and
// heals the partition while the request waits: the new leader's entry takes
// the barrier's place and the client gets a 503.
func TestClusterReadPendingWhenPartitionHeals(t *testing.T) {
	c := startHTTPCluster(t, 1, 10*time.Second)
	old, _ := c.deposeLeader()

	type result struct {
		code int
		body string
		err  error
	}
	done := make(chan result, 1)
	before := c.nodes[old].Status().LastLogIndex
	url := c.urls[old] + "/kv/k"
	go func() {
		resp, err := noRedirectClient().Get(url)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		done <- result{resp.StatusCode, string(b), err}
	}()
	// The barrier must be in the old leader's log before it hears of the new
	// term, or the read would be redirected instead.
	c.eventually("the read's barrier in the old leader's log", nil, func() bool {
		return c.nodes[old].Status().LastLogIndex > before
	})
	c.net.Heal()

	var got result
	c.eventually("the read to end", func() { c.clock.AdvanceToNext() }, func() bool {
		select {
		case got = <-done:
			return true
		default:
			return false
		}
	})
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.code != http.StatusServiceUnavailable || strings.Contains(got.body, "old") {
		t.Errorf("GET on the deposed leader = %d %q, want 503 without the stale value", got.code, got.body)
	}
}

// TestClusterRetriedWriteAppliedOnce is the case D020 describes, through the
// whole stack: client a writes x=1, client b writes x=2, and a retries its
// write because it did not see the answer. With request IDs the retry is
// answered 204 and changes nothing, whether it goes to the leader, to a
// follower that redirects it, or to the leader of a later term; without them
// it is a new command and puts x back to 1.
func TestClusterRetriedWriteAppliedOnce(t *testing.T) {
	c := startHTTPCluster(t, 1, 10*time.Second)
	l := c.leader()
	cl := http.DefaultClient
	idsOf := func(client string) []string { return []string{clientIDHeader, client, requestIDHeader, "1"} }
	put := func(url, key, value, client string) {
		t.Helper()
		var h []string
		if client != "" {
			h = idsOf(client)
		}
		if code, _ := doWith(t, cl, "PUT", url+"/kv/"+key, value, h...); code != http.StatusNoContent {
			t.Fatalf("PUT %s=%s (client %q): status %d, want 204", key, value, client, code)
		}
	}

	// Without IDs, for contrast: the retry undoes b's write.
	put(c.urls[l], "y", "1", "")
	put(c.urls[l], "y", "2", "")
	put(c.urls[l], "y", "1", "")
	if v, _ := c.stores[l].Get("y"); v != "1" {
		t.Fatalf("without IDs: y = %q, want \"1\": the control no longer shows the problem", v)
	}

	put(c.urls[l], "x", "1", "a")
	put(c.urls[l], "x", "2", "b")
	put(c.urls[l], "x", "1", "a") // a retry to the leader
	if v, _ := c.stores[l].Get("x"); v != "2" {
		t.Fatalf("after the retry to the leader: x = %q, want \"2\"", v)
	}
	follower := otherNode(c.ids, l)
	put(c.urls[follower], "x", "1", "a") // a retry to a follower, which redirects it with its headers
	if v, _ := c.stores[l].Get("x"); v != "2" {
		t.Fatalf("after the retry through a follower: x = %q, want \"2\"", v)
	}
	want := c.converge()
	for _, id := range c.ids {
		if v, _ := c.stores[id].Get("x"); v != "2" {
			t.Errorf("%s: x = %q, want \"2\"", id, v)
		}
		// Every retry took a log index: the store skipped it, not Raft.
		if got := c.stores[id].LastApplied(); got != want {
			t.Errorf("%s: LastApplied = %d, want %d", id, got, want)
		}
	}

	// A new leader rebuilt its session table from the log, so it skips the
	// retry too.
	rest := otherIDs(c.ids, l)
	c.net.Partition([]string{l}, rest)
	var next string
	c.eventually("a new leader among the majority", func() { c.clock.AdvanceToNext() }, func() bool {
		for _, id := range rest {
			if c.nodes[id].Status().Role == raft.Leader {
				next = id
				return true
			}
		}
		return false
	})
	// The old leader is still partitioned, so only the new leader can answer.
	put(c.urls[next], "x", "1", "a")
	for _, id := range rest {
		id := id
		c.eventually(id+" to apply the retry", func() { c.clock.AdvanceToNext() }, func() bool {
			return c.stores[id].LastApplied() >= c.nodes[next].Status().CommitIndex
		})
		if v, _ := c.stores[id].Get("x"); v != "2" {
			t.Errorf("%s after the retry to the new leader %s: x = %q, want \"2\"", id, next, v)
		}
	}
	// A request of a client the new leader has never heard of still applies.
	put(c.urls[next], "x", "3", "c")
	if v, _ := c.stores[next].Get("x"); v != "3" {
		t.Errorf("x = %q after client c's first write, want \"3\"", v)
	}
}

// noRedirectClient returns a client that reports a redirect instead of
// following it.
func noRedirectClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// otherNode returns an ID in ids other than id.
func otherNode(ids []string, id string) string {
	return otherIDs(ids, id)[0]
}

// otherIDs returns ids without id.
func otherIDs(ids []string, id string) []string {
	var out []string
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}
