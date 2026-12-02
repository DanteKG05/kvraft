package main

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
	"github.com/DanteKG05/kvraft/internal/transport"
)

// Integration tests of the whole write path (#8): HTTP server, Raft node
// and store on each of three nodes that talk over the in-memory network.
// Elections and heartbeats run on one fake clock that the test advances;
// the HTTP requests and the apply loops run in real time, so the test
// waits for them by polling, with a deadline that only a hang reaches.

// httpCluster is a started 3-node cluster with a server on each node.
type httpCluster struct {
	t      *testing.T
	clock  *fakeclock.Clock
	net    *transport.Network
	ids    []string
	nodes  map[string]*raft.Node
	stores map[string]*store.Store
	urls   map[string]string
}

// startHTTPCluster starts nodes n1..n3, each with a store and an HTTP
// server, and waits until one of them is the leader and the others know
// it. Writes wait writeTimeout for their command to be applied.
func startHTTPCluster(t *testing.T, seed uint64, writeTimeout time.Duration) *httpCluster {
	t.Helper()
	c := &httpCluster{
		t:      t,
		clock:  fakeclock.New(time.Unix(1_000_000, 0)),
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
		n, err := raft.NewNode(raft.Config{
			ID:           id,
			Peers:        peers,
			Transport:    c.net.Endpoint(id),
			StateMachine: c.stores[id],
			Persister:    &raft.MemoryPersister{},
			Clock:        c.clock,
			Logger:       logger,
			Rand:         rand.New(rand.NewPCG(seed+uint64(i), 0)),
		})
		if err != nil {
			t.Fatal(err)
		}
		c.net.Register(id, n)
		c.nodes[id] = n
		a := &api{store: c.stores[id], node: n, addrs: c.urls, writeTimeout: writeTimeout}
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
			for _, id := range c.ids {
				if got := c.stores[id].LastApplied(); got != commit {
					t.Errorf("%s: LastApplied = %d, want the leader's CommitIndex %d", id, got, commit)
				}
				if code, body := do(t, cl, "GET", c.urls[id]+"/kv/b", ""); code != http.StatusOK || body != "2" {
					t.Errorf("%s: GET b = %d %q, want 200 \"2\"", id, code, body)
				}
				if code, _ := do(t, cl, "GET", c.urls[id]+"/kv/a", ""); code != http.StatusNotFound {
					t.Errorf("%s: GET a = %d, want 404 (deleted)", id, code)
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

	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, _ := http.NewRequest("PUT", c.urls[follower]+"/kv/k", strings.NewReader("v"))
	resp, err := noRedirect.Do(req)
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
	if code, _ := do(t, http.DefaultClient, "GET", c.urls[l]+"/kv/k", ""); code != http.StatusNotFound {
		t.Errorf("GET after the failed PUT: status %d, want 404", code)
	}
	// Only the no-op of the leader's term (D018) can have been applied.
	if got := c.stores[l].LastApplied(); got > 1 {
		t.Errorf("LastApplied = %d, want at most 1: the write was not committed", got)
	}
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
