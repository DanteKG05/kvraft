package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/linearize"
	"github.com/DanteKG05/kvraft/internal/raft"
)

// What a client of the HTTP API can observe, judged by internal/linearize
// (#127, DECISIONS.md D038). The fault schedules of internal/raft feed the
// same checker (D037) but call Propose and ReadBarrier themselves, so the
// handlers (redirects, the 503 and 504 answers) are in none of their histories.

const (
	// historySeeds is how many clusters, each with its own election timeouts
	// and client choices, the test runs.
	historySeeds = 3
	// historyClients concurrent clients, each with one request outstanding
	// (D020), play historyStages stages of historyOpsPerStage requests.
	historyClients     = 3
	historyStages      = 3
	historyOpsPerStage = 4
	// historyCommitTimeout is how long a handler waits for its entry. It is
	// short because requests that reach a node that cannot commit wait for all
	// of it; a request that waits it out on a healthy path is only a write of
	// unknown outcome in the history, which the check allows.
	historyCommitTimeout = 150 * time.Millisecond
)

// historyKeys are the keys the clients use; two more, "p" and "q", belong to
// the probes of the test itself.
var historyKeys = []string{"k0", "k1", "k2"}

// historyRecorder sends requests to the cluster and records each as one
// linearize.Op, from the moment it is sent to the moment the final answer,
// after any redirects, has been read.
type historyRecorder struct {
	t      *testing.T
	client *http.Client
	ticks  atomic.Int64 // the clock of Call and Return: one tick per call or return

	mu       sync.Mutex
	ops      []linearize.Op
	acked    int // client writes answered 204
	served   int // client reads answered 200 or 404
	unknown  int // writes recorded with NoReturn
	omitted  int // requests left out of the history
	statuses map[int]int
}

func newHistoryRecorder(t *testing.T) *historyRecorder {
	tr := &http.Transport{DisableKeepAlives: true}
	t.Cleanup(tr.CloseIdleConnections)
	// The default policy: follow up to ten 307s, repeating method and body.
	return &historyRecorder{t: t, client: &http.Client{Transport: tr}, statuses: make(map[int]int)}
}

// request sends one operation to the node at base and records it. It returns
// the status of the final response, or 0 if the client got none.
//
// What goes into the history follows what each answer means (handlers in
// main.go, D014, D021):
//   - a write answered 204 returned; one answered 504 (or one whose answer
//     never arrived) may or may not have been applied, so it has no return;
//   - a write answered 503 either was never proposed or was replaced in the
//     log before it committed, so it certainly had no effect and is left out;
//   - a read answered 200 or 404 returned with what it read; a read answered
//     503 or 504 read nothing and constrains nothing, so it is left out.
//
// Anything else is a failure of the test: the clients send nothing the
// handlers refuse.
func (h *historyRecorder) request(client string, kind linearize.Kind, base, key, value string) int {
	var method string
	var body io.Reader
	switch kind {
	case linearize.Put:
		method, body = http.MethodPut, strings.NewReader(value)
	case linearize.Delete:
		method = http.MethodDelete
	case linearize.Get:
		method = http.MethodGet
	}
	req, err := http.NewRequest(method, base+"/kv/"+key, body)
	if err != nil {
		h.t.Errorf("building the request: %v", err)
		return 0
	}
	op := linearize.Op{Client: client, Key: key, Kind: kind, Call: h.ticks.Add(1)}
	if kind == linearize.Put {
		op.Input = value
	}
	var code int
	var out string
	resp, err := h.client.Do(req)
	if err == nil {
		var b []byte
		b, err = io.ReadAll(resp.Body)
		resp.Body.Close()
		code, out = resp.StatusCode, string(b)
	}
	op.Return = h.ticks.Add(1)

	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil {
		code = 0
	}
	h.statuses[code]++
	isClient := strings.HasPrefix(client, "c")
	write := kind != linearize.Get
	switch {
	case err != nil:
		// No answer is not an answer: the request may have reached a leader.
		h.t.Logf("%s %v %s: %v", client, kind, key, err)
		if write {
			h.unknown++
			op.Return = linearize.NoReturn
			h.ops = append(h.ops, op)
		} else {
			h.omitted++
		}
	case write && code == http.StatusNoContent:
		if isClient {
			h.acked++
		}
		h.ops = append(h.ops, op)
	case write && code == http.StatusGatewayTimeout:
		h.unknown++
		op.Return = linearize.NoReturn
		h.ops = append(h.ops, op)
	case write && code == http.StatusServiceUnavailable:
		h.omitted++
	case !write && (code == http.StatusOK || code == http.StatusNotFound):
		if isClient {
			h.served++
		}
		op.Found, op.Output = code == http.StatusOK, out
		h.ops = append(h.ops, op)
	case !write && (code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout):
		h.omitted++
	default:
		h.t.Errorf("%s %v %s: unexpected status %d %q", client, kind, key, code, out)
	}
	return code
}

// history returns the recorded operations in call order.
func (h *historyRecorder) history() []linearize.Op {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := slices.Clone(h.ops)
	slices.SortStableFunc(out, func(a, b linearize.Op) int { return int(a.Call - b.Call) })
	return out
}

// startClients runs the clients c1..c3. In stage s each sends
// historyOpsPerStage requests, to a node of its own random choice, once
// release[s] is closed, and then calls done[s]. Every put writes a value of
// its own (D035). The draws depend on the seed alone; what the requests
// meet does not.
func (h *historyRecorder) startClients(c *httpCluster, seed uint64, release []chan struct{}, done []*sync.WaitGroup) {
	for i := range historyClients {
		go func() {
			name := fmt.Sprintf("c%d", i+1)
			rng := rand.New(rand.NewPCG(seed, uint64(i)+1))
			n := 0
			for s := range release {
				<-release[s]
				for range historyOpsPerStage {
					n++
					key := historyKeys[rng.IntN(len(historyKeys))]
					base := c.urls[c.ids[rng.IntN(len(c.ids))]]
					switch r := rng.IntN(20); {
					case r < 8:
						h.request(name, linearize.Put, base, key, fmt.Sprintf("%s.%d", name, n))
					case r < 11:
						h.request(name, linearize.Delete, base, key, "")
					default:
						h.request(name, linearize.Get, base, key, "")
					}
				}
				done[s].Done()
			}
		}()
	}
}

// waitFor waits until wg is done, calling tick (if not nil) while it waits.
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

// TestClusterHTTPHistoryIsLinearizable records what concurrent HTTP clients
// see while the leader is cut off and replaced, and checks that the history
// is linearizable.
//
// The clients play three stages, one after another: with a healthy cluster;
// while the leader has just been cut off and the other two nodes elect a new
// one, so that requests meet a leader that cannot commit and followers that
// still name it; and after the partition has healed, while the old leader
// learns of the new term. Besides them the test itself sends, with the old
// leader cut off, a write to the new leader that is acknowledged, and then a
// read and a write to the old leader, which still calls itself leader: the
// read has to be refused rather than answered from its stale store (D021), the
// write cannot commit. Last, after everything has settled, one read of every
// key through the leader shows an acknowledged write that was lost even if no
// client happened to read the key again.
func TestClusterHTTPHistoryIsLinearizable(t *testing.T) {
	for seed := uint64(1); seed <= historySeeds; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := startHTTPCluster(t, seed, historyCommitTimeout)
			h := newHistoryRecorder(t)
			tick := func() { c.clock.AdvanceToNext() }

			release := make([]chan struct{}, historyStages)
			done := make([]*sync.WaitGroup, historyStages)
			for s := range release {
				release[s] = make(chan struct{})
				done[s] = new(sync.WaitGroup)
				done[s].Add(historyClients)
			}
			h.startClients(c, seed, release, done)

			// Stage 1: a healthy cluster. Clients that reach a follower are
			// redirected.
			close(release[0])
			c.waitFor("stage 1 of the clients", nil, done[0])

			// Stage 2: the leader is cut off, and the clients start at once,
			// before the others have elected a new one. The clock moves only
			// to fire their election timeouts.
			old := c.leader()
			rest := otherIDs(c.ids, old)
			c.net.Partition([]string{old}, rest)
			close(release[1])
			var next string
			c.eventually("a new leader among the majority", tick, func() bool {
				for _, id := range rest {
					if c.nodes[id].Status().Role == raft.Leader {
						next = id
						return true
					}
				}
				return false
			})

			// The new leader acknowledges a write the old one cannot have.
			acked := false
			for attempt := range 5 {
				if h.request("probe", linearize.Put, c.urls[next], "p", fmt.Sprintf("p.%d", attempt)) == http.StatusNoContent {
					acked = true
					break
				}
			}
			if !acked {
				t.Fatalf("no write to the new leader %s was acknowledged", next)
			}
			// The old leader still calls itself leader and its store lacks that
			// write. It must not answer a read from the store, and it cannot
			// commit a write.
			if code := h.request("probe", linearize.Get, c.urls[old], "p", ""); code != http.StatusGatewayTimeout {
				t.Errorf("GET p on the deposed leader %s = %d, want 504 (it must not answer from its stale store)", old, code)
			}
			if code := h.request("probe", linearize.Put, c.urls[old], "q", "q.1"); code != http.StatusGatewayTimeout {
				t.Errorf("PUT q on the deposed leader %s = %d, want 504", old, code)
			}
			c.waitFor("stage 2 of the clients", nil, done[1])

			// Stage 3: the partition heals while clients are sending, so
			// requests that waited on the old leader's log meet the new
			// leader's entries.
			c.net.Heal()
			close(release[2])
			c.waitFor("stage 3 of the clients", tick, done[2])
			c.eventually("one leader that every node knows, with every store caught up", tick, func() bool {
				leader, leaders := "", 0
				for _, id := range c.ids {
					if c.nodes[id].Status().Role == raft.Leader {
						leader, leaders = id, leaders+1
					}
				}
				if leaders != 1 {
					return false
				}
				commit := c.nodes[leader].Status().CommitIndex
				for _, id := range c.ids {
					if c.nodes[id].Status().LeaderID != leader || c.stores[id].LastApplied() < commit {
						return false
					}
				}
				return true
			})

			// Last, read everything through the leader.
			for _, key := range append(slices.Clone(historyKeys), "p", "q") {
				code := h.request("final", linearize.Get, c.urls[c.leader()], key, "")
				if code != http.StatusOK && code != http.StatusNotFound {
					t.Errorf("final GET %s = %d, want 200 or 404", key, code)
				}
			}

			history := h.history()
			h.mu.Lock()
			t.Logf("%d operations: %d writes acknowledged, %d reads served, %d writes of unknown outcome, %d requests left out; final statuses %v",
				len(history), h.acked, h.served, h.unknown, h.omitted, h.statuses)
			acks, served := h.acked, h.served
			h.mu.Unlock()
			if acks == 0 || served == 0 {
				t.Errorf("the clients got %d writes acknowledged and %d reads served: the history says little", acks, served)
			}
			if ok, witness := linearize.Check(history); !ok {
				var b strings.Builder
				fmt.Fprintf(&b, "history of %d operations is not linearizable, seed %d. Witness, one key up to the read that cannot be explained:\n", len(history), seed)
				for _, op := range witness {
					fmt.Fprintf(&b, "  %v\n", op)
				}
				b.WriteString("whole history, in call order:\n")
				for _, op := range history {
					fmt.Fprintf(&b, "  %v\n", op)
				}
				t.Fatal(b.String())
			}
		})
	}
}
