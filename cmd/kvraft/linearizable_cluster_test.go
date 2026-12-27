package main

import (
	"cmp"
	"errors"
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

// historyKeys are the keys the clients use. The test's own probes use two
// more: probeKey is written through the new leader and then read at the
// deposed one, and lostKey is written at the deposed one, where it cannot
// commit.
var historyKeys = []string{"k0", "k1", "k2"}

const (
	probeKey = "p"
	lostKey  = "q"
)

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

// outcome is what the answer to a request puts in the history.
type outcome int

const (
	// omitted: the request certainly had no effect, or read nothing.
	omitted outcome = iota
	// returned: the request returned, with the answer it got.
	returned
	// unknown: a write that may or may not have been applied.
	unknown
	// unexpected: an answer the clients' requests never get.
	unexpected
)

// classify says what a request's answer means for the history (handlers in
// main.go, D014, D021). err is not nil if no answer arrived.
//   - a write answered 204 returned; one answered 504, or never answered, may
//     or may not have been applied, so it has no return;
//   - a write answered 503 either was never proposed or was replaced in the
//     log before it committed, so it certainly had no effect and is left out;
//   - a read answered 200 or 404 returned with what it read; a read answered
//     503 or 504, or never answered, read nothing and constrains nothing, so
//     it is left out.
//
// Anything else is a failure of the test: the clients send nothing the
// handlers refuse.
func classify(kind linearize.Kind, code int, err error) outcome {
	write := kind != linearize.Get
	switch {
	case err != nil && write:
		return unknown
	case err != nil:
		return omitted
	case write && code == http.StatusNoContent:
		return returned
	case write && code == http.StatusGatewayTimeout:
		return unknown
	case write && code == http.StatusServiceUnavailable:
		return omitted
	case !write && (code == http.StatusOK || code == http.StatusNotFound):
		return returned
	case !write && (code == http.StatusServiceUnavailable || code == http.StatusGatewayTimeout):
		return omitted
	}
	return unexpected
}

// TestClassifyHistoryRequest pins the mapping from answers to history entries,
// which the linearizability check relies on: a write wrongly left out would
// make the check unsound, a 503 wrongly kept would make it fail on a correct
// system.
func TestClassifyHistoryRequest(t *testing.T) {
	someErr := errors.New("connection reset")
	tests := []struct {
		kind linearize.Kind
		code int
		err  error
		want outcome
	}{
		{linearize.Put, 204, nil, returned},
		{linearize.Delete, 204, nil, returned},
		{linearize.Put, 504, nil, unknown},
		{linearize.Delete, 504, nil, unknown},
		{linearize.Put, 503, nil, omitted},
		{linearize.Delete, 503, nil, omitted},
		{linearize.Put, 0, someErr, unknown},
		{linearize.Delete, 0, someErr, unknown},
		{linearize.Get, 200, nil, returned},
		{linearize.Get, 404, nil, returned},
		{linearize.Get, 503, nil, omitted},
		{linearize.Get, 504, nil, omitted},
		{linearize.Get, 0, someErr, omitted},
		{linearize.Put, 200, nil, unexpected},
		{linearize.Put, 400, nil, unexpected},
		{linearize.Put, 413, nil, unexpected},
		{linearize.Delete, 404, nil, unexpected},
		{linearize.Get, 204, nil, unexpected},
		{linearize.Get, 307, nil, unexpected},
		{linearize.Get, 500, nil, unexpected},
	}
	for _, tt := range tests {
		if got := classify(tt.kind, tt.code, tt.err); got != tt.want {
			t.Errorf("classify(%v, %d, %v) = %d, want %d", tt.kind, tt.code, tt.err, got, tt.want)
		}
	}
}

// request sends one operation to the node at base and records it, as classify
// says. fromClient is true for the free-running clients, whose answers the
// sanity check at the end counts. It returns the status of the final response,
// or 0 if the client got none.
func (h *historyRecorder) request(client string, fromClient bool, kind linearize.Kind, base, key, value string) int {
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
		h.t.Logf("%s %v %s: %v", client, kind, key, err)
	}
	h.statuses[code]++
	write := kind != linearize.Get
	switch classify(kind, code, err) {
	case returned:
		if write && fromClient {
			h.acked++
		}
		if !write {
			if fromClient {
				h.served++
			}
			op.Found = code == http.StatusOK
			if op.Found {
				op.Output = out
			}
		}
		h.ops = append(h.ops, op)
	case unknown:
		h.unknown++
		op.Return = linearize.NoReturn
		h.ops = append(h.ops, op)
	case omitted:
		h.omitted++
	case unexpected:
		h.t.Errorf("%s %v %s: unexpected status %d %q", client, kind, key, code, out)
	}
	return code
}

// history returns the recorded operations in call order.
func (h *historyRecorder) history() []linearize.Op {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := slices.Clone(h.ops)
	slices.SortFunc(out, func(a, b linearize.Op) int { return cmp.Compare(a.Call, b.Call) })
	return out
}

// clientStages is the three stages the clients play, and the clients.
type clientStages struct {
	release []chan struct{}
	once    []sync.Once
	// done[s] is complete when every client has finished stage s.
	done    []sync.WaitGroup
	running sync.WaitGroup // the client goroutines
	stopped atomic.Bool
}

// begin lets the clients start stage s.
func (cs *clientStages) begin(s int) {
	cs.once[s].Do(func() { close(cs.release[s]) })
}

// startClients starts the clients c1..c3, which wait for begin(s) and then
// each send historyOpsPerStage requests of stage s, to a node of its own random
// choice. Every put writes a value of its own (D035). The draws depend on the
// seed alone; what the requests meet does not.
//
// When the test ends, normally or not, a cleanup skips the requests still to
// be sent and waits for the clients, so that none of them logs to a finished
// test. It runs before the cluster's own cleanup, which closes the servers.
func (h *historyRecorder) startClients(c *httpCluster, seed uint64) *clientStages {
	cs := &clientStages{
		release: make([]chan struct{}, historyStages),
		once:    make([]sync.Once, historyStages),
		done:    make([]sync.WaitGroup, historyStages),
	}
	for s := range cs.release {
		cs.release[s] = make(chan struct{})
		cs.done[s].Add(historyClients)
	}
	cs.running.Add(historyClients)
	for i := range historyClients {
		go func() {
			defer cs.running.Done()
			name := fmt.Sprintf("c%d", i+1)
			rng := rand.New(rand.NewPCG(seed, uint64(i)+1))
			n := 0
			for s := range cs.release {
				<-cs.release[s]
				for range historyOpsPerStage {
					if cs.stopped.Load() {
						break
					}
					n++
					key := historyKeys[rng.IntN(len(historyKeys))]
					base := c.urls[c.ids[rng.IntN(len(c.ids))]]
					switch r := rng.IntN(20); {
					case r < 8:
						h.request(name, true, linearize.Put, base, key, fmt.Sprintf("%s.%d", name, n))
					case r < 11:
						h.request(name, true, linearize.Delete, base, key, "")
					default:
						h.request(name, true, linearize.Get, base, key, "")
					}
				}
				cs.done[s].Done()
			}
		}()
	}
	h.t.Cleanup(func() {
		cs.stopped.Store(true)
		for s := range cs.release {
			cs.begin(s)
		}
		cs.running.Wait()
	})
	return cs
}

// TestClusterHTTPHistoryIsLinearizable records what concurrent HTTP clients
// see while the leader is cut off and replaced, and checks that the history
// is linearizable.
//
// The clients play three stages, one after another: with a healthy cluster;
// while the leader has just been cut off and the other two nodes elect a new
// one, so that requests meet a leader that cannot commit and followers that
// still name it; and after the partition has healed, while the old leader
// learns of the new term. The test does not use deposeLeader because that
// returns only once the new leader exists, and the second stage's clients
// have to start before.
//
// Besides the clients the test itself sends, with the old leader cut off, a
// write to the new leader that is acknowledged, and then a read and a write to
// the old leader, which still calls itself leader. The read has to be refused
// rather than answered from its stale store (D021), and the write cannot
// commit. Free-running clients seldom reach that case (#126), so these probes
// are what puts it in every run, and the explicit checks of their answers are
// what the test relies on for it: a refused read is left out of the history,
// so linearize.Check does not see it. Do not remove those checks because
// Check "covers" the read.
//
// Last, after everything has settled, one read of every key through the leader
// shows an acknowledged write that was lost even if no client happened to read
// the key again.
func TestClusterHTTPHistoryIsLinearizable(t *testing.T) {
	for seed := uint64(1); seed <= historySeeds; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			c := startHTTPCluster(t, seed, historyCommitTimeout)
			h := newHistoryRecorder(t)
			cs := h.startClients(c, seed)
			tick := func() { c.clock.AdvanceToNext() }

			// Stage 1: a healthy cluster. Clients that reach a follower are
			// redirected.
			cs.begin(0)
			c.waitFor("stage 1 of the clients", nil, &cs.done[0])

			// Stage 2: the leader is cut off, and the clients start at once,
			// before the others have elected a new one. The clock moves only
			// to fire their election timeouts.
			// The old leader is stalled, as a paused process would be: one
			// that ran would step down after an election timeout without
			// replies (D041), and the probes below need a leader that has
			// been replaced and does not know it.
			old := c.leader()
			rest := otherIDs(c.ids, old)
			c.clocks[old].Stall()
			c.net.Partition([]string{old}, rest)
			cs.begin(1)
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

			// The new leader acknowledges a write the old one cannot have. Each
			// attempt writes a value of its own: an attempt that got a 504 may
			// have been applied, and is in the history as a write of unknown
			// outcome (D035).
			acked := false
			for attempt := range 5 {
				value := fmt.Sprintf("%s.%d", probeKey, attempt)
				if h.request("probe", false, linearize.Put, c.urls[next], probeKey, value) == http.StatusNoContent {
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
			if code := h.request("probe", false, linearize.Get, c.urls[old], probeKey, ""); code != http.StatusGatewayTimeout {
				t.Errorf("GET %s on the deposed leader %s = %d, want 504 (it must not answer from its stale store)", probeKey, old, code)
			}
			if code := h.request("probe", false, linearize.Put, c.urls[old], lostKey, lostKey+".1"); code != http.StatusGatewayTimeout {
				t.Errorf("PUT %s on the deposed leader %s = %d, want 504", lostKey, old, code)
			}
			c.waitFor("stage 2 of the clients", nil, &cs.done[1])

			// Stage 3: the partition heals while clients are sending, so
			// requests that waited on the old leader's log meet the new
			// leader's entries.
			c.net.Heal()
			cs.begin(2)
			c.waitFor("stage 3 of the clients", tick, &cs.done[2])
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
			for _, key := range append(slices.Clone(historyKeys), probeKey, lostKey) {
				code := h.request("final", false, linearize.Get, c.urls[c.leader()], key, "")
				if code != http.StatusOK && code != http.StatusNotFound {
					t.Errorf("final GET %s = %d, want 200 or 404", key, code)
				}
			}

			history := h.history()
			h.mu.Lock()
			t.Logf("%d operations: %d client writes acknowledged, %d client reads served, %d writes of unknown outcome, %d requests left out; answers to all requests, probes and final reads included: %v",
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
