// Command kvraft runs a kvraft node.
//
// A single node serving the store over HTTP, with a Raft node behind it.
// PUT and DELETE go through the Raft log: the handler proposes the command
// to the leader and answers once the command has been committed and
// applied to the store, and a node that is not the leader redirects the
// client to the one that is. GET reads the local store, and GET /status
// reports the Raft node's state. With no peers the Raft node elects itself
// leader at its first election timeout; the multi-process transport (#14)
// is what will let a cluster span processes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"log/slog"
	"net/http"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	id := flag.String("id", "n1", "Raft node ID")
	flag.Parse()

	// The store's log lines carry the node ID, as the Raft node's do
	// (DECISIONS.md D013).
	s := store.NewWithLogger(slog.Default().With("node", *id))
	node, err := newSingleNode(*id, raft.SystemClock{}, s)
	if err != nil {
		log.Fatal(err)
	}
	node.Start()

	log.Printf("kvraft node %s listening on %s", *id, *addr)
	// A single node has no follower to redirect from, so no addresses; the
	// multi-process transport (#14) is where they come from.
	log.Fatal(http.ListenAndServe(*addr, newHandler(s, node, nil)))
}

// newSingleNode builds a one-node Raft cluster on clock whose committed
// commands go to sm. Its own vote is a majority, so once started it becomes
// leader at its first election timeout. It has no peers, so it never sends
// an RPC (noPeers) until the multi-process transport (#14).
//
// Its term and vote are kept in memory on purpose: Config.Persister is
// required with no default (DECISIONS.md D008), and a node with no peers
// has no vote that another node could rely on. raft.FilePersister (D015)
// exists, but it cannot store the log yet (D016), so a node over it would
// refuse every proposal; the binary uses it once the log file exists and a
// restarted node can therefore rejoin a cluster.
func newSingleNode(id string, clock raft.Clock, sm raft.StateMachine) (*raft.Node, error) {
	return raft.NewNode(raft.Config{
		ID:           id,
		Transport:    noPeers{},
		StateMachine: sm,
		Persister:    &raft.MemoryPersister{},
		Clock:        clock,
	})
}

// errNoPeers is what noPeers returns for every RPC.
var errNoPeers = errors.New("kvraft: single-node cluster has no peers")

// noPeers is the raft.Transport of a single-node cluster. A node with no
// peers never sends an RPC, so every call is a bug and fails loudly.
type noPeers struct{}

// RequestVote returns errNoPeers.
func (noPeers) RequestVote(context.Context, string, raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	return raft.RequestVoteReply{}, errNoPeers
}

// AppendEntries returns errNoPeers.
func (noPeers) AppendEntries(context.Context, string, raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	return raft.AppendEntriesReply{}, errNoPeers
}

// writeTimeout is how long a write waits for its command to be committed
// and applied before the client gets a 504.
const writeTimeout = 5 * time.Second

// maxValueBytes is the largest value a PUT accepts. Every value is copied
// into the log of every node, so it is bounded; a larger body gets a 413
// instead of being cut short.
const maxValueBytes = 1 << 20

// raftNode is the part of a *raft.Node the HTTP API needs, so tests can
// stand in for it.
type raftNode interface {
	Status() raft.Status
	Propose(command []byte) (index, term int, ok bool)
	WaitApplied(ctx context.Context, index, term int) error
}

// api serves the HTTP API of one node. See newHandler.
type api struct {
	store *store.Store
	node  raftNode
	// addrs maps node IDs to the base URL of their HTTP API, such as
	// "http://10.0.0.2:8080", for redirecting writes to the leader.
	addrs        map[string]string
	writeTimeout time.Duration
}

// newHandler serves GET, PUT and DELETE on /kv/{key} and GET /status.
//
// PUT and DELETE are proposed to node as store commands and answer 204
// once the command has been committed and applied to s, so the node that
// answered sees the write in its own store. A node that is not the running
// leader answers 307 with the leader's URL from addrs, which the client
// repeats the request on, or 503 if it knows no leader or the leader has no
// entry in addrs. A write that times out, or whose outcome a node that lost
// leadership cannot know, answers 504, and a write that was overwritten by
// a later leader's entry answers 503; only the latter is known not to have
// been applied. GET reads s directly: on a follower, or a leader that has
// been deposed without knowing it, the value may be stale. Reads that go
// through the log are M4.
//
// GET /status returns node's Status as JSON.
func newHandler(s *store.Store, node raftNode, addrs map[string]string) http.Handler {
	a := &api{store: s, node: node, addrs: addrs, writeTimeout: writeTimeout}
	return a.routes()
}

// routes builds the handler for a.
func (a *api) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := a.store.Get(r.PathValue("key"))
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				http.Error(w, "value too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		a.write(w, r, store.EncodePut(r.PathValue("key"), string(body)))
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		a.write(w, r, store.EncodeDelete(r.PathValue("key")))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		// Marshal before writing, so an encoding error can still become a
		// 500 instead of a truncated 200.
		body, err := json.Marshal(a.node.Status())
		if err != nil {
			http.Error(w, "cannot encode status: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(append(body, '\n'))
	})
	return mux
}

// write proposes command and answers the request once it has been applied.
func (a *api) write(w http.ResponseWriter, r *http.Request, command []byte) {
	index, term, ok := a.node.Propose(command)
	if !ok {
		a.notLeader(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.writeTimeout)
	defer cancel()
	switch err := a.node.WaitApplied(ctx, index, term); {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, raft.ErrEntryReplaced):
		http.Error(w, "write lost: another leader replaced it, retry", http.StatusServiceUnavailable)
	default:
		http.Error(w, "write not confirmed ("+err.Error()+"); it may still be applied", http.StatusGatewayTimeout)
	}
}

// notLeader answers a write sent to a node that cannot take it: a redirect
// to the leader if this node knows it and has its address, otherwise 503.
func (a *api) notLeader(w http.ResponseWriter, r *http.Request) {
	st := a.node.Status()
	if st.LeaderID == "" {
		http.Error(w, "no leader known, retry", http.StatusServiceUnavailable)
		return
	}
	if st.LeaderID == st.ID {
		// It thinks it leads but would not take the write: it is stopped, or
		// it could not save the entry (raft.Node.Propose, DECISIONS.md D016).
		// Redirecting to itself would loop, so the client retries instead.
		http.Error(w, "this node is not accepting writes (stopped or storage error), retry", http.StatusServiceUnavailable)
		return
	}
	base, ok := a.addrs[st.LeaderID]
	if !ok {
		http.Error(w, "leader is "+st.LeaderID+", whose address is unknown", http.StatusServiceUnavailable)
		return
	}
	// 307 keeps the method and body, so the client repeats the write as it is.
	http.Redirect(w, r, base+r.URL.RequestURI(), http.StatusTemporaryRedirect)
}
