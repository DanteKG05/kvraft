// Command kvraft runs a kvraft node.
//
// Milestone 1: a single node serving the store over HTTP, plus a Raft node
// whose state GET /status reports. With no peers the Raft node elects
// itself leader at its first election timeout. Until writes go through the
// Raft log (#8), the HTTP handlers still read and write the store
// directly; later milestones replicate them across a cluster.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"

	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	id := flag.String("id", "n1", "Raft node ID")
	flag.Parse()

	node, err := newSingleNode(*id, raft.SystemClock{})
	if err != nil {
		log.Fatal(err)
	}
	node.Start()

	s := store.New()
	log.Printf("kvraft node %s listening on %s", *id, *addr)
	log.Fatal(http.ListenAndServe(*addr, newHandler(s, node)))
}

// newSingleNode builds a one-node Raft cluster on clock. Its own vote is a
// majority, so once started it becomes leader at its first election
// timeout. It has no peers, so it never sends an RPC (noPeers) until the
// multi-process transport (#14). Nothing is proposed through Raft yet, so
// its state machine discards commands until the apply loop (#8) passes the
// *store.Store that main already builds, which implements
// raft.StateMachine, in place of discardCommands.
//
// Its term and vote are kept in memory on purpose: Config.Persister is
// required with no default (DECISIONS.md D008), and until the durable
// Persister lands in M3 a node with no peers has no vote that another
// node could rely on.
func newSingleNode(id string, clock raft.Clock) (*raft.Node, error) {
	return raft.NewNode(raft.Config{
		ID:           id,
		Transport:    noPeers{},
		StateMachine: discardCommands{},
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

// discardCommands is a raft.StateMachine that ignores every command.
type discardCommands struct{}

// Apply does nothing.
func (discardCommands) Apply(int, []byte) {}

// statusReporter is the part of a raft.Node the HTTP API needs, so tests
// can serve a fixed Status.
type statusReporter interface {
	Status() raft.Status
}

// newHandler serves GET/PUT/DELETE on /kv/{key} from s, and GET /status
// with node's raft.Status as JSON.
func newHandler(s *store.Store, node statusReporter) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Get(r.PathValue("key"))
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		s.Put(r.PathValue("key"), string(body))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		s.Delete(r.PathValue("key"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		// Marshal before writing, so an encoding error can still become a
		// 500 instead of a truncated 200.
		body, err := json.Marshal(node.Status())
		if err != nil {
			http.Error(w, "cannot encode status: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(append(body, '\n'))
	})
	return mux
}
