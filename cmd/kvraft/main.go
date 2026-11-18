// Command kvraft runs a kvraft node.
//
// Milestone 0: a single node serving the store over HTTP. Later milestones
// replace direct writes with Raft log replication across a cluster.
package main

import (
	"errors"
	"flag"
	"io"
	"log"
	"net/http"

	"github.com/DanteKG05/kvraft/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	flag.Parse()

	s := store.New()
	log.Printf("kvraft listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, newHandler(s)))
}

// newHandler serves GET/PUT/DELETE on /kv/{key}.
func newHandler(s *store.Store) http.Handler {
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
	return mux
}
