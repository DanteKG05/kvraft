// Command kvraft runs a kvraft node.
//
// A single node serving the store over HTTP, with a Raft node behind it.
// PUT, DELETE and GET go through the Raft log, and a node that is not the
// leader redirects the client to the one that is. A write is proposed to the
// leader's log and answered once it has been committed and applied to the
// store; a read is answered from the store once a read barrier has gone
// through the log, which makes it linearizable (DECISIONS.md D021). GET
// /status reports the Raft node's own state. With no peers the Raft node
// elects itself leader at its first election timeout; the multi-process
// transport (#14) is what will let a cluster span processes.
//
// A PUT or DELETE may carry a client ID and a request ID in two headers (see
// parseRequestIDs and DECISIONS.md D022). The command is then proposed as a
// store request, which the state machine executes at most once, so a client
// that retries a write whose outcome it does not know cannot apply it twice.
//
// With -data-dir the node keeps its term, vote and log in that directory
// (raft.FilePersister, DECISIONS.md D015 and D017) and a restarted process
// resumes from them; without it everything is in memory and a restart
// starts from nothing. With -snapshot-threshold the node also saves a snapshot
// of the key-value map every so many log entries and discards the entries it
// covers (D027); a restart loads the snapshot and applies the log after it.
// Without a snapshot the map is rebuilt by applying the whole log (D003,
// D014).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	id := flag.String("id", "n1", "Raft node ID")
	dataDir := flag.String("data-dir", "", "directory for the node's term, vote and log (created if missing); empty keeps them in memory, so a restart forgets everything")
	snapshotThreshold := flag.Int("snapshot-threshold", 0, "save a snapshot and compact the log every this many log entries; 0 never does")
	flag.Parse()

	// The store's log lines carry the node ID, as the Raft node's do
	// (DECISIONS.md D013).
	s := store.NewWithLogger(slog.Default().With("node", *id))
	p, err := openPersister(*dataDir)
	if err != nil {
		log.Fatal(err)
	}
	node, err := newSingleNode(*id, raft.SystemClock{}, s, p, *snapshotThreshold)
	if err != nil {
		log.Fatal(err)
	}
	node.Start()

	if *dataDir == "" {
		log.Printf("kvraft node %s keeps its state in memory (no -data-dir)", *id)
	} else {
		log.Printf("kvraft node %s keeps its state in %s", *id, *dataDir)
	}
	log.Printf("kvraft node %s listening on %s", *id, *addr)
	// A single node has no follower to redirect from, so no addresses; the
	// multi-process transport (#14) is where they come from.
	log.Fatal(http.ListenAndServe(*addr, newHandler(s, node, nil)))
}

// stateFileName is the name of the term-and-vote file inside the data
// directory. raft.FilePersister keeps the log and the snapshot next to it, in
// files named stateFileName+".log" (D017) and stateFileName+".snapshot"
// (D025), so the directory holds at most these three, plus temporary files.
// The snapshot file appears only once a snapshot is saved, which takes
// -snapshot-threshold.
const stateFileName = "raft-state"

// openPersister returns the raft.Persister for dataDir. An empty dataDir
// gives a raft.MemoryPersister. Otherwise the directory is created if it is
// missing (mode 0700) and the result is a raft.FilePersister over the files
// stateFileName, stateFileName+".log" and stateFileName+".snapshot" in it;
// each file is created by the persister when something is first saved to it,
// and a directory that already holds them resumes the node they belong to.
//
// raft.NewFilePersister requires an existing directory and leaves its
// durability to the caller (D015), so when this function creates the
// directory it also fsyncs its parent. Without that, a crash right after the
// node's first vote could lose the directory entry and the vote with it. A
// directory that already exists is not touched, so a start never needs more
// than access to dataDir itself. Ancestors above the parent that MkdirAll
// also had to create are not synced; give the flag a path whose parent
// exists.
func openPersister(dataDir string) (raft.Persister, error) {
	if dataDir == "" {
		return &raft.MemoryPersister{}, nil
	}
	_, statErr := os.Stat(dataDir)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("kvraft: creating data directory: %w", err)
	}
	if errors.Is(statErr, fs.ErrNotExist) {
		if err := syncDir(filepath.Dir(filepath.Clean(dataDir))); err != nil {
			return nil, fmt.Errorf("kvraft: syncing the parent of the data directory: %w", err)
		}
	}
	return raft.NewFilePersister(filepath.Join(dataDir, stateFileName)), nil
}

// syncDir fsyncs the directory at path, which makes the entries created in
// it durable. It assumes a POSIX file system, as raft.FilePersister does. It
// repeats the few lines of raft's unexported syncDir (#59 tracks sharing them).
func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}

// newSingleNode builds a one-node Raft cluster on clock whose committed
// commands go to sm and whose persistent state is kept in p. Its own
// vote is a majority, so once started it becomes leader at its first
// election timeout. It has no peers, so it never sends an RPC (noPeers)
// until the multi-process transport (#14).
//
// p is required (DECISIONS.md D008). A node built over a persister that
// already holds state resumes from it: it starts as a follower in the saved
// term, with the saved vote and log, and is elected again at its first
// election timeout in the next term. snapshotThreshold is
// raft.Config.SnapshotThreshold.
func newSingleNode(id string, clock raft.Clock, sm raft.StateMachine, p raft.Persister, snapshotThreshold int) (*raft.Node, error) {
	return raft.NewNode(raft.Config{
		ID:                id,
		Transport:         noPeers{},
		StateMachine:      sm,
		Persister:         p,
		Clock:             clock,
		SnapshotThreshold: snapshotThreshold,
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

// PreVote returns errNoPeers.
func (noPeers) PreVote(context.Context, string, raft.PreVoteArgs) (raft.PreVoteReply, error) {
	return raft.PreVoteReply{}, errNoPeers
}

// AppendEntries returns errNoPeers.
func (noPeers) AppendEntries(context.Context, string, raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	return raft.AppendEntriesReply{}, errNoPeers
}

// InstallSnapshot returns errNoPeers.
func (noPeers) InstallSnapshot(context.Context, string, raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	return raft.InstallSnapshotReply{}, errNoPeers
}

// commitTimeout is how long a request waits for its log entry, a write's
// command or a read's barrier, to be committed and applied before the client
// gets a 504.
const commitTimeout = 5 * time.Second

// maxValueBytes is the largest value a PUT accepts. Every value is copied
// into the log of every node, so it is bounded; a larger body gets a 413
// instead of being cut short.
const maxValueBytes = 1 << 20

// The headers that make a PUT or DELETE a request the store applies at most
// once (DECISIONS.md D022). They carry a "Kvraft-" prefix because X-Request-ID
// is the name proxies and load balancers use for their own tracing IDs, and
// one inserted on the way would turn every write into a request of some other
// client.
const (
	clientIDHeader  = "Kvraft-Client-ID"
	requestIDHeader = "Kvraft-Request-ID"
)

// maxClientIDBytes is the longest client ID a write accepts. The store
// remembers every client ID for good (D020, #67) and every request carries
// its ID in the log, so the length is bounded; 128 bytes holds a UUID or a
// hostname with a process ID with room to spare.
const maxClientIDBytes = 128

// requestIDs is the client request a write belongs to. The zero value means
// the write carries no IDs and is proposed as a plain command. client is
// empty if and only if the write has no IDs: parseRequestIDs never returns an
// empty client ID together with a request ID.
type requestIDs struct {
	client  string
	request uint64
}

// parseRequestIDs reads the two request headers of a write.
//
// With neither header present it returns the zero requestIDs and no error:
// the write is not deduplicated, as before D022. With both present it
// requires each to appear once, a client ID of 1 to maxClientIDBytes bytes of
// visible ASCII (0x21 to 0x7e, so it can be logged and compared without
// surprises) and a request ID that is a decimal number from 1 to 2^64-1 (0 is
// what the store uses for "no request"). Anything else, including only one of
// the two headers, is an error and must be answered with a 400 before
// anything is proposed.
func parseRequestIDs(h http.Header) (requestIDs, error) {
	clients, requests := h.Values(clientIDHeader), h.Values(requestIDHeader)
	if len(clients) == 0 && len(requests) == 0 {
		return requestIDs{}, nil
	}
	if len(clients) == 0 || len(requests) == 0 {
		return requestIDs{}, fmt.Errorf("%s and %s must be sent together or not at all", clientIDHeader, requestIDHeader)
	}
	if len(clients) != 1 || len(requests) != 1 {
		return requestIDs{}, fmt.Errorf("%s and %s must each be sent once", clientIDHeader, requestIDHeader)
	}
	client := clients[0]
	if client == "" || len(client) > maxClientIDBytes {
		return requestIDs{}, fmt.Errorf("%s must be 1 to %d bytes", clientIDHeader, maxClientIDBytes)
	}
	for i := 0; i < len(client); i++ {
		if c := client[i]; c < 0x21 || c > 0x7e {
			return requestIDs{}, fmt.Errorf("%s may only hold visible ASCII characters", clientIDHeader)
		}
	}
	request, err := strconv.ParseUint(requests[0], 10, 64)
	if err != nil || request == 0 {
		return requestIDs{}, fmt.Errorf("%s must be a decimal number from 1 to 18446744073709551615 (2^64-1)", requestIDHeader)
	}
	return requestIDs{client: client, request: request}, nil
}

// wrap returns command, the encoding of a put or delete, as the request ids
// name it, or command itself if ids is the zero value.
func (ids requestIDs) wrap(command []byte) []byte {
	if ids.client == "" {
		return command
	}
	return store.EncodeRequest(ids.client, ids.request, command)
}

// raftNode is the part of a *raft.Node the HTTP API needs, so tests can
// stand in for it.
type raftNode interface {
	Status() raft.Status
	Propose(command []byte) (index, term int, ok bool)
	WaitApplied(ctx context.Context, index, term int) error
	ReadBarrier(ctx context.Context) error
}

// api serves the HTTP API of one node. See newHandler.
type api struct {
	store *store.Store
	node  raftNode
	// addrs maps node IDs to the base URL of their HTTP API, such as
	// "http://10.0.0.2:8080", for redirecting requests to the leader.
	addrs         map[string]string
	commitTimeout time.Duration
}

// newHandler serves GET, PUT and DELETE on /kv/{key} and GET /status.
//
// PUT and DELETE are proposed to node as store commands and answer 204
// once the command has been committed and applied to s, so the node that
// answered sees the write in its own store. GET answers 200 or 404 from s
// after node.ReadBarrier, so it sees every write acknowledged before the
// request began (linearizability, §8, DECISIONS.md D021). A HEAD request is
// routed as a GET, so it too adds a barrier entry to the log.
//
// PUT and DELETE may carry the Kvraft-Client-ID and Kvraft-Request-ID headers
// (parseRequestIDs). A write with both is proposed as a request that the
// store applies at most once, so the client can retry it after a 504 or a
// lost reply; with neither it is a plain command as before; with only one, or
// with a malformed value, it is a 400 and nothing is proposed. GET ignores
// both headers.
//
// All three need the leader. A node that is not the running leader answers
// 307 with the leader's URL from addrs, which the client repeats the request
// on, or 503 if it knows no leader or the leader has no entry in addrs. A
// request whose entry a later leader's replaced answers 503: the write was
// not applied, or the read was not served. One that times out, as on a
// leader cut off from its majority, answers 504; such a write may still be
// applied.
//
// GET /status returns node's Status as JSON.
func newHandler(s *store.Store, node raftNode, addrs map[string]string) http.Handler {
	a := &api{store: s, node: node, addrs: addrs, commitTimeout: commitTimeout}
	return a.routes()
}

// routes builds the handler for a.
func (a *api) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", a.read)
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		// Check the headers first: a bad request is refused before its body
		// is read.
		ids, ok := a.requestIDs(w, r)
		if !ok {
			return
		}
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
		a.write(w, r, ids.wrap(store.EncodePut(r.PathValue("key"), string(body))))
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		ids, ok := a.requestIDs(w, r)
		if !ok {
			return
		}
		a.write(w, r, ids.wrap(store.EncodeDelete(r.PathValue("key"))))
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

// requestIDs reads the request headers of a write with parseRequestIDs. If
// they are malformed it answers 400 and returns false, and the caller must
// return without proposing anything.
func (a *api) requestIDs(w http.ResponseWriter, r *http.Request) (requestIDs, bool) {
	ids, err := parseRequestIDs(r.Header)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return requestIDs{}, false
	}
	return ids, true
}

// read answers a GET from the store, after a read barrier has shown that
// the store is current.
func (a *api) read(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), a.commitTimeout)
	defer cancel()
	switch err := a.node.ReadBarrier(ctx); {
	case errors.Is(err, raft.ErrNotLeader):
		a.notLeader(w, r)
		return
	case errors.Is(err, raft.ErrEntryReplaced):
		http.Error(w, "read not served: another leader took over, retry", http.StatusServiceUnavailable)
		return
	case err != nil:
		http.Error(w, "read not served ("+err.Error()+"), retry", http.StatusGatewayTimeout)
		return
	}
	v, err := a.store.Get(r.PathValue("key"))
	if errors.Is(err, store.ErrNotFound) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	_, _ = io.WriteString(w, v)
}

// write proposes command and answers the request once it has been applied.
func (a *api) write(w http.ResponseWriter, r *http.Request, command []byte) {
	index, term, ok := a.node.Propose(command)
	if !ok {
		a.notLeader(w, r)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.commitTimeout)
	defer cancel()
	switch err := a.node.WaitApplied(ctx, index, term); {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, raft.ErrEntryReplaced):
		http.Error(w, "write lost: another leader replaced it, retry", http.StatusServiceUnavailable)
	default:
		// Includes raft.ErrEntryCompacted: applied, but whether it is the
		// proposed entry is unknown, so this is not the "lost" case above.
		http.Error(w, "write not confirmed ("+err.Error()+"); it may still be applied: to retry it at most once, resend it with the same "+clientIDHeader+" and "+requestIDHeader, http.StatusGatewayTimeout)
	}
}

// notLeader answers a request sent to a node that cannot take it: a redirect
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
		http.Error(w, "this node is not accepting requests (stopped or storage error), retry", http.StatusServiceUnavailable)
		return
	}
	base, ok := a.addrs[st.LeaderID]
	if !ok {
		http.Error(w, "leader is "+st.LeaderID+", whose address is unknown", http.StatusServiceUnavailable)
		return
	}
	// 307 keeps the method and body, so the client repeats the request as it is.
	http.Redirect(w, r, base+r.URL.RequestURI(), http.StatusTemporaryRedirect)
}
