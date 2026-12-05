package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DanteKG05/kvraft/internal/fakeclock"
	"github.com/DanteKG05/kvraft/internal/raft"
	"github.com/DanteKG05/kvraft/internal/store"
)

func TestNoPeersFailsEveryRPC(t *testing.T) {
	var tr raft.Transport = noPeers{}
	if _, err := tr.RequestVote(context.Background(), "n2", raft.RequestVoteArgs{}); !errors.Is(err, errNoPeers) {
		t.Errorf("RequestVote error = %v, want errNoPeers", err)
	}
	if _, err := tr.AppendEntries(context.Background(), "n2", raft.AppendEntriesArgs{}); !errors.Is(err, errNoPeers) {
		t.Errorf("AppendEntries error = %v, want errNoPeers", err)
	}
}

// stubNode is a raftNode with canned answers that records what the handler
// proposes. Its read barrier ends the way its writes do.
type stubNode struct {
	status    raft.Status
	proposeOK bool
	waitErr   error
	proposed  [][]byte
}

func (s *stubNode) Status() raft.Status { return s.status }

func (s *stubNode) Propose(command []byte) (index, term int, ok bool) {
	if !s.proposeOK {
		return 0, 0, false
	}
	s.proposed = append(s.proposed, command)
	return len(s.proposed), 3, true
}

func (s *stubNode) ReadBarrier(ctx context.Context) error {
	if !s.proposeOK {
		return raft.ErrNotLeader
	}
	return s.WaitApplied(ctx, 0, 0)
}

func (s *stubNode) WaitApplied(ctx context.Context, index, term int) error {
	if s.waitErr == context.DeadlineExceeded {
		<-ctx.Done() // an entry that never commits
		return ctx.Err()
	}
	return s.waitErr
}

// startSingleNode returns the URL of a server on a started one-node
// cluster, with its store, once the node has become leader.
func startSingleNode(t *testing.T) (string, *store.Store) {
	t.Helper()
	clock := fakeclock.New(time.Unix(1_000_000, 0))
	s := store.NewWithLogger(slog.New(slog.DiscardHandler))
	node, err := newSingleNode("n1", clock, s, &raft.MemoryPersister{})
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	t.Cleanup(node.Stop)
	if !clock.AdvanceToNext() {
		t.Fatal("Start armed no election timer")
	}
	srv := httptest.NewServer(newHandler(s, node, nil))
	t.Cleanup(srv.Close)
	return srv.URL, s
}

// do sends a request to url+path with c, which must not follow redirects
// unless the test wants to, and returns the status code and body.
func do(t *testing.T, c *http.Client, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

func TestHTTPRoundTrip(t *testing.T) {
	url, s := startSingleNode(t)
	c := http.DefaultClient

	if code, _ := do(t, c, "GET", url+"/kv/x", ""); code != http.StatusNotFound {
		t.Fatalf("GET missing: want 404, got %d", code)
	}
	if code, _ := do(t, c, "PUT", url+"/kv/x", "hello"); code != http.StatusNoContent {
		t.Fatalf("PUT: want 204, got %d", code)
	}
	// The write answered only after it was applied, so the next read sees it.
	if code, body := do(t, c, "GET", url+"/kv/x", ""); code != http.StatusOK || body != "hello" {
		t.Fatalf("GET: want 200 hello, got %d %q", code, body)
	}
	if code, _ := do(t, c, "DELETE", url+"/kv/x", ""); code != http.StatusNoContent {
		t.Fatalf("DELETE: want 204, got %d", code)
	}
	if code, _ := do(t, c, "GET", url+"/kv/x", ""); code != http.StatusNotFound {
		t.Fatalf("GET after delete: want 404, got %d", code)
	}
	// Index 1 is the leader's no-op (D018). Both writes went through the log
	// after it, and so did the three reads' barriers (D021), so the store
	// applied indices 1 to 6.
	if got := s.LastApplied(); got != 6 {
		t.Errorf("LastApplied = %d, want 6", got)
	}
}

func TestHTTPWriteProposesStoreCommands(t *testing.T) {
	node := &stubNode{proposeOK: true}
	srv := httptest.NewServer(newHandler(store.New(), node, nil))
	defer srv.Close()

	do(t, http.DefaultClient, "PUT", srv.URL+"/kv/k", "v\x00")
	do(t, http.DefaultClient, "DELETE", srv.URL+"/kv/k", "")
	want := [][]byte{store.EncodePut("k", "v\x00"), store.EncodeDelete("k")}
	if len(node.proposed) != 2 || !bytes.Equal(node.proposed[0], want[0]) || !bytes.Equal(node.proposed[1], want[1]) {
		t.Errorf("proposed %q, want %q", node.proposed, want)
	}
}

// TestHTTPFailures covers each way a write can end without a 204, and each
// way a read can end without being served from the store.
func TestHTTPFailures(t *testing.T) {
	addrs := map[string]string{"n2": "http://10.0.0.2:8080"}
	tests := []struct {
		name         string
		node         *stubNode
		wantCode     int
		wantLocation string
	}{
		{
			name:         "follower redirects to the leader",
			node:         &stubNode{status: raft.Status{ID: "n1", LeaderID: "n2"}},
			wantCode:     http.StatusTemporaryRedirect,
			wantLocation: "http://10.0.0.2:8080/kv/k?x=1",
		},
		{
			name:     "no leader known",
			node:     &stubNode{status: raft.Status{ID: "n1"}},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "leader without an address",
			node:     &stubNode{status: raft.Status{ID: "n1", LeaderID: "n3"}},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "refused although the node names itself leader (stopped, or its entry could not be saved)",
			node:     &stubNode{status: raft.Status{ID: "n1", LeaderID: "n1"}},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "entry replaced by another leader's",
			node:     &stubNode{proposeOK: true, waitErr: raft.ErrEntryReplaced},
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "not applied in time",
			node:     &stubNode{proposeOK: true, waitErr: context.DeadlineExceeded},
			wantCode: http.StatusGatewayTimeout,
		},
		{
			name:     "node stopped while waiting",
			node:     &stubNode{proposeOK: true, waitErr: raft.ErrStopped},
			wantCode: http.StatusGatewayTimeout,
		},
	}
	for _, tt := range tests {
		for _, method := range []string{"GET", "PUT", "DELETE"} {
			t.Run(tt.name+" "+method, func(t *testing.T) {
				// The key exists, so a read that skipped its barrier's
				// error would answer 200 with the value.
				s := store.New()
				s.Apply(1, store.EncodePut("k", "stale"))
				a := &api{store: s, node: tt.node, addrs: addrs, commitTimeout: 20 * time.Millisecond}
				srv := httptest.NewServer(a.routes())
				defer srv.Close()
				noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

				req, _ := http.NewRequest(method, srv.URL+"/kv/k?x=1", strings.NewReader("v"))
				resp, err := noRedirect.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				if resp.StatusCode != tt.wantCode {
					t.Errorf("status %d, want %d", resp.StatusCode, tt.wantCode)
				}
				if strings.Contains(string(body), "stale") {
					t.Errorf("body %q holds the stored value", body)
				}
				if got := resp.Header.Get("Location"); got != tt.wantLocation {
					t.Errorf("Location = %q, want %q", got, tt.wantLocation)
				}
			})
		}
	}
}

func TestHTTPValueTooLarge(t *testing.T) {
	node := &stubNode{proposeOK: true}
	srv := httptest.NewServer(newHandler(store.New(), node, nil))
	defer srv.Close()

	if code, _ := do(t, http.DefaultClient, "PUT", srv.URL+"/kv/k", strings.Repeat("x", maxValueBytes)); code != http.StatusNoContent {
		t.Errorf("PUT of exactly %d bytes: want 204, got %d", maxValueBytes, code)
	}
	if code, _ := do(t, http.DefaultClient, "PUT", srv.URL+"/kv/k", strings.Repeat("x", maxValueBytes+1)); code != http.StatusRequestEntityTooLarge {
		t.Errorf("PUT of %d bytes: want 413, got %d", maxValueBytes+1, code)
	}
	if len(node.proposed) != 1 {
		t.Errorf("%d commands proposed, want 1: a rejected value must not enter the log", len(node.proposed))
	}
}

// getStatus fetches GET /status from h and returns the response and body.
func getStatus(t *testing.T, h http.Handler) (*http.Response, string) {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(b)
}

func TestStatusEndpoint(t *testing.T) {
	st := &stubNode{status: raft.Status{ID: "n1", Role: raft.Leader, Term: 3, VotedFor: "n1", LeaderID: "n1", LastLogIndex: 2, LastLogTerm: 3}}
	resp, body := getStatus(t, newHandler(store.New(), st, nil))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	const want = `{"id":"n1","role":"leader","term":3,"voted_for":"n1","leader_id":"n1","commit_index":0,` +
		`"last_applied":0,"last_log_index":2,"last_log_term":3}` + "\n"
	if body != want {
		t.Errorf("body =\n%s\nwant\n%s", body, want)
	}
}

func TestStatusEndpointEncodingError(t *testing.T) {
	resp, _ := getStatus(t, newHandler(store.New(), &stubNode{status: raft.Status{Role: raft.Role(7)}}, nil))
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status code %d for an unencodable role, want 500", resp.StatusCode)
	}
}

// TestSingleNodeBecomesLeader checks the node main builds: started, it
// elects itself at its first election timeout, and /status says so.
func TestSingleNodeBecomesLeader(t *testing.T) {
	clock := fakeclock.New(time.Unix(1_000_000, 0))
	node, err := newSingleNode("n7", clock, store.New(), &raft.MemoryPersister{})
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	defer node.Stop()
	if !clock.AdvanceToNext() {
		t.Fatal("Start armed no election timer")
	}

	_, body := getStatus(t, newHandler(store.New(), node, nil))
	var got raft.Status
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
	if got.ID != "n7" || got.Role != raft.Leader || got.Term != 1 || got.LeaderID != "n7" {
		t.Errorf("/status = %+v, want n7 leader of term 1 naming itself", got)
	}
}
