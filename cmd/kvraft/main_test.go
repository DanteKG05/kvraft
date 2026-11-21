package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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

// fixedStatus is a statusReporter that always reports s.
type fixedStatus raft.Status

func (f fixedStatus) Status() raft.Status { return raft.Status(f) }

func TestHTTPRoundTrip(t *testing.T) {
	srv := httptest.NewServer(newHandler(store.New(), fixedStatus{}))
	defer srv.Close()

	do := func(method, path, body string) *http.Response {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	if r := do("GET", "/kv/x", ""); r.StatusCode != http.StatusNotFound {
		t.Fatalf("GET missing: want 404, got %d", r.StatusCode)
	}
	if r := do("PUT", "/kv/x", "hello"); r.StatusCode != http.StatusNoContent {
		t.Fatalf("PUT: want 204, got %d", r.StatusCode)
	}
	r := do("GET", "/kv/x", "")
	b, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusOK || string(b) != "hello" {
		t.Fatalf("GET: want 200 hello, got %d %q", r.StatusCode, b)
	}
	if r := do("DELETE", "/kv/x", ""); r.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE: want 204, got %d", r.StatusCode)
	}
	if r := do("GET", "/kv/x", ""); r.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after delete: want 404, got %d", r.StatusCode)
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
	st := fixedStatus{ID: "n1", Role: raft.Leader, Term: 3, VotedFor: "n1", LastLogIndex: 2, LastLogTerm: 3}
	resp, body := getStatus(t, newHandler(store.New(), st))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	const want = `{"id":"n1","role":"leader","term":3,"voted_for":"n1","commit_index":0,` +
		`"last_applied":0,"last_log_index":2,"last_log_term":3}` + "\n"
	if body != want {
		t.Errorf("body =\n%s\nwant\n%s", body, want)
	}
}

func TestStatusEndpointEncodingError(t *testing.T) {
	resp, _ := getStatus(t, newHandler(store.New(), fixedStatus{Role: raft.Role(7)}))
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status code %d for an unencodable role, want 500", resp.StatusCode)
	}
}

// TestSingleNodeBecomesLeader checks the node main builds: started, it
// elects itself at its first election timeout, and /status says so.
func TestSingleNodeBecomesLeader(t *testing.T) {
	clock := fakeclock.New(time.Unix(1_000_000, 0))
	node, err := newSingleNode("n7", clock)
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	defer node.Stop()
	if !clock.AdvanceToNext() {
		t.Fatal("Start armed no election timer")
	}

	_, body := getStatus(t, newHandler(store.New(), node))
	var got raft.Status
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
	if got.ID != "n7" || got.Role != raft.Leader || got.Term != 1 {
		t.Errorf("/status = %+v, want n7 leader of term 1", got)
	}
}
