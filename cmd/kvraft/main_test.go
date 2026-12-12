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
	node, err := newSingleNode("n1", clock, s, &raft.MemoryPersister{}, 0)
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
		{
			// Applied, but the node can no longer tell whether the entry
			// is the proposed one: unknown, like a timeout, so a client
			// may retry with the same IDs (not a "lost" 503).
			name:     "entry compacted before its outcome was checked",
			node:     &stubNode{proposeOK: true, waitErr: raft.ErrEntryCompacted},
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
				req, _ := http.NewRequest(method, srv.URL+"/kv/k?x=1", strings.NewReader("v"))
				resp, err := noRedirectClient().Do(req)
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
	node, err := newSingleNode("n7", clock, store.New(), &raft.MemoryPersister{}, 0)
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

// doWith is do with extra request headers, given as name, value pairs.
func doWith(t *testing.T, c *http.Client, method, url, body string, headers ...string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Add(headers[i], headers[i+1])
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

// TestParseRequestIDs covers every way the two headers can be absent,
// present, or wrong.
func TestParseRequestIDs(t *testing.T) {
	long := strings.Repeat("c", maxClientIDBytes)
	tests := []struct {
		name    string
		client  []string // values of Kvraft-Client-ID
		request []string // values of Kvraft-Request-ID
		want    requestIDs
		wantErr bool
	}{
		{name: "neither header"},
		{name: "both", client: []string{"c1"}, request: []string{"7"}, want: requestIDs{"c1", 7}},
		{name: "client ID of the maximum length", client: []string{long}, request: []string{"1"}, want: requestIDs{long, 1}},
		{name: "largest request ID", client: []string{"c"}, request: []string{"18446744073709551615"}, want: requestIDs{"c", 1<<64 - 1}},
		{name: "visible ASCII punctuation", client: []string{"a/b:c-d_e.f~g!"}, request: []string{"2"}, want: requestIDs{"a/b:c-d_e.f~g!", 2}},
		{name: "leading zeros are the same number", client: []string{"c"}, request: []string{"007"}, want: requestIDs{"c", 7}},

		{name: "client ID only", client: []string{"c1"}, wantErr: true},
		{name: "request ID only", request: []string{"1"}, wantErr: true},
		{name: "empty client ID", client: []string{""}, request: []string{"1"}, wantErr: true},
		{name: "client ID too long", client: []string{long + "c"}, request: []string{"1"}, wantErr: true},
		{name: "client ID with a space", client: []string{"a b"}, request: []string{"1"}, wantErr: true},
		{name: "client ID with a control character", client: []string{"a\x01b"}, request: []string{"1"}, wantErr: true},
		{name: "client ID with a non-ASCII byte", client: []string{"caf\xc3\xa9"}, request: []string{"1"}, wantErr: true},
		{name: "client ID twice", client: []string{"c", "c"}, request: []string{"1"}, wantErr: true},
		{name: "request ID twice", client: []string{"c"}, request: []string{"1", "1"}, wantErr: true},
		{name: "empty request ID", client: []string{"c"}, request: []string{""}, wantErr: true},
		{name: "request ID zero", client: []string{"c"}, request: []string{"0"}, wantErr: true},
		{name: "negative request ID", client: []string{"c"}, request: []string{"-1"}, wantErr: true},
		{name: "signed request ID", client: []string{"c"}, request: []string{"+1"}, wantErr: true},
		{name: "request ID not a number", client: []string{"c"}, request: []string{"abc"}, wantErr: true},
		{name: "hexadecimal request ID", client: []string{"c"}, request: []string{"0x10"}, wantErr: true},
		{name: "request ID overflows 64 bits", client: []string{"c"}, request: []string{"18446744073709551616"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := http.Header{}
			for _, v := range tt.client {
				h.Add(clientIDHeader, v)
			}
			for _, v := range tt.request {
				h.Add(requestIDHeader, v)
			}
			got, err := parseRequestIDs(h)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseRequestIDs error = %v, want error: %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("parseRequestIDs = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestHTTPWriteWithRequestIDs checks what a PUT or DELETE proposes with and
// without the request headers, and that a malformed set of headers is a 400
// that proposes nothing, on either method.
func TestHTTPWriteWithRequestIDs(t *testing.T) {
	put, del := store.EncodePut("k", "v"), store.EncodeDelete("k")
	tests := []struct {
		name     string
		headers  []string
		wantCode int
		wantPut  []byte // what a PUT proposes; nil if nothing
		wantDel  []byte // what a DELETE proposes; nil if nothing
	}{
		{"no headers", nil, 204, put, del},
		{"both headers", []string{clientIDHeader, "c1", requestIDHeader, "3"}, 204,
			store.EncodeRequest("c1", 3, put), store.EncodeRequest("c1", 3, del)},
		{"client ID only", []string{clientIDHeader, "c1"}, 400, nil, nil},
		{"request ID only", []string{requestIDHeader, "3"}, 400, nil, nil},
		{"client ID twice", []string{clientIDHeader, "c1", clientIDHeader, "c2", requestIDHeader, "3"}, 400, nil, nil},
		{"client ID with a space", []string{clientIDHeader, "a b", requestIDHeader, "3"}, 400, nil, nil},
		{"empty client ID", []string{clientIDHeader, "", requestIDHeader, "3"}, 400, nil, nil},
		{"client ID too long", []string{clientIDHeader, strings.Repeat("c", maxClientIDBytes+1), requestIDHeader, "3"}, 400, nil, nil},
		{"request ID zero", []string{clientIDHeader, "c1", requestIDHeader, "0"}, 400, nil, nil},
		{"request ID not a number", []string{clientIDHeader, "c1", requestIDHeader, "x"}, 400, nil, nil},
	}
	for _, tt := range tests {
		for _, method := range []string{"PUT", "DELETE"} {
			t.Run(tt.name+" "+method, func(t *testing.T) {
				node := &stubNode{proposeOK: true}
				srv := httptest.NewServer(newHandler(store.New(), node, nil))
				defer srv.Close()
				body, want := "v", tt.wantPut
				if method == "DELETE" {
					body, want = "", tt.wantDel
				}
				if code, _ := doWith(t, http.DefaultClient, method, srv.URL+"/kv/k", body, tt.headers...); code != tt.wantCode {
					t.Errorf("status %d, want %d", code, tt.wantCode)
				}
				switch {
				case want == nil && len(node.proposed) != 0:
					t.Errorf("proposed %q, want nothing", node.proposed)
				case want != nil && (len(node.proposed) != 1 || !bytes.Equal(node.proposed[0], want)):
					t.Errorf("proposed %q, want %q", node.proposed, [][]byte{want})
				}
			})
		}
	}
}

// TestHTTPWriteRequestIDsCheckedBeforeLeader checks that a malformed request
// is a 400 even on a node that would redirect it, so a client learns its
// mistake before it follows the redirect.
func TestHTTPWriteRequestIDsCheckedBeforeLeader(t *testing.T) {
	node := &stubNode{status: raft.Status{ID: "n1", LeaderID: "n2"}}
	srv := httptest.NewServer(newHandler(store.New(), node, map[string]string{"n2": "http://10.0.0.2:8080"}))
	defer srv.Close()
	if code, _ := doWith(t, noRedirectClient(), "PUT", srv.URL+"/kv/k", "v", clientIDHeader, "c1"); code != http.StatusBadRequest {
		t.Errorf("malformed PUT on a follower: status %d, want 400", code)
	}
	if code, _ := doWith(t, noRedirectClient(), "PUT", srv.URL+"/kv/k", "v", clientIDHeader, "c1", requestIDHeader, "1"); code != http.StatusTemporaryRedirect {
		t.Errorf("well-formed PUT on a follower: status %d, want 307", code)
	}
}

// TestHTTPReadIgnoresRequestIDs checks that GET does not look at the headers:
// a read has no effect to repeat, so it needs no request ID.
func TestHTTPReadIgnoresRequestIDs(t *testing.T) {
	node := &stubNode{proposeOK: true}
	srv := httptest.NewServer(newHandler(store.New(), node, nil))
	defer srv.Close()
	if code, _ := doWith(t, http.DefaultClient, "GET", srv.URL+"/kv/k", "", clientIDHeader, "c1"); code != http.StatusNotFound {
		t.Errorf("GET with only a client ID: status %d, want 404 (not found, not a 400)", code)
	}
}

// TestHTTPRetryAppliedOnce runs the sequence D020 is about on a real node,
// with and without IDs: x=1, then x=2 from someone else, then the retry of the
// first write. A second sequence does the same with a delete, which has its
// own handler.
func TestHTTPRetryAppliedOnce(t *testing.T) {
	url, s := startSingleNode(t)
	c := http.DefaultClient
	// send issues one write. With IDs, client a's request 1 is sent twice and
	// client b sends its own.
	send := func(method, key, body, client, request string, withIDs bool) {
		t.Helper()
		var h []string
		if withIDs {
			h = []string{clientIDHeader, client, requestIDHeader, request}
		}
		if code, _ := doWith(t, c, method, url+"/kv/"+key, body, h...); code != http.StatusNoContent {
			t.Fatalf("%s %s=%s: status %d, want 204", method, key, body, code)
		}
	}
	for _, withIDs := range []bool{true, false} {
		key := map[bool]string{true: "with", false: "without"}[withIDs]
		send("PUT", key, "1", "a", "1", withIDs)
		send("PUT", key, "2", "b", "1", withIDs)
		send("PUT", key, "1", "a", "1", withIDs) // the retry
	}
	if v, _ := s.Get("with"); v != "2" {
		t.Errorf("with IDs: the retry changed the value to %q, want it to stay \"2\"", v)
	}
	if v, _ := s.Get("without"); v != "1" {
		t.Errorf("without IDs: value %q, want \"1\": the retry is a new command that undoes b's write", v)
	}

	// A retried delete must not remove a value written after the first one.
	for _, withIDs := range []bool{true, false} {
		key := map[bool]string{true: "del-with", false: "del-without"}[withIDs]
		send("DELETE", key, "", "a", "2", withIDs)
		send("PUT", key, "3", "b", "2", withIDs)
		send("DELETE", key, "", "a", "2", withIDs) // the retry
	}
	if v, err := s.Get("del-with"); err != nil || v != "3" {
		t.Errorf("with IDs: Get = (%q, %v) after the retried delete, want \"3\"", v, err)
	}
	if _, err := s.Get("del-without"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("without IDs: Get err = %v, want ErrNotFound: the retried delete is a new command", err)
	}
}
