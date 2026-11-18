package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DanteKG05/kvraft/internal/store"
)

func TestHTTPRoundTrip(t *testing.T) {
	srv := httptest.NewServer(newHandler(store.New()))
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
