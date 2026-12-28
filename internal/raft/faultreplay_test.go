package raft_test

import (
	"log/slog"
	"maps"
	"testing"

	"github.com/DanteKG05/kvraft/internal/store"
)

// TestReplayAppliedMatchesStore pins the session rule that the fault
// schedules' replay (replayApplied, D042) and Store.Apply both state (D020),
// on logs written by hand, so that a break in either is found whichever seeds
// the schedules draw. Each case feeds the same entries to the replay and to a
// real store, and expects both to hold want and the replay to count twice
// requests that are in more than one entry.
func TestReplayAppliedMatchesStore(t *testing.T) {
	put := func(client string, request uint64, key, value string) []byte {
		return store.EncodeRequest(client, request, store.EncodePut(key, value))
	}
	del := func(client string, request uint64, key string) []byte {
		return store.EncodeRequest(client, request, store.EncodeDelete(key))
	}
	for _, tc := range []struct {
		name  string
		cmds  [][]byte
		want  map[string]string
		twice int
	}{
		{"no requests", [][]byte{store.EncodePut("a", "1"), nil, store.EncodePut("a", "2")}, map[string]string{"a": "2"}, 0},
		{"a retry right behind the request", [][]byte{put("c1", 1, "a", "v1"), put("c1", 1, "a", "v1")}, map[string]string{"a": "v1"}, 1},
		{
			// The copy must not undo c2's write: the case D020 exists for.
			"a retry after another client's write",
			[][]byte{put("c1", 1, "a", "v1"), put("c2", 1, "a", "v2"), put("c1", 1, "a", "v1")},
			map[string]string{"a": "v2"}, 1,
		},
		{
			"a retry of a delete after a later put",
			[][]byte{del("c1", 1, "a"), put("c2", 1, "a", "v2"), del("c1", 1, "a")},
			map[string]string{"a": "v2"}, 1,
		},
		{
			"a late copy of an earlier request is skipped",
			[][]byte{put("c1", 1, "a", "v1"), put("c1", 2, "a", "v2"), put("c1", 1, "a", "v1")},
			map[string]string{"a": "v2"}, 1,
		},
		{
			"a request ID of another client is a new request",
			[][]byte{put("c1", 1, "a", "v1"), put("c2", 1, "b", "v2")},
			map[string]string{"a": "v1", "b": "v2"}, 0,
		},
		{
			"three copies",
			[][]byte{put("c1", 3, "a", "v3"), put("c2", 1, "a", "v4"), put("c1", 3, "a", "v3"), put("c1", 3, "a", "v3")},
			map[string]string{"a": "v4"}, 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var applied []appliedEntry
			kv := store.NewWithLogger(slog.New(slog.DiscardHandler))
			for i, cmd := range tc.cmds {
				applied = append(applied, appliedEntry{index: i + 1, cmd: string(cmd)})
				kv.Apply(i+1, cmd)
			}
			got, twice, err := replayApplied(applied)
			if err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(got, tc.want) || twice != tc.twice {
				t.Errorf("replay = %v with %d requests in two entries, want %v with %d", got, twice, tc.want, tc.twice)
			}
			for _, key := range []string{"a", "b"} {
				v, err := kv.Get(key)
				w, found := tc.want[key]
				if (err == nil) != found || v != w {
					t.Errorf("store holds %q (err %v) under %q, want %q (found %v)", v, err, key, w, found)
				}
			}
		})
	}
}
