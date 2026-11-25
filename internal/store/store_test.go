package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

// put and del apply the command for the next index, the way the apply loop
// does, so tests change the store only through Apply.
func put(s *Store, k, v string) { s.Apply(s.LastApplied()+1, EncodePut(k, v)) }
func del(s *Store, k string)    { s.Apply(s.LastApplied()+1, EncodeDelete(k)) }

func TestPutGetDelete(t *testing.T) {
	s := New()

	if _, err := s.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on empty store: want ErrNotFound, got %v", err)
	}

	put(s, "a", "1")
	if v, err := s.Get("a"); err != nil || v != "1" {
		t.Fatalf("Get after Put: want (1, nil), got (%q, %v)", v, err)
	}

	put(s, "a", "2")
	if v, _ := s.Get("a"); v != "2" {
		t.Fatalf("overwrite: want 2, got %q", v)
	}

	del(s, "a")
	if _, err := s.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete: want ErrNotFound, got %v", err)
	}

	del(s, "missing") // must not panic
	if got := s.LastApplied(); got != 4 {
		t.Errorf("LastApplied = %d, want 4: every change went through Apply", got)
	}
}

// TestConcurrentAccess has readers run while Apply writes, as in the
// server: the apply loop is the one writer and HTTP handlers read.
func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Get(fmt.Sprintf("k%d", i))
			_ = s.Len()
			_ = s.LastApplied()
		}()
	}
	for i := range 50 {
		k := fmt.Sprintf("k%d", i)
		s.Apply(i+1, EncodePut(k, k))
	}
	wg.Wait()
	if s.Len() != 50 {
		t.Fatalf("want 50 keys, got %d", s.Len())
	}
}
