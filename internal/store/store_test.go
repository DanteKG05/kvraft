package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestPutGetDelete(t *testing.T) {
	s := New()

	if _, err := s.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on empty store: want ErrNotFound, got %v", err)
	}

	s.Put("a", "1")
	if v, err := s.Get("a"); err != nil || v != "1" {
		t.Fatalf("Get after Put: want (1, nil), got (%q, %v)", v, err)
	}

	s.Put("a", "2")
	if v, _ := s.Get("a"); v != "2" {
		t.Fatalf("overwrite: want 2, got %q", v)
	}

	s.Delete("a")
	if _, err := s.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete: want ErrNotFound, got %v", err)
	}

	s.Delete("missing") // must not panic
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			k := fmt.Sprintf("k%d", i)
			s.Put(k, k)
			_, _ = s.Get(k)
		}(i)
	}
	wg.Wait()
	if s.Len() != 50 {
		t.Fatalf("want 50 keys, got %d", s.Len())
	}
}
