package fakeclock

import (
	"slices"
	"testing"
	"time"
)

func TestStallableFollowsTheClockUntilStalled(t *testing.T) {
	c := New(epoch)
	s := NewStallable(c)
	var ran []string
	s.AfterFunc(10*time.Millisecond, func() { ran = append(ran, "a") })
	c.Advance(10 * time.Millisecond)
	if !slices.Equal(ran, []string{"a"}) {
		t.Fatalf("ran %v, want [a]: an unstalled process runs its timers when they are due", ran)
	}
	if got, want := s.Now(), epoch.Add(10*time.Millisecond); !got.Equal(want) {
		t.Errorf("Now() = %v, want %v", got, want)
	}
}

func TestStalledProcessHoldsItsTimersAndItsTime(t *testing.T) {
	c := New(epoch)
	s := NewStallable(c)
	c.Advance(5 * time.Millisecond)
	s.Stall()
	s.Stall() // no change

	var ran []string
	stop := s.AfterFunc(10*time.Millisecond, func() { ran = append(ran, "held") })
	cancelled := s.AfterFunc(20*time.Millisecond, func() { ran = append(ran, "cancelled") })
	if !cancelled() {
		t.Fatal("stop of a timer that was not due returned false")
	}
	c.Advance(time.Second)

	if len(ran) != 0 {
		t.Errorf("ran %v while stalled, want nothing", ran)
	}
	if got, want := s.Now(), epoch.Add(5*time.Millisecond); !got.Equal(want) {
		t.Errorf("Now() while stalled = %v, want the time of the stall, %v", got, want)
	}
	if stop() {
		t.Error("stop of a held callback returned true, want false as for a timer that has fired")
	}

	s.Resume()
	if !slices.Equal(ran, []string{"held"}) {
		t.Errorf("ran %v after Resume, want [held]", ran)
	}
	if got, want := s.Now(), epoch.Add(time.Second+5*time.Millisecond); !got.Equal(want) {
		t.Errorf("Now() after Resume = %v, want the clock's, %v", got, want)
	}
	s.Resume() // no change
	if len(ran) != 1 {
		t.Errorf("ran %v after a second Resume, want each callback once", ran)
	}
}

func TestResumeRunsHeldCallbacksInOrderAndAStallInOneHoldsTheRest(t *testing.T) {
	c := New(epoch)
	s := NewStallable(c)
	s.Stall()
	var ran []string
	s.AfterFunc(20*time.Millisecond, func() { ran = append(ran, "second"); s.Stall() })
	s.AfterFunc(10*time.Millisecond, func() { ran = append(ran, "first") })
	s.AfterFunc(30*time.Millisecond, func() { ran = append(ran, "third") })
	c.Advance(time.Second)

	s.Resume()
	if want := []string{"first", "second"}; !slices.Equal(ran, want) {
		t.Fatalf("ran %v, want %v: the callback that stalled the process again holds the one after it", ran, want)
	}
	s.Resume()
	if want := []string{"first", "second", "third"}; !slices.Equal(ran, want) {
		t.Errorf("ran %v, want %v", ran, want)
	}
}
