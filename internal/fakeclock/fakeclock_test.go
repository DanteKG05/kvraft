package fakeclock

import (
	"slices"
	"testing"
	"time"
)

var epoch = time.Unix(1000, 0)

func TestNowAndAdvance(t *testing.T) {
	c := New(epoch)
	if got := c.Now(); !got.Equal(epoch) {
		t.Fatalf("Now() = %v, want %v", got, epoch)
	}
	c.Advance(3 * time.Second)
	if got, want := c.Now(), epoch.Add(3*time.Second); !got.Equal(want) {
		t.Errorf("Now() after Advance(3s) = %v, want %v", got, want)
	}
	c.Advance(0)
	if got, want := c.Now(), epoch.Add(3*time.Second); !got.Equal(want) {
		t.Errorf("Now() after Advance(0) = %v, want %v", got, want)
	}
}

func TestAdvanceRunsDueCallbacksInOrder(t *testing.T) {
	c := New(epoch)
	var ran []string
	// at records the callback's name and the time it saw.
	at := func(name string) func() {
		return func() { ran = append(ran, name+"@"+c.Now().Sub(epoch).String()) }
	}
	c.AfterFunc(30*time.Millisecond, at("c"))
	c.AfterFunc(10*time.Millisecond, at("a"))
	c.AfterFunc(20*time.Millisecond, at("b1"))
	c.AfterFunc(20*time.Millisecond, at("b2")) // same deadline: runs after b1
	c.AfterFunc(40*time.Millisecond, at("d"))

	c.Advance(9 * time.Millisecond)
	if len(ran) != 0 {
		t.Fatalf("callbacks ran before their deadline: %v", ran)
	}
	c.Advance(21 * time.Millisecond) // now 30ms: c is due exactly
	want := []string{"a@10ms", "b1@20ms", "b2@20ms", "c@30ms"}
	if !slices.Equal(ran, want) {
		t.Errorf("ran %v, want %v", ran, want)
	}
	if got, want := c.Now(), epoch.Add(30*time.Millisecond); !got.Equal(want) {
		t.Errorf("Now() = %v, want %v", got, want)
	}
}

func TestCallbacksScheduledDuringAdvance(t *testing.T) {
	c := New(epoch)
	var ran []time.Duration
	var tick func()
	tick = func() {
		ran = append(ran, c.Now().Sub(epoch))
		c.AfterFunc(10*time.Millisecond, tick) // reschedules itself
	}
	c.AfterFunc(10*time.Millisecond, tick)

	c.Advance(35 * time.Millisecond)
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}
	if !slices.Equal(ran, want) {
		t.Errorf("ran at %v, want %v", ran, want)
	}
	if next, ok := c.Next(); !ok || !next.Equal(epoch.Add(40*time.Millisecond)) {
		t.Errorf("Next() = (%v, %v), want (epoch+40ms, true)", next, ok)
	}
}

func TestStop(t *testing.T) {
	c := New(epoch)
	ran := false
	stop := c.AfterFunc(time.Second, func() { ran = true })
	if !stop() {
		t.Error("first stop() = false, want true")
	}
	if stop() {
		t.Error("second stop() = true, want false")
	}
	c.Advance(2 * time.Second)
	if ran {
		t.Error("stopped callback ran")
	}

	stop = c.AfterFunc(time.Second, func() {})
	c.Advance(time.Second)
	if stop() {
		t.Error("stop() after the callback ran = true, want false")
	}
}

func TestNextAndAdvanceToNext(t *testing.T) {
	c := New(epoch)
	if _, ok := c.Next(); ok {
		t.Error("Next() on an empty clock reported a deadline")
	}
	if c.AdvanceToNext() {
		t.Error("AdvanceToNext() on an empty clock = true")
	}
	if !c.Now().Equal(epoch) {
		t.Errorf("AdvanceToNext with nothing pending moved the clock to %v", c.Now())
	}

	var ran []string
	c.AfterFunc(20*time.Millisecond, func() { ran = append(ran, "late") })
	c.AfterFunc(5*time.Millisecond, func() { ran = append(ran, "early1") })
	c.AfterFunc(5*time.Millisecond, func() { ran = append(ran, "early2") })

	if next, ok := c.Next(); !ok || !next.Equal(epoch.Add(5*time.Millisecond)) {
		t.Errorf("Next() = (%v, %v), want (epoch+5ms, true)", next, ok)
	}
	if !c.AdvanceToNext() {
		t.Fatal("AdvanceToNext() = false with callbacks pending")
	}
	if want := []string{"early1", "early2"}; !slices.Equal(ran, want) {
		t.Errorf("ran %v, want %v (both callbacks due at the earliest deadline)", ran, want)
	}
	if got, want := c.Now(), epoch.Add(5*time.Millisecond); !got.Equal(want) {
		t.Errorf("Now() = %v, want %v", got, want)
	}
}

func TestOverdueCallbackDoesNotMoveTimeBackwards(t *testing.T) {
	c := New(epoch)
	c.Advance(time.Second)
	var saw time.Time
	c.AfterFunc(-time.Minute, func() { saw = c.Now() })
	if next, _ := c.Next(); !next.Before(c.Now()) {
		t.Fatalf("Next() = %v, want a deadline before Now() %v", next, c.Now())
	}
	c.AdvanceToNext()
	if want := epoch.Add(time.Second); !saw.Equal(want) || !c.Now().Equal(want) {
		t.Errorf("callback saw %v and Now() is %v, want both %v", saw, c.Now(), want)
	}
}

func TestAdvanceNegativePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Advance(-1) did not panic")
		}
	}()
	New(epoch).Advance(-1)
}
