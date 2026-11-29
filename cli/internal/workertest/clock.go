package workertest

import (
	"sync"
	"time"
)

// Clock is a clock that only moves when it's told to. Its timers fire
// from Advance, each on a goroutine of its own, as time.AfterFunc's do,
// and Advance returns once they've all returned.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*Timer
}

// NewClock returns a clock stopped at an arbitrary moment.
func NewClock() *Clock {
	return &Clock{now: time.Unix(1_700_000_000, 0)}
}

// Now is the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// AfterFunc calls f once the clock has been advanced by d.
func (c *Clock) AfterFunc(d time.Duration, f func()) *Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &Timer{clock: c, f: f, at: c.now.Add(d), active: true}
	c.timers = append(c.timers, t)
	return t
}

// Advance moves the clock on by d, fires every timer that falls due, and
// waits for them.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var due, kept []*Timer
	for _, t := range c.timers {
		if !t.at.After(c.now) {
			t.active = false
			due = append(due, t)
		} else {
			kept = append(kept, t)
		}
	}
	c.timers = kept
	c.mu.Unlock()
	var wg sync.WaitGroup
	for _, t := range due {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.f()
		}()
	}
	wg.Wait()
}

// Pending is how many timers are waiting to fire.
func (c *Clock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// Timer is one of a Clock's timers. It has *time.Timer's Stop and Reset.
type Timer struct {
	clock  *Clock
	f      func()
	at     time.Time
	active bool
}

// Stop prevents the timer from firing, and reports whether it would have.
func (t *Timer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	was := t.active
	t.active = false
	t.clock.remove(t)
	return was
}

// remove drops a timer from those waiting. The lock must be held.
func (c *Clock) remove(t *Timer) {
	for i, other := range c.timers {
		if other == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			return
		}
	}
}

// Reset makes the timer fire d from now, and reports whether it was
// still to fire.
func (t *Timer) Reset(d time.Duration) bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	was := t.active
	t.at = c.now.Add(d)
	if !was {
		t.active = true
		c.timers = append(c.timers, t)
	}
	return was
}
