package schedule

import (
	"sync"
	"time"
)

type Timer interface {
	C() <-chan time.Time
	Reset(time.Duration)
	Stop()
}

type Clock interface {
	Now() time.Time
	NewTimer(time.Duration) Timer
}

type SystemClock struct{}

func (SystemClock) Now() time.Time {
	return time.Now()
}

func (SystemClock) NewTimer(delay time.Duration) Timer {
	return wallTimer{time.NewTimer(delay)}
}

type wallTimer struct {
	timer *time.Timer
}

func (t wallTimer) C() <-chan time.Time {
	return t.timer.C
}

func (t wallTimer) Reset(delay time.Duration) {
	t.timer.Reset(delay)
}

func (t wallTimer) Stop() {
	t.timer.Stop()
}

// ManualClock advances when its caller advances the clock, never on a wall
// timer. Timers are removed from the active set when fired or stopped.
type ManualClock struct {
	mu     sync.Mutex
	now    time.Time
	active map[*manualTimer]struct{}
}

func NewManualClock(now time.Time) *ManualClock {
	return &ManualClock{now: now, active: make(map[*manualTimer]struct{})}
}

func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *ManualClock) NewTimer(delay time.Duration) Timer {
	timer := &manualTimer{owner: c, tick: make(chan time.Time, 1)}
	timer.Reset(delay)
	return timer
}

func (c *ManualClock) Advance(delta time.Duration) {
	if delta < 0 {
		panic("manual clock cannot move backwards")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(delta)
	for timer := range c.active {
		if !timer.at.After(c.now) {
			timer.fire()
		}
	}
}

type manualTimer struct {
	owner *ManualClock
	at    time.Time
	tick  chan time.Time
}

func (t *manualTimer) C() <-chan time.Time {
	return t.tick
}

func (t *manualTimer) Reset(delay time.Duration) {
	c := t.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	t.drain()
	t.at = c.now.Add(delay)
	c.active[t] = struct{}{}
	if delay <= 0 {
		t.fire()
	}
}

func (t *manualTimer) Stop() {
	c := t.owner
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.active, t)
	t.drain()
}

func (t *manualTimer) fire() {
	delete(t.owner.active, t)
	t.tick <- t.owner.now
}

func (t *manualTimer) drain() {
	select {
	case <-t.tick:
	default:
	}
}

type Alarm struct {
	clock Clock
	timer Timer
	armed time.Time
}

func NewAlarm(clock Clock) *Alarm {
	return &Alarm{clock: clock}
}

func (a *Alarm) Arm(at time.Time) <-chan time.Time {
	if at.IsZero() {
		a.Stop()
		return nil
	}
	if a.timer == nil {
		a.timer = a.clock.NewTimer(at.Sub(a.clock.Now()))
	} else if !at.Equal(a.armed) {
		a.timer.Reset(at.Sub(a.clock.Now()))
	}
	a.armed = at
	return a.timer.C()
}

func (a *Alarm) Fired() {
	a.armed = time.Time{}
}

func (a *Alarm) Stop() {
	if a.timer != nil {
		a.timer.Stop()
	}
	a.armed = time.Time{}
}
