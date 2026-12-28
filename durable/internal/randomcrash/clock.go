//go:build unix

package main

import (
	"context"
	"math"
	"sync"
	"time"
)

// clockStep is how far the wall clock can move at once without an effect on a check. The store
// rounds its times to milliseconds.
const clockStep = time.Millisecond

// wallClock compares the wall clock with the monotonic clock. The queue stores times of the wall
// clock, so the model cannot judge a round in which that clock was set.
type wallClock struct {
	began time.Time

	mu        sync.Mutex
	last      time.Duration // how far the wall clock was ahead at the last look
	low, high time.Duration
	moved     time.Duration // the largest step, or 0
}

func newWallClock() *wallClock {
	c := &wallClock{began: time.Now()}
	c.last = c.ahead()
	c.low, c.high = c.last, c.last
	return c
}

// ahead returns how far the wall clock has moved ahead of the monotonic one. Go reads the wall
// clock first, so a pause between the two readings can only make a result smaller.
func (c *wallClock) ahead() time.Duration {
	most := time.Duration(math.MinInt64)
	for range 5 {
		now := time.Now()
		most = max(most, now.Round(0).Sub(c.began.Round(0))-now.Sub(c.began))
	}
	return most
}

// step looks at the clocks and returns the largest step so far, or 0.
func (c *wallClock) step() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.ahead()
	step := now - c.last
	if step.Abs() > max(clockStep, c.moved.Abs()) {
		c.moved = step
	}
	c.last, c.low, c.high = now, min(c.low, now), max(c.high, now)
	return c.moved
}

func (c *wallClock) watch(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.step()
		}
	}
}

// slack covers rounding between the wall clock of the log and the monotonic clock of the queue, and
// the slow drift between the two.
func (c *wallClock) slack() int64 {
	c.step()
	c.mu.Lock()
	defer c.mu.Unlock()
	return int64(clockStep + c.high - c.low)
}
