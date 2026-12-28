//go:build unix

package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

func isClosed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}

func chance(rng *rand.Rand, percent int) bool { return rng.IntN(100) < percent }

func (c *child) isHeld(current attempt) {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	c.holding[current.record] = current
}

func (c *child) isOver(current attempt) {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	if c.holding[current.record].token == current.token {
		delete(c.holding, current.record)
	}
}

func (c *child) holderOf(ref recordRef) (attempt, bool) {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	current, ok := c.holding[ref]
	return current, ok
}

func (c *child) anyHeld() (recordRef, bool) {
	c.heldMu.Lock()
	defer c.heldMu.Unlock()
	for ref := range c.holding {
		return ref, true
	}
	return recordRef{}, false
}

// cancelLocked needs the lock of ref. The log shows whether the channel of the current delivery was
// closed right after the call.
func (c *child) cancelLocked(ctx context.Context, ref recordRef) {
	event := Event{Command: "cancel", Records: []recordRef{ref}}
	c.do(event, func(result *Event) (durable.Decision, error) {
		canceled, err := c.queue.Cancel(ctx, ref.durableID())
		result.Held = canceled.Held
		if err != nil && errors.Is(context.Cause(ctx), worker.ErrCanceled) {
			result.Cause = "canceled"
		}
		if current, ok := c.holderOf(ref); ok {
			result.Tokens = []int32{current.token}
			result.watched = []durable.Delivery{current.delivery}
		}
		return canceled.Decision, err
	})
}

// cancelOwn cancels a record as its holder does, with a context that the Cancel itself ends.
func (c *child) cancelOwn(current attempt) {
	defer c.lock(current.record)()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-current.delivery.Canceled():
			cancel(worker.ErrCanceled)
		case <-stop:
		}
	}()
	c.cancelLocked(ctx, current.record)
}

// maybeCancel cancels a held record in some of the calls, as its holder or as someone else.
func (c *child) maybeCancel(rng *rand.Rand, current attempt) {
	if !chance(rng, c.session.Cancels) {
		return
	}
	if rng.IntN(2) == 0 {
		c.cancelOwn(current)
		return
	}
	c.change(rng, "cancel", current.record)
}

// crowd sends commands for one record that their caller soon gives up on, so that several of them
// can meet in one group. The caller must hold the lock of ref.
func (c *child) crowd(rng *rand.Rand, ref recordRef) {
	for range 2 + rng.IntN(3) {
		ctx, cancel := hasty(rng)
		c.changeLocked(ctx, pick(rng, "cancel", "cancel", "drop", "retrynow"), ref)
		cancel()
	}
}

func hasty(rng *rand.Rand) (context.Context, context.CancelFunc) {
	limit := time.Duration(rng.IntN(400)) * time.Microsecond
	return context.WithTimeout(context.Background(), limit)
}

// cancelSome cancels a record in any state, and often one that is held.
func (c *child) cancelSome(rng *rand.Rand, ref recordRef) {
	if chosen, ok := c.anyHeld(); ok && rng.IntN(3) > 0 {
		ref = chosen
	}
	if rng.IntN(3) > 0 {
		c.change(rng, "cancel", ref)
		return
	}
	defer c.lock(ref)()
	c.crowd(rng, ref)
}

// watchCancel is what a handler does with a Cancel. It sometimes makes or awaits one, and it checks
// that its context ends with the channel of the delivery.
func (c *child) watchCancel(ctx context.Context, rng *rand.Rand, current attempt) {
	if chance(rng, c.session.Cancels) {
		func() {
			defer c.lock(current.record)()
			c.cancelLocked(ctx, current.record)
		}()
	}
	if chance(rng, c.session.Cancels) {
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(rng.IntN(15)) * time.Millisecond):
		}
	}
	if isClosed(current.delivery.Canceled()) {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			c.wrong(current.record, "the context outlived a Cancel")
		}
	}
	if errors.Is(context.Cause(ctx), worker.ErrCanceled) && !isClosed(current.delivery.Canceled()) {
		c.wrong(current.record, "ErrCanceled without a closed channel")
	}
}

// leaveCanceled keeps canceled records until the session ends, so that only the next Open can end
// them. In a session with worker.Run, their handlers still run.
func (c *child) leaveCanceled(rng *rand.Rand) {
	if c.session.Cancels == 0 {
		return
	}
	if !c.session.Worker {
		// A timeout or a stop only means that there is less to keep.
		kept, _ := c.receiveFor(20*time.Millisecond, c.some(rng))
		for _, current := range kept[:min(len(kept), 3)] {
			c.change(rng, "cancel", current.record)
		}
		return
	}
	for range 3 {
		if ref, ok := c.anyHeld(); ok {
			c.change(rng, "cancel", ref)
		}
	}
}

// logChannels shows the channels of many deliveries after the queue is closed.
func (c *child) logChannels() {
	c.recentMu.Lock()
	defer c.recentMu.Unlock()
	event := Event{Kind: "channels"}
	for _, current := range c.recent {
		event.Records = append(event.Records, current.record)
		event.Tokens = append(event.Tokens, current.token)
		event.watched = append(event.watched, current.delivery)
	}
	c.log(event)
}
