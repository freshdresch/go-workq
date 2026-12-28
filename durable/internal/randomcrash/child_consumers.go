//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

// some returns how many records to ask for, which can be more than one Receive returns.
func (c *child) some(rng *rand.Rand) int {
	return 1 + rng.IntN(int(c.session.Runtime.Delivery.ReceiveItems)+1)
}

func (c *child) receive(ctx context.Context, most int) ([]attempt, error) {
	serial := c.serial.Add(1)
	began := time.Now()
	c.log(Event{Kind: "recv", Serial: serial, Began: began.UnixNano()})
	deliveries, err := c.queue.Receive(ctx, most)
	returned := time.Now()
	if allowed := int(c.session.Runtime.Delivery.ReceiveItems); len(deliveries) > min(most, allowed) {
		c.wrong(refOf(deliveries[0].ID), "a Receive of %d returned %d with ReceiveItems of %d",
			most, len(deliveries), allowed)
	}
	var taken []attempt
	for _, delivery := range deliveries {
		taken = append(taken, c.got(delivery, began, returned))
	}
	c.log(Event{Kind: "recvd", Serial: serial, Code: code(err), Text: text(err)})
	for _, current := range taken {
		c.peek(current, returned)
	}
	return taken, err
}

// got logs a delivery. The queue chose the record between the two times.
func (c *child) got(delivery durable.Delivery, began, returned time.Time) attempt {
	session := &c.session
	current := attempt{record: refOf(delivery.ID), delivery: delivery, token: c.serial.Add(1)}
	variant := -1
	for candidate := range 2 {
		codec, payload := content(
			session.Content, session.Jobs, session.MaxPayload, current.record, candidate,
		)
		if codec == delivery.Codec && bytes.Equal(payload, delivery.Payload) {
			variant = candidate
		}
	}
	event := Event{
		Kind: "got", Serial: current.token, Records: []recordRef{current.record},
		Variants: []int{variant}, Maximums: []int{int(delivery.MaxAttempts)},
		Attempt: int(delivery.Attempt), Began: began.UnixNano(), At: returned.UnixNano(),
		Since:   []int64{millis(delivery.ReadyAt)},
		RunAt:   []int64{millis(delivery.RunAt)},
		watched: []durable.Delivery{delivery},
	}
	c.log(event)
	c.isHeld(current) // The model must know the attempt before a Cancel shows its channel.
	c.remember(current)
	return current
}

func (c *child) remember(current attempt) {
	const most = 200
	c.recentMu.Lock()
	defer c.recentMu.Unlock()
	if len(c.recent) < most {
		c.recent = append(c.recent, current)
		return
	}
	c.recent[rand.IntN(most)] = current
}

// peek logs the time at which the queue says that it chose a record, for a stronger check.
func (c *child) peek(current attempt, returned time.Time) {
	if !c.session.Peek {
		return
	}
	found, err := c.queue.LookupRecord(context.Background(), current.delivery.ID)
	if err != nil || !found.Held || found.LimitName == "" {
		return
	}
	if found.HeldSince.After(returned) {
		return // Another goroutine ended this attempt, and a later one is held.
	}
	c.log(Event{Kind: "since", Serial: current.token, At: found.HeldSince.UnixNano()})
}

// consume receives and reports until the queue or ctx ends.
func (c *child) consume(ctx context.Context, rng *rand.Rand) {
	slow := rng.IntN(3) == 0
	for {
		if slow { // Loaded records then wait, so Drop can compete with Receive for them.
			time.Sleep(time.Duration(rng.IntN(12)) * time.Millisecond)
		}
		attempts, err := c.receiveSome(ctx, rng)
		if err != nil {
			if ctx.Err() != nil || code(err) != "canceled" {
				return
			}
			continue
		}
		c.useTime(rng)
		for _, current := range attempts {
			c.maybeCancel(rng, current)
		}

		keeps := rng.IntN(60) == 0 || len(attempts) > 40 && rng.IntN(3) == 0
		if keeps && c.session.Leak && !c.tidy.Load() {
			continue
		}
		c.settleAll(rng, attempts)
	}
}

func (c *child) settleAll(rng *rand.Rand, attempts []attempt) {
	for len(attempts) > 0 {
		count := 1
		if rng.IntN(2) == 0 {
			count = min(len(attempts), int(c.session.Runtime.Batches.AckItems))
		}
		c.settled(rng, attempts[:count]...)
		attempts = attempts[count:]
	}
}

func (c *child) receiveSome(ctx context.Context, rng *rand.Rand) ([]attempt, error) {
	if rng.IntN(6) == 0 && !c.tidy.Load() {
		limit := time.Duration(rng.IntN(20)) * time.Millisecond
		limited, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		return c.receive(limited, c.some(rng))
	}
	return c.receive(ctx, c.some(rng))
}

// useTime sometimes holds a record for longer, so that equal work arrives meanwhile.
func (c *child) useTime(rng *rand.Rand) {
	if rng.IntN(3) == 0 {
		time.Sleep(time.Duration(rng.IntN(4)) * time.Millisecond)
	}
	if c.session.Jobs > 0 && rng.IntN(4) == 0 {
		time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond)
	}
}

// pool is one use of worker.Run.
type pool struct {
	*child
	timeout, stopTimeout time.Duration
	run                  int32 // the Serial of the current worker.Run
	began                time.Time
	// reports has the poolReport of each attempt by the channel of its delivery, because a Failure
	// has no token.
	reports sync.Map
	// outcomes has the poolOutcome of each attempt by the same channel, until OnAttempt gets it.
	outcomes sync.Map
	attempts atomic.Int32 // the calls of OnAttempt
}

type poolOutcome struct {
	id      durable.ID
	outcome worker.Outcome // unknown until OnFailure gets it
}

type poolReport struct {
	serial, token int32
	canceled      bool // The context of the handler had ended with ErrCanceled.
}

func (c *child) runWorker(ctx context.Context, rng *rand.Rand) {
	p := &pool{child: c, timeout: -1, stopTimeout: -1}
	if rng.IntN(2) == 0 {
		p.stopTimeout = time.Duration(1+rng.IntN(20)) * time.Millisecond
	}
	if rng.IntN(2) == 0 {
		p.timeout = time.Duration(1+rng.IntN(10)) * time.Millisecond
	}
	config := worker.Config{
		Workers: 1 + rng.IntN(5), StopTimeout: p.stopTimeout, Timeout: p.timeout,
		Handler: p.handle, OnFailure: p.onFailure, OnAttempt: p.onAttempt,
	}
	for {
		p.run = c.serial.Add(1)
		p.began = time.Now()
		c.log(Event{Kind: "recv", Serial: p.run, Began: p.began.UnixNano()})
		err := worker.Run(ctx, c.queue, config)
		p.checkAttempts(err)
		c.log(Event{
			Kind: "ran", Serial: p.run, Code: code(err), Text: text(err),
			Attempt: int(p.attempts.Swap(0)),
		})
		c.log(Event{Kind: "recvd", Serial: p.run, Code: code(err)})
		if ctx.Err() != nil || err == nil || !strings.Contains(err.Error(), "goroutine ended") {
			return
		}
		select {
		case <-c.queue.DeliveryStopped():
			return
		default: // After a Goexit, Run returns although the queue still runs.
		}
	}
}

// panicError makes the worker end the attempt for good.
type panicError struct{}

func (panicError) Error() string { panic("error method") }

// handle ends an attempt in one of the ways that a handler can. It logs what it is about to do. The
// text before the bar says what Run must then report, and "failorrelease" means that a stop of the
// pool can come first.
func (p *pool) handle(ctx context.Context, delivery durable.Delivery) error {
	returned := time.Now()
	current := p.got(delivery, p.began, returned)
	p.peek(current, returned)
	rng := p.rand(uint64(current.token))
	p.useTime(rng)
	p.watchCancel(ctx, rng, current)
	event := current.event("handled")
	event.Kind, event.Serial, event.Pool = "op", p.serial.Add(1), p.run
	report := func(how string) {
		event.Text = how + "|" + event.Text
		canceled := errors.Is(context.Cause(ctx), worker.ErrCanceled)
		if canceled {
			event.Cause = "canceled"
		}
		p.reports.Store(delivery.Canceled(), poolReport{
			serial: event.Serial, token: current.token, canceled: canceled,
		})
		expected := map[string]worker.Outcome{
			"ack": worker.OutcomeAcknowledged, "snooze": worker.OutcomeSnoozed,
		}[how]
		p.outcomes.Store(delivery.Canceled(), poolOutcome{delivery.ID, expected})
		p.isOver(current)
		p.log(event)
	}

	failed := p.newFailure(rng)
	fail := func() error {
		event.Text, event.Delay = failed.text, int64(failed.delay)
		if errors.Is(ctx.Err(), context.Canceled) {
			report("release")
		} else {
			report("failorrelease")
		}
		return fmt.Errorf("%w", failed)
	}
	percent := rng.IntN(100)
	if p.tidy.Load() && percent >= 90 {
		percent = 0
	}
	switch {
	case percent < 50:
		report("ack")
		return nil
	case percent < 68:
		if p.timeout > 0 && rng.IntN(3) == 0 {
			<-ctx.Done()
		}
		return fail()
	case percent < 74:
		event.Text, event.Final = failed.text, true
		report("fail")
		return worker.Final(failed)
	case percent < 86:
		delay := time.Duration(rng.IntN(60)) * time.Millisecond
		event.Delay = int64(delay)
		report("snooze")
		return fmt.Errorf("later: %w", worker.Snooze(delay))
	case percent < 90:
		event.Text, event.Delay = "panic: "+failed.text, p.delayOfOthers()
		report("fail")
		panic(failed.text)
	case percent < 93:
		event.Text, event.Final = "panic: error method", true
		report("failorrelease")
		return panicError{}
	case percent < 94:
		event.Text, event.Delay = "goroutine ended by runtime.Goexit", p.delayOfOthers()
		report("fail")
		runtime.Goexit()
	case percent < 97 && p.stopTimeout > 0: // It can outlast the stop of the pool.
		for ctx.Err() == nil && !p.tidy.Load() {
			time.Sleep(2 * time.Millisecond)
		}
		return fail()
	}
	report("ack")
	return nil
}

func (p *pool) onFailure(_ context.Context, reported worker.Failure) {
	ref := refOf(reported.Delivery.ID)
	event := Event{
		Kind: "onfail", Records: []recordRef{ref}, Final: reported.Released,
		WasCanceled: reported.Canceled, Attempt: int(reported.Result.Attempt),
		Dead: reported.Result.Dead, At: millis(reported.Result.RetryAt),
	}
	if errors.Is(reported.Err, worker.ErrCanceled) {
		event.Cause = "canceled"
	}
	if found, ok := p.reports.LoadAndDelete(reported.Delivery.Canceled()); ok {
		known := found.(poolReport)
		event.Serial, event.Tokens = known.serial, []int32{known.token}
		p.outcomes.Store(reported.Delivery.Canceled(), poolOutcome{
			reported.Delivery.ID, failureOutcome(reported),
		})
		if known.canceled && (reported.Released || !reported.Canceled) {
			p.wrong(ref, "a handler with ErrCanceled ended with Released %t and Canceled %t",
				reported.Released, reported.Canceled)
		}
	}
	p.log(event)
	if reported.Result.Dead {
		p.afterDeath(p.rand(uint64(event.Serial)), ref)
	}
}

func failureOutcome(failed worker.Failure) worker.Outcome {
	switch {
	case failed.Canceled:
		return worker.OutcomeCanceled
	case failed.Released:
		return worker.OutcomeReleased
	case failed.Result.Dead:
		return worker.OutcomeDead
	}
	return worker.OutcomeRetried
}

func (p *pool) onAttempt(_ context.Context, ended worker.Attempt) {
	p.attempts.Add(1)
	found, ok := p.outcomes.LoadAndDelete(ended.Delivery.Canceled())
	if !ok {
		p.wrong(refOf(ended.Delivery.ID), "OnAttempt without a handler, or twice: %v", ended.Outcome)
		return
	}
	expected := found.(poolOutcome).outcome
	succeeded := ended.Outcome == worker.OutcomeAcknowledged
	if ended.Outcome != expected || succeeded != (ended.Err == nil) {
		p.wrong(refOf(ended.Delivery.ID), "OnAttempt got %v with the error %v, but expected %v",
			ended.Outcome, ended.Err, expected)
	}
}

// checkAttempts requires a call of OnAttempt for each handler, except for those whose result the
// queue did not confirm.
func (p *pool) checkAttempts(ran error) {
	unconfirmed := map[durable.ID]bool{}
	for _, each := range worker.ResultErrors(ran) {
		unconfirmed[each.ID] = true
	}
	for _, left := range p.outcomes.Range {
		if id := left.(poolOutcome).id; !unconfirmed[id] {
			p.wrong(refOf(id), "worker.Run returned %v without a call of OnAttempt", ran)
		}
	}
	p.outcomes.Clear()
}

// wrong reports a violation that only the child can see.
func (c *child) wrong(ref recordRef, format string, args ...any) {
	c.log(Event{
		Kind: "wrong", Records: []recordRef{ref}, Text: fmt.Sprintf(format, args...),
	})
}
