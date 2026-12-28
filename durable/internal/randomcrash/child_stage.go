//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// stage makes a moment at which nothing but the background works, with some records held, and
// logs what the queue reports then. No other goroutine may use the queue.
func (c *child) stage(rng *rand.Rand) {
	c.log(Event{Kind: "stage"})
	if c.session.Submitters > 0 {
		c.budgets = c.session.newBudgets()
		for range 4 {
			c.submit(rng)
		}
	}
	var kept []attempt
	for range 1 + rng.IntN(5) {
		taken, err := c.receiveFor(60*time.Millisecond, rng)
		kept = append(kept, taken...)
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			break
		}
	}
	if c.session.Keys > 0 && c.session.Submitters > 0 {
		kept = c.shuffleHeads(rng, kept)
	}
	for _, current := range kept {
		c.maybeCancel(rng, current)
	}
	c.look(rng)
	half := len(kept) / 2
	for index, current := range kept {
		if index == half {
			c.look(rng)
		}
		c.settled(rng, current)
	}
	c.look(rng)
}

func (c *child) receiveFor(limit time.Duration, rng *rand.Rand) ([]attempt, error) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return c.receive(ctx, rng)
}

// shuffleHeads makes held records dead or scheduled, and retries dead ones behind the new heads. It
// returns what is still held.
func (c *child) shuffleHeads(rng *rand.Rand, kept []attempt) []attempt {
	for range 3 {
		var still []attempt
		for _, current := range kept {
			switch rng.IntN(10) {
			case 0, 1, 2, 3:
				c.failFinally(current)
			case 4, 5:
				c.snoozeLong(current)
			default:
				still = append(still, current)
			}
		}
		// A timeout only means that nothing else can start.
		taken, _ := c.receiveFor(40*time.Millisecond, rng)
		kept = append(still, taken...)
		for range 6 {
			if ref, ok := c.takeDead(rng); ok {
				c.change(rng, "retrynow", ref)
			}
		}
	}
	return kept
}

func (c *child) failFinally(current attempt) {
	defer c.lock(current.record)()
	failed := &failure{text: fmt.Sprintf("e%d:", c.serial.Add(1))}
	died := c.fail(context.Background(), current, failed, true)
	c.isOver(current)
	if died {
		c.noteDead(current.record)
	}
}

func (c *child) snoozeLong(current attempt) {
	defer c.lock(current.record)()
	c.snooze(context.Background(), current, 500*time.Millisecond)
	c.isOver(current)
}

// look logs everything that the queue reports about its records.
func (c *child) look(rng *rand.Rand) {
	time.Sleep(40 * time.Millisecond) // The queue then has loaded what it can.
	c.logLimits()
	c.logKeys()
	var listed []recordRef
	for list := durable.ListReady; list <= durable.ListBlocked; list++ {
		listed = append(listed, c.logList(rng, list)...)
	}
	rng.Shuffle(len(listed), func(i, j int) { listed[i], listed[j] = listed[j], listed[i] })
	chosen := listed[:min(len(listed), 12)]
	for range 3 {
		producer := rng.IntN(len(c.newest))
		if newest := c.newest[producer].Load(); newest > 0 {
			chosen = append(chosen, recordRef{producer, 1 + rng.Uint64N(newest)})
		}
	}
	for _, ref := range chosen {
		c.explain(ref)
		c.lookupRecord(context.Background(), ref)
	}
}

func (c *child) logLimits() {
	if len(c.session.Limits) == 0 {
		return
	}
	c.log(Event{Kind: "limits", LimitStats: c.queue.Limits()})
}

func (c *child) logKeys() {
	snapshot := c.queue.Snapshot()
	c.log(Event{Kind: "keys", Snapshot: &snapshot})
}

// logList logs a list for the model. No other goroutine may use the queue.
func (c *child) logList(rng *rand.Rand, list durable.RecordList) []recordRef {
	event, err := c.list(rng, list)
	if err != nil {
		return nil // The session ended.
	}
	c.log(event)
	return event.Records
}

func (c *child) list(rng *rand.Rand, list durable.RecordList) (Event, error) {
	event := Event{Kind: "listed", Command: list.String(), Began: time.Now().UnixNano()}
	query := durable.RecordQuery{List: list, Limit: pick(rng, 2, 7, 60)}
	for {
		page, err := c.queue.ListRecords(context.Background(), query)
		if err != nil {
			return Event{}, err
		}
		for _, found := range page.Records {
			event.Records = append(event.Records, refOf(found.ID))
			event.Limits = append(event.Limits, int(limitNamed(found.LimitName)))
			event.Leave = append(event.Leave, found.LeaveKeyWhenDead)
			event.Stops = append(event.Stops, found.StopsKey)
			event.Canceled = append(event.Canceled, found.Canceled)
			since := found.HeldSince
			switch list {
			case durable.ListDead:
				since = found.DeadAt
			case durable.ListScheduled, durable.ListRetrying:
				since = found.DueAt
			}
			event.Since = append(event.Since, nanos(since))
		}
		if page.Next == "" {
			break
		}
		query.After = page.Next
	}
	return event, nil
}

// Explained is the part of an Explanation that the model checks.
type Explained struct {
	Reason  durable.Reason
	Cause   durable.LimitCause
	Next    int64      // 0 for none
	Longest *recordRef // nil for none
	Loaded  int
	Head    *recordRef // of a blocked record
	// Canceled is Record.Canceled, and Unnamed means that the text does not say so.
	Canceled, Unnamed bool
}

func (c *child) explain(ref recordRef) {
	began := time.Now().UnixNano()
	found, err := c.queue.Explain(context.Background(), ref.durableID())
	if err != nil && !errors.Is(err, durable.ErrNotFound) {
		return
	}
	explained := &Explained{
		Reason: found.Reason, Cause: found.LimitCause, Next: nanos(found.NextStart),
		Loaded: int(found.Delivery.Loaded), Canceled: found.Record.Canceled,
		Unnamed: found.Record.Canceled && !strings.Contains(found.String(), "canceled"),
	}
	if found.LongestHeld.State != durable.RecordUnknown {
		longest := refOf(found.LongestHeld.ID)
		explained.Longest = &longest
	}
	if found.Reason == durable.ReasonBlocked {
		head := refOf(found.Head.ID)
		explained.Head = &head
	}
	c.log(Event{
		Kind: "explain", Records: []recordRef{ref}, Began: began, Code: code(err),
		Explained: explained,
	})
}
