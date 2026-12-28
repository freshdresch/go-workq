//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// stage makes a moment at which nothing but the background works, with some records held, and
// logs what the queue reports then. No other goroutine may use the queue.
func (c *child) stage(rng *rand.Rand) {
	c.log(Event{Kind: "stage"})
	if c.session.Submitters > 0 {
		c.receiveInOrder(rng)
		c.budgets = c.session.newBudgets()
		for range 4 {
			c.submit(rng)
		}
	}
	var kept []attempt
	for range 1 + rng.IntN(5) {
		taken, err := c.receiveFor(60*time.Millisecond, c.some(rng))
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
	c.settleAll(rng, kept[:half])
	c.look(rng)
	c.settleAll(rng, kept[half:])
	c.look(rng)
}

func (c *child) receiveFor(limit time.Duration, most int) ([]attempt, error) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	return c.receive(ctx, most)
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
		taken, _ := c.receiveFor(40*time.Millisecond, c.some(rng))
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
	c.logSnapshot("keys")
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

func (c *child) logSnapshot(kind string) {
	snapshot := c.queue.Snapshot()
	c.log(Event{Kind: kind, Snapshot: &snapshot})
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
	for found, err := range c.queue.Records(context.Background(), query) {
		if err != nil {
			return Event{}, err
		}
		event.Records = append(event.Records, refOf(found.ID))
		event.Limits = append(event.Limits, int(limitNamed(found.LimitName)))
		event.FreesKey = append(event.FreesKey, found.FreeSerialKeyWhenDead)
		event.Stops = append(event.Stops, found.StopsKey)
		event.Canceled = append(event.Canceled, found.Canceled)
		event.RunAt = append(event.RunAt, millis(found.RunAt))
		since := found.HeldSince
		switch list {
		case durable.ListDead:
			since = found.DeadAt
		case durable.ListScheduled, durable.ListRetrying:
			since = found.DueAt
		}
		event.Since = append(event.Since, nanos(since))
	}
	return event, nil
}

// Explained is the part of an Explanation that the model checks.
type Explained struct {
	Reason  durable.Reason
	Cause   durable.LimitCause
	Next    int64      // 0 for none
	Longest *recordRef // nil for none
	// Delivery is of the moment of the Explanation.
	Delivery durable.DeliveryStats
	Head     *recordRef // of a blocked record
	// Canceled is Record.Canceled, and Unnamed means that the text does not say so.
	Canceled, Unnamed bool
}

func (c *child) explain(ref recordRef) {
	began := time.Now().UnixNano()
	found, err := c.queue.Explain(context.Background(), ref.durableID())
	if err != nil && !errors.Is(err, durable.ErrNotFound) {
		return // The session ended.
	}
	explained := &Explained{
		Reason: found.Reason, Cause: found.LimitCause, Next: nanos(found.NextStart),
		Delivery: found.Delivery, Canceled: found.Record.Canceled,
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

// receiveInOrder submits records without a key or a limit, more of the urgent ones, and receives
// them one by one. Before each call, it logs whether the next record of each priority is loaded.
func (c *child) receiveInOrder(rng *rand.Rand) {
	start := time.Now()
	for { // A long backlog would keep the new records from loading.
		if time.Since(start) > 2*time.Second {
			return
		}
		taken, err := c.receiveFor(20*time.Millisecond, int(c.session.Runtime.Delivery.ReceiveItems))
		if err != nil {
			break // Nothing is left that can start now, or the session ended.
		}
		c.acknowledge(taken)
	}

	waiting := map[durable.Priority][]recordRef{}
	for batches, records := 0, 0; batches < 60 && records < 60; batches++ {
		event, entries := c.plainBatch(rng)
		if len(entries) == 0 {
			continue
		}
		err := func() error {
			defer c.lock(event.Records...)()
			_, err := c.send(context.Background(), event, entries)
			return err
		}()
		if errors.Is(err, durable.ErrCapacity) { // What was there before then makes room.
			taken, _ := c.receiveFor(10*time.Millisecond, c.some(rng)) // The log has the error.
			c.acknowledge(taken)
		}
		if err != nil {
			continue
		}
		records += len(entries)
		for i, ref := range event.Records {
			waiting[entries[i].Priority] = append(waiting[entries[i].Priority], ref)
		}
	}

	for time.Since(start) < 5*time.Second {
		for _, line := range waiting {
			if len(line) > 0 {
				c.explain(line[0])
			}
		}
		taken, err := c.receiveFor(40*time.Millisecond, 1)
		if err != nil {
			return // Nothing is left, or the session ended.
		}
		c.acknowledge(taken)
		for priority := range waiting {
			waiting[priority] = slices.DeleteFunc(waiting[priority], func(ref recordRef) bool {
				return ref == taken[0].record
			})
		}
	}
}

// plainBatch returns a batch of new records whose order nothing but their priority decides.
func (c *child) plainBatch(rng *rand.Rand) (event Event, entries []durable.Entry) {
	event.Command = "submit"
	size := 0
	for range 50 { // Most records of a round can have a key.
		if len(entries) == int(min(c.session.Runtime.Batches.SubmitItems, 8)) {
			break
		}
		producer := rng.IntN(len(c.newest))
		ref := recordRef{producer, c.newest[producer].Add(1)}
		entry := c.usualEntry(ref, 0)
		// A third of the normal records and two thirds of the low ones are left out.
		left := c.session.Priorities && rng.IntN(3) > int(entry.Priority-durable.PriorityLow)
		if entry.SerialKey != "" || entry.SkipIfWaiting || left {
			continue
		}
		size += entryOverhead + len(entry.Codec) + len(entry.Payload)
		if size > int(c.session.Runtime.Batches.SubmitEncoded) {
			break
		}
		event.addEntry(ref, 0, noLimit, entry)
		entries = append(entries, entry)
	}
	return event, entries
}
