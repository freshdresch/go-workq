//go:build unix

package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// call is one command that the child sends to the queue. It fills in what the result says.
type call func(result *Event) (durable.Decision, error)

// do logs the intent, runs the command, and logs its result.
func (c *child) do(event Event, run call) {
	event.Kind, event.Serial = "op", c.serial.Add(1)
	c.log(event)
	result := Event{Kind: "res", Serial: event.Serial}
	decision, err := run(&result)
	result.Decision, result.Code, result.Text = decision, code(err), text(err)
	c.log(result)
}

// lock returns a function that unlocks. It takes the locks in one order, so nothing deadlocks.
func (c *child) lock(refs ...recordRef) func() {
	refs = slices.Clone(refs)
	slices.SortFunc(refs, func(one, two recordRef) int {
		return cmp.Or(
			cmp.Compare(one.Producer, two.Producer),
			cmp.Compare(one.Sequence, two.Sequence),
		)
	})
	var undo []func()
	last := -1
	for _, ref := range refs {
		if ref.Producer != last {
			c.producers[ref.Producer].RLock()
			undo = append(undo, c.producers[ref.Producer].RUnlock)
			last = ref.Producer
		}
	}
	for _, ref := range refs {
		c.locksMu.Lock()
		lock := c.locks[ref]
		if lock == nil {
			lock = new(sync.Mutex)
			c.locks[ref] = lock
		}
		c.locksMu.Unlock()
		lock.Lock()
		undo = append(undo, lock.Unlock)
	}
	return func() {
		for _, unlock := range slices.Backward(undo) {
			unlock()
		}
	}
}

// impatient sometimes returns a context that ends soon, so that the result can be Unknown.
func impatient(rng *rand.Rand) (context.Context, context.CancelFunc) {
	if rng.IntN(8) == 0 {
		limit := time.Duration(rng.IntN(3_000)) * time.Microsecond
		return context.WithTimeout(context.Background(), limit)
	}
	return context.Background(), func() {}
}

// failure is the error of a failed attempt. A negative delay asks for the default one.
type failure struct {
	text  string
	delay time.Duration
}

func (f *failure) Error() string { return f.text }

// shortDelays keeps the attempts of a record close together.
type shortDelays struct{}

// otherDelay is for errors that the queue or the worker made, such as for a panic.
const otherDelay = 5 * time.Millisecond

func (shortDelays) RetryDelay(attempt durable.FailedAttempt) time.Duration {
	var failed *failure
	if errors.As(attempt.Err, &failed) {
		return failed.delay
	}
	return otherDelay
}

func (c *child) newFailure(rng *rand.Rand) *failure {
	failed := &failure{
		text:  fmt.Sprintf("e%d:", c.serial.Add(1)) + strings.Repeat("x", rng.IntN(20)),
		delay: time.Duration(rng.IntN(60)) * time.Millisecond,
	}
	if rng.IntN(4) == 0 {
		failed.text += strings.Repeat("y", rng.IntN(1000))
	}
	if rng.IntN(3) == 0 {
		failed.delay = 0
	}
	if c.session.DefaultDelays || rng.IntN(10) == 0 && !c.tidy.Load() {
		failed.delay = -1
	}
	return failed
}

// delayOfOthers is the delay after an error that is not a failure.
func (c *child) delayOfOthers() int64 {
	if c.session.DefaultDelays {
		return -1
	}
	return int64(otherDelay)
}

// probe submits one small record alone, which must fit if the store certainly has room.
func (c *child) probe() {
	ref := recordRef{0, c.newest[0].Add(1)}
	entry := c.usualEntry(ref, 0)
	event := Event{Command: "submit"}
	event.addEntry(ref, 0, noLimit, entry)
	defer c.lock(ref)()
	_, _ = c.send(context.Background(), event, []durable.Entry{entry}) // The log has the result.
}

// usualEntry has what a record and a variant always submit.
func (c *child) usualEntry(ref recordRef, variant int) durable.Entry {
	session := &c.session
	codec, payload := content(session.Content, session.Jobs, session.MaxPayload, ref, variant)
	work := session.job(ref, variant)
	return durable.Entry{
		ID: ref.durableID(), Codec: codec, Payload: payload,
		SerialKey: work.key, SkipIfWaiting: work.flagged,
		Priority: priorityOf(session.Priorities, ref),
	}
}

func (e *Event) addEntry(ref recordRef, variant int, limit limitID, entry durable.Entry) {
	e.Records, e.Variants = append(e.Records, ref), append(e.Variants, variant)
	e.Limits = append(e.Limits, int(limit))
	e.FreesKey = append(e.FreesKey, entry.FreeSerialKeyWhenDead && entry.SerialKey != "")
	e.Maximums = append(e.Maximums, int(entry.MaxAttempts))
	e.RunAt = append(e.RunAt, nanos(entry.RunAt))
	e.Sizes = append(e.Sizes, int64(len(entry.Payload)))
}

// chooseRecord returns a new record, or sometimes an old one, with the same content or another one.
func (c *child) chooseRecord(rng *rand.Rand) (ref recordRef, variant int) {
	producer := rng.IntN(len(c.newest))
	newest := c.newest[producer].Load()
	if newest <= 1 || rng.IntN(5) > 0 {
		return recordRef{producer, c.newest[producer].Add(1)}, 0
	}
	if rng.IntN(4) == 0 {
		variant = 1
	}
	return recordRef{producer, newest - rng.Uint64N(newest)}, variant
}

// submit sends one batch, and sometimes drops or cancels one of its records right after.
func (c *child) submit(rng *rand.Rand) {
	batches := c.session.Runtime.Batches
	count := 1 + rng.IntN(int(batches.SubmitItems))
	if rng.IntN(3) == 0 {
		count = 1
	}
	event := Event{Command: "submit"}
	var entries []durable.Entry
	size := 0
	mayMiss := rng.IntN(15) == 0
	for range count {
		ref, variant := c.chooseRecord(rng)
		entry := c.usualEntry(ref, variant)
		encoded := entryOverhead + len(entry.Codec) + len(entry.Payload)
		tooLarge := len(entries) > 0 && size+encoded > int(batches.SubmitEncoded)
		if tooLarge || slices.Contains(event.Records, ref) {
			continue
		}
		size += encoded
		limit := c.chooseLimit(rng, ref, variant, mayMiss)
		c.varyEntry(rng, &entry, ref, variant)
		entry.LimitName = limitNames[limit]
		event.addEntry(ref, variant, limit, entry)
		entries = append(entries, entry)
	}

	err := func() error {
		defer c.lock(event.Records...)()
		ctx, cancel := impatient(rng)
		if c.tidy.Load() { // The drain that follows then finds a submission on its way.
			cancel()
			ctx, cancel = hasty(rng)
		}
		defer cancel()
		skipped, err := c.send(ctx, event, entries)
		if len(skipped) > 0 && rng.IntN(3) == 0 {
			c.lookup(context.Background(), skipped[rng.IntN(len(skipped))].Record)
		}
		return err
	}()
	if errors.Is(err, durable.ErrCapacity) && rng.IntN(4) == 0 {
		c.logSnapshot("snapshot") // The counts are now near a limit.
	}
	if errors.Is(err, durable.ErrCapacity) || errors.Is(err, durable.ErrStopped) {
		time.Sleep(3 * time.Millisecond)
	}
	if err != nil {
		return
	}
	chosen := event.Records[rng.IntN(len(event.Records))]
	if rng.IntN(6) == 0 {
		c.change(rng, "drop", chosen)
	} else if chance(rng, c.session.Cancels) {
		// The Cancel then often comes while a Receive takes the record.
		time.Sleep(time.Duration(rng.IntN(600)) * time.Microsecond)
		c.change(rng, "cancel", chosen)
	}
}

// varyEntry sets what a repeated submission of a record can change without a conflict.
func (c *child) varyEntry(rng *rand.Rand, entry *durable.Entry, ref recordRef, variant int) {
	entry.MaxAttempts = durable.Count(max(0, rng.IntN(6)-2))
	if c.session.Keys > 0 { // More records then die, and free their key or stop it.
		entry.MaxAttempts = pick[durable.Count](rng, 0, 1, 1, 1, 2, 3)
	}
	freesKey := c.session.usuallyFreesKey(ref, variant)
	if c.session.Keys > 0 && rng.IntN(10) == 0 {
		freesKey = !freesKey
	}
	entry.FreeSerialKeyWhenDead = freesKey
	if rng.IntN(3) == 0 && !entry.SkipIfWaiting {
		entry.RunAt = time.Now().Add(time.Duration(rng.IntN(400)-50) * time.Millisecond)
		if rng.IntN(40) == 0 {
			entry.RunAt = entry.RunAt.Add(time.Hour)
		}
	}
}

// send submits a batch whose records are locked.
func (c *child) send(
	ctx context.Context,
	event Event,
	entries []durable.Entry,
) (skipped []Skip, err error) {
	c.do(event, func(result *Event) (durable.Decision, error) {
		var submitted durable.SubmitResult
		submitted, err = c.queue.SubmitBatch(ctx, entries)
		for _, entry := range submitted.Skipped {
			skipped = append(skipped, Skip{
				Record: refOf(entry.ID), Waiting: refOf(entry.WaitingID), Due: millis(entry.DueAt),
			})
		}
		result.Skips = skipped
		for _, entry := range submitted.Existing {
			result.Records = append(result.Records, refOf(entry.ID))
			result.Statuses = append(result.Statuses, int(entry.Status))
		}
		return submitted.Decision, err
	})
	return skipped, err
}

// resolve reports the end of one or more attempts. They can still be held after it, because a
// report can be refused or Unknown.
func (c *child) resolve(rng *rand.Rand, attempts ...attempt) {
	first := attempts[0]
	died := false
	func() {
		var refs []recordRef
		for _, current := range attempts {
			refs = append(refs, current.record)
		}
		defer c.lock(refs...)()
		ctx, cancel := impatient(rng)
		if len(attempts) == 1 && chance(rng, c.session.Cancels) {
			cancel()
			ctx, cancel = hasty(rng)
			defer c.crowd(rng, first.record)
		}
		defer cancel()

		percent := rng.IntN(100)
		switch {
		case len(attempts) > 1 || percent < 45:
			c.ack(ctx, attempts)
		case percent < 75:
			died = c.fail(ctx, first, c.newFailure(rng), rng.IntN(5) == 0)
		case percent < 88:
			delay := time.Duration(rng.IntN(80)) * time.Millisecond
			if rng.IntN(4) == 0 {
				delay = 0
			}
			c.snooze(ctx, first, delay)
		default:
			_ = c.release(ctx, first) // The log has the error.
		}
	}()
	if died {
		c.afterDeath(rng, first.record)
	}
}

func (a attempt) event(command string) Event {
	return Event{
		Command: command, Records: []recordRef{a.record}, Tokens: []int32{a.token},
		watched: []durable.Delivery{a.delivery},
	}
}

// ack and the other reports need the locks of the records.
func (c *child) ack(ctx context.Context, attempts []attempt) {
	event := Event{Command: "ack"}
	var tokens []durable.Token
	for _, current := range attempts {
		event.Records = append(event.Records, current.record)
		event.Tokens = append(event.Tokens, current.token)
		event.watched = append(event.watched, current.delivery)
		tokens = append(tokens, current.delivery.Token)
	}
	c.do(event, func(*Event) (durable.Decision, error) {
		acked, err := c.queue.AckBatch(ctx, tokens)
		return acked.Decision, err
	})
}

func (c *child) fail(
	ctx context.Context,
	current attempt,
	failed *failure,
	final bool,
) (died bool) {
	event := current.event("fail")
	event.Delay, event.Final, event.Text = int64(failed.delay), final, failed.text
	c.do(event, func(result *Event) (durable.Decision, error) {
		ended, err := c.queue.Fail(ctx, durable.FailRequest{
			Token: current.delivery.Token, Err: failed, Final: final,
		})
		result.Attempt, result.Dead = int(ended.Attempt), ended.Dead
		result.WasCanceled, result.At = ended.Canceled, millis(ended.RetryAt)
		died = ended.Dead
		return ended.Decision, err
	})
	return died
}

func (c *child) snooze(ctx context.Context, current attempt, delay time.Duration) {
	event := current.event("snooze")
	event.Delay = int64(delay)
	c.do(event, func(result *Event) (durable.Decision, error) {
		ended, err := c.queue.Snooze(ctx, durable.SnoozeRequest{
			Token: current.delivery.Token, Delay: delay,
		})
		result.WasCanceled, result.At = ended.Canceled, millis(ended.DueAt)
		return ended.Decision, err
	})
}

func (c *child) release(ctx context.Context, current attempt) (err error) {
	c.do(current.event("release"), func(result *Event) (durable.Decision, error) {
		var ended durable.ReleaseResult
		ended, err = c.queue.Release(ctx, current.delivery.Token)
		result.WasCanceled = ended.Canceled
		return ended.Decision, err
	})
	return err
}

// settled resolves until the queue says that the attempts are over, so nothing stays held.
func (c *child) settled(rng *rand.Rand, attempts ...attempt) {
	c.resolve(rng, attempts...)
	for _, current := range attempts {
		c.releaseSurely(current)
		c.isOver(current)
	}
}

func (c *child) releaseSurely(current attempt) {
	defer c.lock(current.record)()
	for errors.Is(c.release(context.Background(), current), context.Canceled) {
	}
}

// control sends one command that is not part of the normal way of a record.
func (c *child) control(rng *rand.Rand) {
	producer := rng.IntN(len(c.newest))
	newest := c.newest[producer].Load()
	if newest == 0 {
		return
	}
	ref := recordRef{producer, 1 + rng.Uint64N(newest)}
	if rng.IntN(2) == 0 {
		ref.Sequence = newest - rng.Uint64N(min(newest, 12))
	}
	percent := rng.IntN(100)
	if c.session.Keys > 0 && rng.IntN(3) == 0 {
		if chosen, ok := c.takeDead(rng); ok {
			ref, percent = chosen, pick(rng, 50, 70, 70, 70, 90)
		}
	}
	if chance(rng, c.session.Cancels) {
		c.cancelSome(rng, ref)
		return
	}

	switch {
	case percent < 8:
		if rng.IntN(2) == 0 {
			ref.Sequence = 1 + ref.Sequence/2
		}
		c.retire(rng, ref)
	case percent < 25:
		c.repeatReport(rng)
	case percent < 45:
		defer c.lock(ref)()
		ctx, cancel := impatient(rng)
		defer cancel()
		c.lookup(ctx, ref)
	case percent < 47:
		c.logSnapshot("snapshot")
	case percent < 60:
		ctx, cancel := impatient(rng)
		defer cancel()
		c.readPayload(ctx, rng, ref)
		c.lookupRecord(ctx, ref)
	case percent < 82:
		c.change(rng, "retrynow", ref)
	default:
		c.change(rng, "drop", ref)
	}
}

func (c *child) retire(rng *rand.Rand, through recordRef) {
	c.producers[through.Producer].Lock()
	defer c.producers[through.Producer].Unlock()
	ctx, cancel := impatient(rng)
	defer cancel()
	event := Event{Command: "retire", Records: []recordRef{through}}
	c.do(event, func(*Event) (durable.Decision, error) {
		id := through.durableID()
		retired, err := c.queue.RetireThrough(ctx, id.Producer, id.Sequence)
		return retired.Decision, err
	})
}

// repeatReport uses the token of an attempt that has mostly ended. A handler of worker.Run reports
// its own token, so nothing may take that away.
func (c *child) repeatReport(rng *rand.Rand) {
	if c.session.Worker {
		return
	}
	c.recentMu.Lock()
	var chosen attempt
	if len(c.recent) > 0 {
		chosen = c.recent[rng.IntN(len(c.recent))]
	}
	c.recentMu.Unlock()
	if chosen.token != 0 {
		c.resolve(rng, chosen)
	}
}

// lookup needs the lock of the record.
func (c *child) lookup(ctx context.Context, ref recordRef) {
	event := Event{Command: "lookup", Records: []recordRef{ref}}
	c.do(event, func(result *Event) (durable.Decision, error) {
		found, err := c.queue.Lookup(ctx, []durable.ID{ref.durableID()})
		if err != nil {
			return durable.Unknown, err
		}
		result.Statuses = []int{int(found[0].Kind)}
		result.Times = [][2]int64{{millis(found[0].AcceptedAt), millis(found[0].FinishedAt)}}
		return durable.Applied, nil
	})
}

func (c *child) lookupRecord(ctx context.Context, ref recordRef) {
	defer c.lock(ref)()
	event := Event{Command: "record", Records: []recordRef{ref}}
	c.do(event, func(result *Event) (durable.Decision, error) {
		found, err := c.queue.LookupRecord(ctx, ref.durableID())
		if errors.Is(err, durable.ErrNotFound) {
			return durable.NotApplied, err
		}
		if err != nil {
			return durable.Unknown, err
		}
		result.Statuses = []int{
			int(found.State), int(found.FailedAttempts), int(found.MaxAttempts),
			errorNumber(found.LastError),
		}
		result.Held, result.Blocking = found.Held, found.Blocking
		result.Priority = int(found.Priority)
		result.FreesKey, result.Stops = []bool{found.FreeSerialKeyWhenDead}, []bool{found.StopsKey}
		result.Canceled = []bool{found.Canceled}
		result.Limits = []int{int(limitNamed(found.LimitName))}
		result.Times = [][2]int64{{millis(found.AcceptedAt), millis(found.FailedAt)}}
		result.RunAt = []int64{millis(found.RunAt)}
		result.Since = []int64{millis(found.ReadyAt), millis(found.DueAt), millis(found.DeadAt)}
		return durable.Applied, nil
	})
}

func (c *child) readPayload(ctx context.Context, rng *rand.Rand, ref recordRef) {
	defer c.lock(ref)()
	event := Event{Command: "payload", Records: []recordRef{ref}}
	c.do(event, func(result *Event) (durable.Decision, error) {
		most := pick(rng, 1, 50, c.session.MaxPayload)
		found, err := c.queue.ReadPayload(ctx, ref.durableID(), durable.Bytes(most))
		if errors.Is(err, durable.ErrNotFound) {
			return durable.NotApplied, err
		}
		if err != nil {
			return durable.Unknown, err
		}
		for variant := range 2 {
			entry := c.usualEntry(ref, variant)
			begins := bytes.Equal(found.Data, entry.Payload[:min(most, len(entry.Payload))])
			if begins && found.Codec == entry.Codec && int(found.Size) == len(entry.Payload) {
				result.Variants = append(result.Variants, variant)
			}
		}
		return durable.Applied, nil
	})
}

// change calls RetryNow, Drop, or Cancel, and sometimes Cancel in place of Drop.
func (c *child) change(rng *rand.Rand, command string, ref recordRef) {
	defer c.lock(ref)()
	ctx, cancel := impatient(rng)
	defer cancel()
	if command == "drop" && c.session.Cancels > 0 && rng.IntN(3) == 0 {
		command = "cancel"
	}
	c.changeLocked(ctx, command, ref)
}

// changeLocked needs the lock of the record.
func (c *child) changeLocked(ctx context.Context, command string, ref recordRef) {
	change := c.queue.RetryNow
	switch command {
	case "cancel":
		c.cancelLocked(ctx, ref)
		return
	case "drop":
		change = c.queue.Drop
	}
	event := Event{Command: command, Records: []recordRef{ref}}
	c.do(event, func(*Event) (durable.Decision, error) {
		changed, err := change(ctx, ref.durableID())
		return changed.Decision, err
	})
}

func (c *child) noteDead(ref recordRef) {
	c.deadMu.Lock()
	defer c.deadMu.Unlock()
	if len(c.dead) < 100 {
		c.dead = append(c.dead, ref)
		return
	}
	c.dead[rand.IntN(len(c.dead))] = ref
}

// takeDead mostly forgets the record that it returns, because the caller then changes it.
func (c *child) takeDead(rng *rand.Rand) (ref recordRef, ok bool) {
	c.deadMu.Lock()
	defer c.deadMu.Unlock()
	if len(c.dead) == 0 {
		return recordRef{}, false
	}
	index := rng.IntN(len(c.dead))
	ref = c.dead[index]
	if rng.IntN(4) > 0 {
		c.dead = slices.Delete(c.dead, index, index+1)
	}
	return ref, true
}

// afterDeath does what an operator or OnFailure can do. The caller must not hold the lock of ref.
func (c *child) afterDeath(rng *rand.Rand, ref recordRef) {
	c.noteDead(ref)
	if c.session.usuallyFreesKey(ref, 0) {
		if command := pick(rng, "retrynow", "retrynow", "drop", "", "", ""); command != "" {
			c.change(rng, command, ref)
		}
		return
	}
	// The key of the record then often continues.
	if c.session.job(ref, 0).key != "" && rng.IntN(3) == 0 {
		c.change(rng, "drop", ref)
	}
}
