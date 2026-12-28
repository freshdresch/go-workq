//go:build unix

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// attempt is a delivery whose end this child must report.
type attempt struct {
	record   recordRef
	delivery durable.Delivery
	token    int32 // names the attempt in the log
}

// child runs one session.
type child struct {
	session Session
	queue   *durable.Queue
	serial  atomic.Int32
	newest  []atomic.Uint64
	tidy    atomic.Bool // The session ends soon, and nothing may stay held.

	logMu   sync.Mutex
	file    *os.File
	lastLog atomic.Int64

	// Commands for one record run one after another, so that the model knows their order.
	locksMu   sync.Mutex
	locks     map[recordRef]*sync.Mutex
	producers []sync.RWMutex // Retire takes the write lock.

	recentMu sync.Mutex
	recent   []attempt // also ones that ended, to use their tokens again

	heldMu  sync.Mutex
	holding map[recordRef]attempt

	deadMu sync.Mutex
	dead   []recordRef

	budgetMu sync.Mutex
	budgets  map[limitID]int64
}

// must ends the child like an error of runChild does, which the parent takes for a problem of this
// program.
func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runChild(path string) error {
	go func() {
		// Nothing is written to the pipe, so this returns when the parent has ended.
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(1)
	}()
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	c := &child{locks: map[recordRef]*sync.Mutex{}, holding: map[recordRef]attempt{}}
	if err := json.Unmarshal(raw, &c.session); err != nil {
		return err
	}
	c.file, err = os.OpenFile(c.session.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if c.session.Offline != "" {
		c.offline()
		return nil
	}
	return c.online()
}

func (c *child) online() error {
	session := &c.session
	c.newest = make([]atomic.Uint64, len(session.Newest))
	c.producers = make([]sync.RWMutex, len(session.Newest))
	for i, sequence := range session.Newest {
		c.newest[i].Store(sequence)
	}
	c.budgets = session.newBudgets()
	if !c.open() {
		return nil
	}

	rng := c.rand(1)
	c.logLimits()
	c.logSnapshot("keys")
	c.logList(rng, durable.ListRetrying) // Open has just scheduled some of them.
	for _, ref := range c.logList(rng, durable.ListDead) {
		c.noteDead(ref)
	}
	c.probe()
	c.work(rng)
	return nil
}

func (c *child) rand(stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(c.session.Seed, stream))
}

func (c *child) openContext() (context.Context, context.CancelFunc) {
	if c.session.OpenTimeout > 0 {
		return context.WithTimeout(context.Background(), c.session.OpenTimeout)
	}
	return context.Background(), func() {}
}

func (c *child) open() bool {
	session := &c.session
	config := durable.Config{
		Policy:           session.Policy,
		Durability:       session.Durability,
		Runtime:          session.Runtime,
		ReceiptRetention: session.Set[0],
		PauseRetention:   session.Pause,
		Limits:           session.Limits,
		Retry: durable.RetryConfig{
			MaxAttempts: durable.Count(session.MaxAttempts), DeadRetention: session.Set[1],
		},
	}
	if !session.DefaultDelays {
		config.Retry.Policy = shortDelays{}
	}
	ctx, cancel := c.openContext()
	defer cancel()
	c.log(Event{Kind: "opening"})
	queue, err := durable.Open(ctx, session.Dir, config)
	if err != nil {
		c.log(Event{Kind: "openerr", Code: code(err), Text: text(err)})
		return false
	}
	c.queue = queue
	c.logSnapshot("opened")
	return true
}

// workers are the goroutines that use the queue until a session ends.
type workers struct {
	stopProducers, stopConsumers context.CancelFunc
	producers, consumers         sync.WaitGroup
}

func (c *child) start() *workers {
	producing, stopProducers := context.WithCancel(context.Background())
	consuming, stopConsumers := context.WithCancel(context.Background())
	running := &workers{stopProducers: stopProducers, stopConsumers: stopConsumers}
	// Open gives interrupted attempts the default delay of a second and more, whatever the
	// RetryPolicy says.
	running.producers.Go(func() { c.retryListed(producing, c.rand(2), 80) })
	for i := range c.session.Submitters {
		running.producers.Go(func() {
			rng := c.rand(uint64(100 + i))
			for producing.Err() == nil {
				c.submit(rng)
				if rng.IntN(3) == 0 {
					time.Sleep(time.Duration(rng.IntN(4)) * time.Millisecond)
				}
			}
		})
	}
	for i := range 2 {
		running.producers.Go(func() {
			rng := c.rand(uint64(200 + i))
			for producing.Err() == nil {
				c.control(rng)
				if rng.IntN(3) == 0 {
					time.Sleep(time.Duration(rng.IntN(2)) * time.Millisecond)
				}
			}
		})
	}
	for i := range c.session.Consumers {
		running.consumers.Go(func() {
			rng := c.rand(uint64(300 + i))
			if c.session.Worker {
				c.runWorker(consuming, rng)
			} else {
				c.consume(consuming, rng)
			}
		})
	}
	return running
}

// work uses the queue for the time of the session and then ends it in the chosen way.
func (c *child) work(rng *rand.Rand) {
	running := c.start()
	select {
	case <-time.After(c.session.Run):
	case <-c.queue.Stopping():
	}

	switch c.session.End {
	case "drain":
		c.drain(running, rng)
	case "quiet":
		c.awaitQuiet(running, rng)
		running.stopConsumers()
		running.consumers.Wait()
		c.stage(rng)
	case "stage":
		running.stopProducers()
		running.producers.Wait()
		running.stopConsumers()
		running.consumers.Wait()
		c.stage(rng)
	default:
		c.leaveCanceled(rng)
		c.cutOff(running, rng)
	}

	running.stopProducers()
	closeErr := c.close(context.Background())
	running.stopConsumers()
	running.producers.Wait()
	running.consumers.Wait()
	c.logChannels()
	snapshot := c.queue.Snapshot()
	c.log(Event{Kind: "end", Snapshot: &snapshot, Code: code(closeErr), Text: text(closeErr)})
}

func (c *child) close(ctx context.Context) error {
	c.log(Event{Kind: "close"})
	return c.queue.Close(ctx)
}

// cutOff ends a session while other goroutines still use it. The final Close reports the result.
func (c *child) cutOff(running *workers, rng *rand.Rand) {
	switch c.session.End {
	case "kill":
		time.Sleep(time.Hour)
	case "abort":
		c.log(Event{Kind: "abort"})
		c.queue.Abort(errors.New("model abort"))
	case "close":
		_ = c.close(context.Background())
	case "closecanceled":
		limit := time.Duration(rng.IntN(5_000)) * time.Microsecond
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		_ = c.close(ctx)
	case "cancel":
		running.stopConsumers()
		running.consumers.Wait()
	case "stopdelivery":
		c.log(Event{Kind: "stopdelivery"})
		c.queue.StopDelivery()
		c.logSnapshot("deliverystopped")
		running.consumers.Wait()
		_, _ = c.receiveFor(time.Millisecond, 1) // The model refuses every record that it returns.
	}
}

// settle stops all new work, so that the consumers can finish the rest.
func (c *child) settle(running *workers, rng *rand.Rand) {
	c.tidy.Store(true)
	running.stopProducers()
	running.producers.Wait()
	c.retryListed(context.Background(), rng, 100) // The default delay can be longer than a round.
	c.log(Event{Kind: "settle"})
}

func (c *child) drain(running *workers, rng *rand.Rand) {
	settlesFirst := rng.IntN(2) == 0
	if settlesFirst {
		c.settle(running, rng)
		c.submit(rng)
	}
	c.log(Event{Kind: "stopadmission"})
	c.queue.StopAdmission()
	c.log(Event{Kind: "admissionstopped"})
	if !settlesFirst {
		time.Sleep(time.Duration(rng.IntN(60)) * time.Millisecond)
		c.settle(running, rng)
	}
	done := make(chan struct{})
	go func() {
		running.consumers.Wait()
		close(done)
	}()
	for start := time.Now(); time.Since(start) < 12*time.Second; c.poll() {
		select {
		case <-done:
			c.log(Event{Kind: "stage"})
			c.receiveRest(rng)
			return
		default:
		}
	}
	c.log(Event{Kind: "nodrain"})
}

// receiveRest runs after a drain, so there is only the work that it makes itself, mostly with a
// command that is still on its way when Receive looks for the last records.
func (c *child) receiveRest(rng *rand.Rand) {
	dead := c.logList(rng, durable.ListDead)
	for _, ref := range dead[:min(len(dead), 10)] {
		func() {
			defer c.lock(ref)()
			ctx, cancel := hasty(rng)
			defer cancel()
			c.changeLocked(ctx, pick(rng, "retrynow", "retrynow", "drop"), ref)
		}()
		taken, err := c.receiveFor(2*time.Second, c.some(rng))
		if err != nil && !errors.Is(err, durable.ErrDrained) {
			return
		}
		c.acknowledge(taken)
	}
	for {
		taken, err := c.receiveFor(2*time.Second, c.some(rng))
		if errors.Is(err, durable.ErrDrained) {
			c.log(Event{Kind: "drained"})
		}
		if err != nil {
			return
		}
		c.acknowledge(taken)
	}
}

func (c *child) acknowledge(attempts []attempt) {
	for batch := range slices.Chunk(attempts, int(c.session.Runtime.Batches.AckItems)) {
		var refs []recordRef
		for _, current := range batch {
			refs = append(refs, current.record)
			c.isOver(current)
		}
		unlock := c.lock(refs...)
		c.ack(context.Background(), batch)
		unlock()
	}
}

// poll waits for a moment and then for an answer of the queue, which answers in order. After a slow
// one, the silence of the log does not prove that the queue has nothing left to do.
func (c *child) poll() {
	began := time.Now()
	time.Sleep(20 * time.Millisecond)
	_, _ = c.queue.Lookup(context.Background(), nil) // An error means that the session ended.
	if time.Since(began) > 100*time.Millisecond {
		c.log(Event{Kind: "slow"})
	}
}

func (c *child) awaitQuiet(running *workers, rng *rand.Rand) {
	const mostLooks = 5
	c.settle(running, rng)
	looks := 0
	for start := time.Now(); time.Since(start) < 15*time.Second; {
		c.poll()
		if time.Now().UnixNano()-c.lastLog.Load() <= c.session.quietAfter() {
			looks = 0
			continue
		}

		snapshot := c.queue.Snapshot()
		looks++
		// A record can come due just now, before the log has its delivery. Work that stays is a
		// mistake of the queue.
		if hasWork(snapshot) && looks < mostLooks {
			continue
		}
		c.log(Event{Kind: "quiet", Snapshot: &snapshot})
		return
	}
}

// retryListed retries a share of the records that failed or were interrupted, in percent.
func (c *child) retryListed(ctx context.Context, rng *rand.Rand, share int) {
	retrying, err := c.list(rng, durable.ListRetrying)
	if err != nil {
		return // The session ended.
	}
	for _, ref := range retrying.Records {
		if ctx.Err() != nil {
			return
		}
		if chance(rng, share) {
			c.change(rng, "retrynow", ref)
		}
	}
}

func (c *child) offline() {
	session := &c.session
	ctx, cancel := c.openContext()
	defer cancel()
	result := Event{Kind: "offlined", Command: session.Offline}
	var err error
	switch session.Offline {
	case "inspect":
		err = c.inspect(ctx, &result)
	case "maintain":
		_, err = durable.Maintain(ctx, session.Dir)
	case "resize":
		var resized durable.CommitResult
		resized, err = durable.Resize(ctx, session.Dir, durable.ResizeRequest{
			UUID: session.UUID, Expected: session.Policy, Next: session.NextPolicy,
		})
		result.Decision = resized.Decision
	case "durability":
		var changed durable.CommitResult
		changed, err = durable.ChangeDurability(ctx, session.Dir, durable.DurabilityRequest{
			UUID: session.UUID, Expected: session.Durability, Next: session.NextDurability,
		})
		result.Decision = changed.Decision
	}
	result.Code, result.Text = code(err), text(err)
	c.log(result)
}

func (c *child) inspect(ctx context.Context, result *Event) error {
	rng := c.rand(1)
	var ids []durable.ID
	for range 60 {
		producer := rng.IntN(len(c.session.Newest))
		if newest := c.session.Newest[producer]; newest > 0 {
			ref := recordRef{producer, 1 + rng.Uint64N(newest)}
			result.Records, ids = append(result.Records, ref), append(ids, ref.durableID())
		}
	}
	found, err := durable.Inspect(ctx, c.session.Dir, ids)
	for _, status := range found.Statuses {
		result.Statuses = append(result.Statuses, int(status.Kind))
		times := [2]int64{millis(status.AcceptedAt), millis(status.FinishedAt)}
		result.Times = append(result.Times, times)
	}
	result.Store = &found.Store
	return err
}

func millis(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return at.UnixMilli()
}

func nanos(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return at.UnixNano()
}

// log writes with one call, so a kill can cut only the last line.
func (c *child) log(event Event) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	for _, delivery := range event.watched {
		event.Closed = append(event.Closed, isClosed(delivery.Canceled()))
	}
	event.Time = time.Now().UnixNano()
	line, err := json.Marshal(event)
	must(err)
	c.lastLog.Store(event.Time)
	_, err = c.file.Write(append(line, '\n'))
	must(err)
}

// code names an error in the log.
func code(err error) string {
	if err == nil {
		return ""
	}
	for _, known := range []struct {
		err  error
		code string
	}{
		{durable.ErrStorage, "storage"}, {durable.ErrMaintenanceRequired, "maint"},
		{durable.ErrStopped, "stopped"}, {context.Canceled, "canceled"},
		{context.DeadlineExceeded, "canceled"}, {durable.ErrConflict, "conflict"},
		{durable.ErrStaleToken, "stale"}, {durable.ErrRetired, "retired"},
		{durable.ErrCapacity, "capacity"}, {durable.ErrNotFound, "notfound"},
		{durable.ErrDrained, "drained"}, {durable.ErrInvalidInput, "invalid"},
		{durable.ErrUnsupported, "unsupported"}, {durable.ErrInUse, "inuse"},
		{durable.ErrConfigMismatch, "mismatch"}, {durable.ErrUnknownLimit, "unknownlimit"},
	} {
		if errors.Is(err, known.err) {
			return known.code
		}
	}
	return "other"
}

func text(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	return message[:min(len(message), 300)]
}
