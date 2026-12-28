package worker

import (
	"context"
	"errors"
	"runtime/debug"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

type pool struct {
	queue      *durable.Queue
	config     Config
	deliveries chan durable.Delivery
	// idle has room for every worker, so finishing a record never waits for the receiver.
	idle           chan struct{}
	stopReceiving  context.CancelFunc
	cancelHandlers context.CancelCauseFunc

	mu   sync.Mutex
	errs []error
}

// stopWith keeps err for the result of Run and stops like a canceled ctx.
func (p *pool) stopWith(err error) {
	p.mu.Lock()
	p.errs = append(p.errs, err)
	p.mu.Unlock()
	p.stopReceiving()
}

func isClosed(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

// cancelHandlersOnStop waits for a stop, then cancels the handlers if the queue stops or the stop
// takes too long. It returns when their context ends.
func (p *pool) cancelHandlersOnStop(receiving, handling context.Context) {
	select {
	case <-receiving.Done():
	case <-p.queue.DeliveryStopped():
	}

	var timeout <-chan time.Time
	if p.config.StopTimeout > 0 {
		timeout = time.After(p.config.StopTimeout)
	}
	select {
	case <-handling.Done():
	case <-p.queue.Stopping():
		p.cancelHandlers(p.queue.Err())
	case <-timeout:
		p.cancelHandlers(ErrStopping)
	}
}

// receive hands records to free workers until ctx ends or the queue delivers no more.
func (p *pool) receive(ctx context.Context) error {
	free := p.config.Workers
	for {
		for range len(p.idle) {
			<-p.idle
			free++
		}
		if free == 0 {
			if !p.waitForWorker(ctx) {
				return nil
			}
			free++
			continue
		}

		deliveries, err := p.queue.Receive(ctx, free)
		if ctx.Err() != nil || isClosed(p.queue.DeliveryStopped()) {
			// ctx may have ended, and a canceled release would leave the records held.
			return p.release(context.WithoutCancel(ctx), deliveries)
		}
		if errors.Is(err, durable.ErrDrained) {
			if free == p.config.Workers {
				return nil
			}
			// OnFailure of a running handler can drop a dead record, which unblocks the next one.
			if !p.waitForWorker(ctx) {
				return nil
			}
			free++
			continue
		}
		if err != nil {
			return err
		}

		for _, delivery := range deliveries {
			p.deliveries <- delivery
		}
		free -= len(deliveries)
	}
}

// waitForWorker waits until a worker is idle again. It returns false if ctx ends first.
func (p *pool) waitForWorker(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-p.idle:
		return true
	}
}

// release gives back records that no handler has seen.
func (p *pool) release(ctx context.Context, deliveries []durable.Delivery) error {
	var canceled []durable.Delivery
	// OnFailure can be slow, so it runs when none of the records is held anymore.
	defer func() {
		for _, delivery := range canceled {
			p.notify(ctx, delivery, settlement{outcome: OutcomeCanceled, interrupted: true})
		}
	}()

	for _, delivery := range deliveries {
		released, err := p.queue.Release(ctx, delivery.Token)
		if err != nil {
			return err
		}
		if released.Canceled {
			canceled = append(canceled, delivery)
		}
	}
	return nil
}

// work stops Run if a handler ends the goroutine of the worker with runtime.Goexit.
func (p *pool) work(ctx context.Context) {
	returned := false
	defer func() {
		if !returned {
			p.stopWith(errGoexit)
		}
	}()

	for delivery := range p.deliveries {
		p.process(ctx, delivery)
		p.idle <- struct{}{}
	}
	returned = true
}

// handlerResult is how a handler ended.
type handlerResult struct {
	err error
	// interrupted means that a stop had canceled the handler's context by then.
	interrupted bool
}

// handlerCall is when a handler was called and for how long it ran. It is zero without a call.
type handlerCall struct {
	started  time.Time
	duration time.Duration
}

func (p *pool) process(ctx context.Context, delivery durable.Delivery) {
	// handle does not return if the handler calls runtime.Goexit, but the deferred call runs.
	handled := handlerResult{err: errGoexit}
	var call handlerCall
	defer func() { p.settle(context.WithoutCancel(ctx), delivery, handled, call) }()

	// A handler that settled its own record could let a second one run beside it.
	seen := delivery
	seen.Token = durable.Token{}
	handled = p.handle(ctx, seen, &call)
}

// handle sets call if it calls the handler, also if the handler never returns.
func (p *pool) handle(
	ctx context.Context,
	delivery durable.Delivery,
	call *handlerCall,
) handlerResult {
	if isClosed(delivery.Canceled()) {
		return handlerResult{err: ErrCanceled}
	}

	cancelable, cancel := context.WithCancelCause(ctx)
	var watcher sync.WaitGroup
	defer watcher.Wait()
	defer cancel(nil)
	watcher.Go(func() {
		select {
		case <-delivery.Canceled():
			cancel(ErrCanceled)
		case <-cancelable.Done():
		}
	})

	limited := cancelable
	if p.config.Timeout > 0 {
		var stopTimer context.CancelFunc
		limited, stopTimer = context.WithTimeout(cancelable, p.config.Timeout)
		defer stopTimer()
	}

	var err error
	panicked := catchPanic(func() {
		call.started = time.Now()
		defer func() { call.duration = time.Since(call.started) }()
		err = p.config.Handler(limited, delivery)
	})
	if panicked != nil {
		return handlerResult{err: panicked}
	}
	return handlerResult{err: err, interrupted: interruptedByStop(limited)}
}

// interruptedByStop reports whether a stop canceled the context of a handler that has just ended.
func interruptedByStop(ctx context.Context) bool {
	// Err comes first, because the cause is fixed once Err is set. Otherwise, a Cancel between the two
	// would look like a stop. The end of Config.Timeout gives DeadlineExceeded.
	if !errors.Is(ctx.Err(), context.Canceled) {
		return false
	}
	return !errors.Is(context.Cause(ctx), ErrCanceled)
}

// catchPanic returns the panic that ended call, or nil if call returned.
func catchPanic(call func()) (panicked *PanicError) {
	returned := false
	defer func() {
		// With GODEBUG=panicnil=1, recover also returns nil for a panic.
		value := recover()
		if !returned {
			panicked = &PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	call()
	returned = true
	return nil
}

// settlement is how an attempt ended, or why the queue did not confirm its result.
type settlement struct {
	// handlerErr is the handler's error, or the panic that reporting it caused.
	handlerErr error
	decision   durable.Decision
	// outcome means nothing beside an err, except for OutcomeCanceled.
	outcome Outcome
	// interrupted can also be true for a canceled record.
	interrupted bool
	failResult  durable.FailResult
	err         error
}

// unlessCanceled returns outcome, or OutcomeCanceled if the attempt ended a canceled record.
func unlessCanceled(outcome Outcome, canceled bool) Outcome {
	if canceled {
		return OutcomeCanceled
	}
	return outcome
}

// settle stores how a handler ended and calls the hooks. Its ctx never ends, so a stop cannot leave
// a result Unknown.
func (p *pool) settle(
	ctx context.Context,
	delivery durable.Delivery,
	handled handlerResult,
	call handlerCall,
) {
	settled := p.storeResultSafely(ctx, delivery.Token, handled)
	if settled.err != nil {
		p.stopUnconfirmed(ctx, delivery, settled)
		return
	}

	switch settled.outcome {
	case OutcomeRetried, OutcomeDead, OutcomeReleased, OutcomeCanceled:
		p.notify(ctx, delivery, settled)
	}

	called := !call.started.IsZero()
	if called && p.config.OnAttempt != nil {
		p.config.OnAttempt(ctx, Attempt{
			Delivery: delivery,
			Started:  call.started,
			Duration: call.duration,
			Outcome:  settled.outcome,
			Err:      settled.handlerErr,
		})
	}
}

// stopUnconfirmed stops Run with a ResultError. First, it releases a record whose result the queue
// refused.
func (p *pool) stopUnconfirmed(
	ctx context.Context,
	delivery durable.Delivery,
	settled settlement,
) {
	if settled.decision == durable.NotApplied {
		// A queue that needs maintenance refuses results but still accepts a release, which keeps the
		// attempt from counting. If it refuses that too, it has stopped, and Run returns that error.
		released, _ := p.queue.Release(ctx, delivery.Token)
		settled.outcome = unlessCanceled(settled.outcome, released.Canceled)
	}
	p.stopWith(&ResultError{
		ID:         delivery.ID,
		Decision:   settled.decision,
		HandlerErr: settled.handlerErr,
		Err:        settled.err,
	})
	if settled.outcome == OutcomeCanceled {
		p.notify(ctx, delivery, settled)
	}
}

// notify calls OnFailure.
func (p *pool) notify(ctx context.Context, delivery durable.Delivery, settled settlement) {
	if p.config.OnFailure == nil {
		return
	}

	failure := Failure{
		Delivery: delivery,
		Err:      settled.handlerErr,
		Released: settled.interrupted,
		Canceled: settled.outcome == OutcomeCanceled,
		Result:   settled.failResult,
	}
	if failure.Err == nil {
		failure.Err = ErrCanceled
	}
	p.config.OnFailure(ctx, failure)
}

// storeResultSafely catches panics, because the methods of the handler's error and the retry policy
// are application code.
func (p *pool) storeResultSafely(
	ctx context.Context,
	token durable.Token,
	handled handlerResult,
) (settled settlement) {
	panicked := catchPanic(func() { settled = p.storeResult(ctx, token, handled) })
	if panicked == nil {
		return settled
	}
	panicked.HandlerErr = handled.err
	return p.fail(ctx, token, panicked, true)
}

// storeResult makes the call of the queue that fits how the handler ended.
func (p *pool) storeResult(
	ctx context.Context,
	token durable.Token,
	handled handlerResult,
) settlement {
	if handled.err == nil {
		acked, err := p.queue.AckBatch(ctx, []durable.Token{token})
		return settlement{decision: acked.Decision, outcome: OutcomeAcknowledged, err: err}
	}

	var final *finalError
	if errors.As(handled.err, &final) {
		return p.fail(ctx, token, handled.err, true)
	}

	var snooze *snoozeError
	if errors.As(handled.err, &snooze) {
		request := durable.SnoozeRequest{Token: token, Delay: snooze.delay}
		snoozed, err := p.queue.Snooze(ctx, request)
		return settlement{
			handlerErr: handled.err,
			decision:   snoozed.Decision,
			outcome:    unlessCanceled(OutcomeSnoozed, snoozed.Canceled),
			err:        err,
		}
	}

	if handled.interrupted {
		released, err := p.queue.Release(ctx, token)
		return settlement{
			handlerErr:  handled.err,
			decision:    released.Decision,
			outcome:     unlessCanceled(OutcomeReleased, released.Canceled),
			interrupted: true,
			err:         err,
		}
	}

	return p.fail(ctx, token, handled.err, false)
}

func (p *pool) fail(
	ctx context.Context,
	token durable.Token,
	handlerErr error,
	final bool,
) settlement {
	request := durable.FailRequest{Token: token, Err: handlerErr, Final: final}
	failed, err := p.queue.Fail(ctx, request)
	outcome := OutcomeRetried
	if failed.Dead {
		outcome = OutcomeDead
	}
	return settlement{
		handlerErr: handlerErr,
		decision:   failed.Decision,
		outcome:    unlessCanceled(outcome, failed.Canceled),
		failResult: failed,
		err:        err,
	}
}
