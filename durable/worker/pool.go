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

// queueError returns why the queue stopped, or nil while it runs.
func (p *pool) queueError() error {
	if !isClosed(p.queue.Stopping()) {
		return nil
	}
	// Once Stopping is closed, Receive takes no record and returns the queue's error at once.
	_, err := p.queue.Receive(context.Background(), 1)
	return err
}

func isClosed(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

// watch waits for a stop, then cancels the handlers if the queue stops or the stop takes too long.
// It returns when their context ends.
func (p *pool) watch(receiving, handling context.Context) {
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
		p.cancelHandlers(p.queueError())
	case <-timeout:
		p.cancelHandlers(ErrStopping)
	}
}

// receive hands records to free workers until ctx ends or the queue delivers no more.
func (p *pool) receive(ctx context.Context) error {
	free := p.config.Workers
	drained := false
	for {
		if free == 0 || drained {
			select {
			case <-ctx.Done():
				return nil
			case <-p.idle:
				free++
			}
		}
		for range len(p.idle) {
			<-p.idle
			free++
		}

		deliveries, err := p.queue.Receive(ctx, free)
		if ctx.Err() != nil || isClosed(p.queue.DeliveryStopped()) {
			// ctx may have ended, and a canceled release would leave the records held.
			return p.release(context.WithoutCancel(ctx), deliveries)
		}
		drained = errors.Is(err, durable.ErrDrained)
		if drained && free == p.config.Workers {
			return nil
		}
		if drained {
			// OnFailure of a running handler can drop a dead record, which unblocks the next one.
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

// release gives back records that no handler has seen.
func (p *pool) release(ctx context.Context, deliveries []durable.Delivery) error {
	for _, delivery := range deliveries {
		if _, err := p.queue.Release(ctx, delivery.Token); err != nil {
			return err
		}
	}
	return nil
}

func (p *pool) work(ctx context.Context) {
	finished := false
	defer func() {
		if !finished {
			p.stopWith(errGoexit)
		}
	}()
	for delivery := range p.deliveries {
		p.process(ctx, delivery)
		p.idle <- struct{}{}
	}
	finished = true
}

// outcome is how a handler ended. If stopped is set, a stop had canceled its context by then.
type outcome struct {
	err     error
	stopped bool
}

func (p *pool) process(ctx context.Context, delivery durable.Delivery) {
	// handle does not return if the handler calls runtime.Goexit, but the deferred call runs.
	handled := outcome{err: errGoexit}
	defer func() { p.settle(context.WithoutCancel(ctx), delivery, handled) }()
	// A handler that settled its own record could let a second one run beside it.
	seen := delivery
	seen.Token = durable.Token{}
	handled = p.handle(ctx, seen)
}

func (p *pool) handle(ctx context.Context, delivery durable.Delivery) outcome {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if p.config.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, p.config.Timeout)
		defer cancel()
	}

	var err error
	if panicked := catchPanic(func() { err = p.config.Handler(ctx, delivery) }); panicked != nil {
		return outcome{err: panicked}
	}
	// The handler's own time limit gives DeadlineExceeded instead.
	return outcome{err: err, stopped: errors.Is(ctx.Err(), context.Canceled)}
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

// answer is what the queue said to a reported result.
type answer struct {
	// reported is the handler's error, or the panic that reporting it caused.
	reported error
	decision durable.Decision
	released bool
	failed   durable.FailResult
	err      error
}

// settle reports how a handler ended. Its ctx never ends, so a stop cannot leave a result Unknown.
func (p *pool) settle(ctx context.Context, delivery durable.Delivery, handled outcome) {
	result := p.report(ctx, delivery.Token, handled)
	if result.err != nil {
		if result.decision == durable.NotApplied && !result.released {
			// In maintenance, the queue still accepts a release, which keeps the attempt from
			// counting. If it refuses one, it has stopped, and Run returns that error.
			_, _ = p.queue.Release(ctx, delivery.Token)
		}
		p.stopWith(&ResultError{
			ID:         delivery.ID,
			Decision:   result.decision,
			HandlerErr: result.reported,
			Err:        result.err,
		})
		return
	}

	failed := result.released || result.failed.Decision == durable.Applied
	if failed && p.config.OnFailure != nil {
		p.config.OnFailure(ctx, Failure{
			Delivery: delivery,
			Err:      result.reported,
			Released: result.released,
			Result:   result.failed,
		})
	}
}

// report catches panics, because the methods of the handler's error and the retry policy are
// application code.
func (p *pool) report(ctx context.Context, token durable.Token, handled outcome) (result answer) {
	panicked := catchPanic(func() { result = p.send(ctx, token, handled) })
	if panicked == nil {
		return result
	}
	panicked.HandlerErr = handled.err
	return p.fail(ctx, token, panicked, true)
}

func (p *pool) send(ctx context.Context, token durable.Token, handled outcome) answer {
	if handled.err == nil {
		acked, err := p.queue.AckBatch(ctx, []durable.Token{token})
		return answer{decision: acked.Decision, err: err}
	}
	var final *finalError
	if errors.As(handled.err, &final) {
		return p.fail(ctx, token, handled.err, true)
	}
	var snooze *snoozeError
	if errors.As(handled.err, &snooze) {
		request := durable.SnoozeRequest{Token: token, Delay: snooze.delay}
		snoozed, err := p.queue.Snooze(ctx, request)
		return answer{reported: handled.err, decision: snoozed.Decision, err: err}
	}
	if handled.stopped {
		released, err := p.queue.Release(ctx, token)
		return answer{
			reported: handled.err, decision: released.Decision, released: true, err: err,
		}
	}
	return p.fail(ctx, token, handled.err, false)
}

func (p *pool) fail(ctx context.Context, token durable.Token, err error, final bool) answer {
	request := durable.FailRequest{Token: token, Err: err, Final: final}
	failed, failErr := p.queue.Fail(ctx, request)
	return answer{reported: err, decision: failed.Decision, failed: failed, err: failErr}
}
