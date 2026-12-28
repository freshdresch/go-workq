// Package worker runs concurrent handlers on a durable queue and reports each result to it.
// Delivery is at least once. A crash, a fault of the queue, or a handler that fails after its
// effect can repeat work, so handlers need idempotent effects. For handlers that work on batches,
// start from examples/batches in the repository.
package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/internal/defaults"
)

// Handler processes one attempt. Returning nil acknowledges the record, even if ctx has ended.
// Any other error fails the attempt, unless it wraps [Snooze] or a stop had already canceled ctx.
// A panic also fails it, and the process continues, so data that handlers share can be damaged.
// A call of runtime.Goexit fails it too, and stops Run.
//
// The context carries the values of Run's context, but not its cancellation or deadline. It ends
// when the handler returns. If it ends earlier, [context.Cause] returns:
//
//   - [context.DeadlineExceeded] after Config.Timeout
//   - [ErrStopping] after Config.StopTimeout
//   - [ErrCanceled] after a Cancel of the record
//   - the error of the queue if it stopped
//
// A canceled record does not run again, whatever error the handler returns. Returning nil still
// acknowledges it, unless the queue needs maintenance and refuses the Ack. If the Cancel comes
// before the call, Run does not call the handler.
//
// A handler that ignores its canceled context blocks Run. Run settles the record, so the delivery
// that the handler gets has no Token.
type Handler func(ctx context.Context, delivery durable.Delivery) error

// Config configures [Run].
type Config struct {
	// Workers is the number of concurrent handler calls. Zero means 16. The queue can keep fewer
	// busy, so set durable.Config.Deliveries to the workers of all calls of Run together.
	Workers int

	Handler Handler

	// Timeout cancels the handler's context after this long. Zero means 1 minute, and a negative value
	// means no limit. A longer one needs a longer StopTimeout.
	Timeout time.Duration

	// StopTimeout is how long a stop waits before it cancels running handlers. Zero means 20 seconds,
	// and a negative value means no limit. It should exceed the normal time of a handler, because an
	// attempt that a stop cancels does not count, and one that is canceled at every restart never
	// finishes. A retry policy that blocks also blocks a stop.
	StopTimeout time.Duration

	// OnFailure, if set, is called after a handler failed and the queue stored the result. It is also
	// called whenever an attempt ended a canceled record, even after a snooze. It misses the attempts
	// that the end of a session interrupted. Its context carries the values of Run's context and
	// never ends, and Run waits for the call. Calls can overlap, and a panic in it is not caught.
	//
	// It can drop a dead record, such as to let the later records of its durable.Entry.SerialKey run.
	// The section "Let later records run" of durable/README.md in the repository shows how, and what
	// else that needs. Do not wait here for the record that the drop unblocks, because during a drain
	// it starts only after a handler that still runs has finished, together with its OnFailure.
	OnFailure func(ctx context.Context, failure Failure)

	// OnAttempt, if set, is called once for each attempt whose handler was called and whose result the
	// queue stored, also for a successful one, such as to measure it. It has the context of OnFailure.
	// Calls can overlap, and a panic in it is not caught. It runs in the goroutine of the worker,
	// which takes no new record until it returns. If both are called, OnFailure comes first. It misses
	// the attempts of each [*ResultError].
	OnAttempt func(ctx context.Context, attempt Attempt)
}

const (
	defaultTimeout     = time.Minute
	defaultStopTimeout = 20 * time.Second
)

func (c Config) withDefaults() Config {
	c.Workers = cmp.Or(c.Workers, defaults.Workers)
	c.Timeout = cmp.Or(c.Timeout, defaultTimeout)
	c.StopTimeout = cmp.Or(c.StopTimeout, defaultStopTimeout)
	return c
}

// Outcome is how an attempt ended.
type Outcome uint8

const (
	// OutcomeUnknown is the zero value, which no attempt has.
	OutcomeUnknown Outcome = iota
	// OutcomeAcknowledged means that the handler returned nil.
	OutcomeAcknowledged
	// OutcomeRetried means that the attempt failed and that the record runs again.
	OutcomeRetried
	// OutcomeDead means that the attempt failed and that the record is dead.
	OutcomeDead
	// OutcomeSnoozed means that the handler returned a [Snooze].
	OutcomeSnoozed
	// OutcomeReleased means that a stop interrupted the attempt, so it does not count.
	OutcomeReleased
	// OutcomeCanceled means that the attempt ended a canceled record without success, also by a snooze
	// or after a stop.
	OutcomeCanceled
)

// String returns the outcome name, or Outcome(n) for an undeclared value n.
func (o Outcome) String() string {
	switch o {
	case OutcomeUnknown:
		return "unknown"
	case OutcomeAcknowledged:
		return "acknowledged"
	case OutcomeRetried:
		return "retried"
	case OutcomeDead:
		return "dead"
	case OutcomeSnoozed:
		return "snoozed"
	case OutcomeReleased:
		return "released"
	case OutcomeCanceled:
		return "canceled"
	default:
		return "Outcome(" + strconv.Itoa(int(o)) + ")"
	}
}

// Attempt describes a call of a handler whose result the queue stored.
type Attempt struct {
	Delivery durable.Delivery
	// Started is when Run called the handler.
	Started time.Time
	// Duration is how long the call took, without the time to store its result.
	Duration time.Duration
	Outcome  Outcome
	// Err is nil for OutcomeAcknowledged. For OutcomeSnoozed, it is the handler's error, and otherwise
	// that of the [Failure].
	Err error
}

// Failure describes an attempt that did not succeed. A snoozed attempt is not a failure, unless it
// ended a canceled record.
type Failure struct {
	Delivery durable.Delivery
	// Err is the handler's error. It is a *PanicError if the handler, a method of its error, or
	// the retry policy panicked, and [ErrCanceled] if a canceled record ended without such an error.
	Err error
	// Released reports that a stop interrupted the attempt, so it does not count.
	Released bool
	// Canceled reports that the attempt ended a canceled record, so it does not run again. Check it
	// first, because Released can be true too.
	Canceled bool
	// Result says whether the record is dead or when it is retried. It is zero unless the queue
	// stored a failure.
	Result durable.FailResult
}

// Run processes records until a stop, and returns once all its handlers have returned. It
// returns nil after ctx is canceled, after StopDelivery, and when the queue is drained after
// StopAdmission. To find out whether a nil means that the queue is drained, check that ctx.Err is
// nil and that the channel from DeliveryStopped is open.
//
// If the queue stops, Run cancels the handlers and returns the queue's error. The error also holds
// a [*ResultError] for each result that the queue did not confirm. [ResultErrors] returns them.
//
// A canceled ctx only stops new work. Running handlers continue until Config.StopTimeout. A
// drain waits for scheduled retries, which can take days.
//
// Run does not close the queue. Close it only after Run returns, because Close, Abort, or a fault
// makes the next Open count every attempt that has not been reported. Several calls can share a
// queue, and each gets any of its records. Run returns [durable.ErrInvalidInput] for an invalid
// argument.
func Run(ctx context.Context, queue *durable.Queue, config Config) error {
	if err := validate(ctx, queue, config); err != nil {
		return err
	}
	config = config.withDefaults()

	receiving, stopReceiving := context.WithCancel(ctx)
	handling, cancelHandlers := context.WithCancelCause(context.WithoutCancel(ctx))
	p := &pool{
		queue:          queue,
		config:         config,
		deliveries:     make(chan durable.Delivery),
		idle:           make(chan struct{}, config.Workers),
		stopReceiving:  stopReceiving,
		cancelHandlers: cancelHandlers,
	}

	var workers sync.WaitGroup
	for range config.Workers {
		workers.Go(func() { p.work(handling) })
	}
	var watcher sync.WaitGroup
	watcher.Go(func() { p.cancelHandlersOnStop(receiving, handling) })

	receiveErr := p.receive(receiving)
	stopReceiving()

	close(p.deliveries)
	workers.Wait()
	// Until all handlers have returned, the watcher must still be able to cancel them.
	cancelHandlers(nil)
	watcher.Wait()

	return errors.Join(queue.Err(), receiveErr, errors.Join(p.errs...))
}

func validate(ctx context.Context, queue *durable.Queue, config Config) error {
	if ctx == nil {
		return fmt.Errorf("nil context: %w", durable.ErrInvalidInput)
	}
	if queue == nil {
		return fmt.Errorf("nil queue: %w", durable.ErrInvalidInput)
	}
	if config.Handler == nil {
		return fmt.Errorf("nil handler: %w", durable.ErrInvalidInput)
	}
	if config.Workers < 0 {
		return fmt.Errorf("%d workers: %w", config.Workers, durable.ErrInvalidInput)
	}
	return nil
}
