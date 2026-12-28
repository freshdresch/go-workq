package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/freshdresch/go-workq/workq"
)

// runSupervisor aborts a whole run at its first failure. It records the failure and then cancels
// abortCtx, which ends the sources, the queue calls, and the handlers. The errors that they return
// because of the abort are not failures, so abortedError and ignoreAbort keep them out.
type runSupervisor struct {
	abort context.CancelFunc

	mutex       sync.Mutex
	failures    []error
	abortReason error
}

func (supervisor *runSupervisor) failAndAbort(stage string, err error) {
	supervisor.mutex.Lock()
	supervisor.failures = append(supervisor.failures, fmt.Errorf("%s: %w", stage, err))
	supervisor.mutex.Unlock()
	supervisor.abort()
}

// requestAbort is for an abort without a failure, such as at the end of the grace period.
func (supervisor *runSupervisor) requestAbort(reason error) {
	supervisor.mutex.Lock()
	if supervisor.abortReason == nil {
		supervisor.abortReason = reason
	}
	supervisor.mutex.Unlock()
	supervisor.abort()
}

// err returns the failures. Without any, it returns the reason of the abort, or nil.
func (supervisor *runSupervisor) err() error {
	supervisor.mutex.Lock()
	defer supervisor.mutex.Unlock()
	if len(supervisor.failures) > 0 {
		return errors.Join(supervisor.failures...)
	}
	return supervisor.abortReason
}

// consumeOrAbort consumes until the queue is drained or the run is aborted. If the handler or the
// queue fails, it aborts the run.
func (supervisor *runSupervisor) consumeOrAbort(
	ctx context.Context,
	queue *workq.Queue[int],
	stage string,
	handler func(context.Context, []int) error,
) {
	var handlerErr error
	err := queue.Consume(ctx, func(ctx context.Context, batch []int) error {
		handlerErr = handler(ctx, batch)
		if handlerErr == nil {
			return nil
		}
		var aborted abortedError
		if !errors.As(handlerErr, &aborted) {
			supervisor.failAndAbort(stage, handlerErr)
		}
		return handlerErr
	})
	if handlerErr != nil {
		return
	}
	if failure := ignoreAbort(ctx, err); failure != nil {
		supervisor.failAndAbort(stage, failure)
	}
}

// abortedError is what a handler returns if it stopped early only because its context ended.
type abortedError struct{ reason error }

func (aborted abortedError) Error() string { return aborted.reason.Error() }
func (aborted abortedError) Unwrap() error { return aborted.reason }

// ignoreAbort returns the error of a queue call, or nil if the call only reports the end of ctx.
func ignoreAbort(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

// drainQueue waits for the producers, closes the queue, and waits until the consumers have emptied
// it. If graceCtx reaches its deadline first, drainQueue aborts the run and goes on waiting.
func drainQueue(
	graceCtx context.Context,
	queue *workq.Queue[int],
	producers *sync.WaitGroup,
	consumers *sync.WaitGroup,
	supervisor *runSupervisor,
) {
	graceEnded := make(chan struct{})
	stopWatching := context.AfterFunc(graceCtx, func() {
		defer close(graceEnded)
		if errors.Is(graceCtx.Err(), context.DeadlineExceeded) {
			supervisor.requestAbort(graceCtx.Err())
		}
	})

	producers.Wait()
	queue.Close()
	consumers.Wait()

	if !stopWatching() {
		<-graceEnded
	}
}
