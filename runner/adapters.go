package runner

import (
	"context"
	"errors"
)

// errAnotherAbort is the failure of an item that Items skipped because of another runner.
var errAnotherAbort = errors.New(
	"runner: item not attempted, because an abort of another runner ended the context",
)

// Items adapts a per-item handler. An error fails its item, unless an abort of the runner
// interrupted it. An item is interrupted if the abort ended ctx and the error wraps ctx.Err() or
// context.Cause(ctx). Any other error is a failure, also during an abort, such as a timeout of the
// handler or an error that equals the reason of the abort. Some calls report a cancellation with an
// error of their own, such as "signal: killed" from os/exec. If ctx has ended, return
// errors.Join(ctx.Err(), err) for them.
//
// Items continues after failures, and failure policy takes effect after the entire batch response
// returns. If an abort ended ctx, it leaves the remaining positions unattempted. If ctx ended for
// another reason, such as a timeout around the adapter, it still calls handler for each of them.
func Items[T any](handler func(context.Context, T) error) func(context.Context, []T) []Result {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, items []T) []Result {
		results := make([]Result, len(items))
		for index, item := range items {
			if ctx.Err() != nil && abortIn(ctx) != nil {
				for remaining := index; remaining < len(items); remaining++ {
					results[remaining] = Result{State: ResultUnattempted, byAbort: true}
				}
				break
			}

			results[index].State = ResultSucceeded
			if err := handler(ctx, item); err != nil {
				results[index] = failedOrInterrupted(ctx, err)
			}
		}
		return results
	}
}

// batchError is the error of one failed WholeBatch call. Its results share the pointer, so the
// runner records the failure once and gives the error of the handler to everything else.
type batchError struct {
	err error
}

func (e *batchError) Error() string { return e.err.Error() }
func (e *batchError) Unwrap() error { return e.err }

// WholeBatch adapts a batch operation. Nil means every position succeeded. An error fails every
// position with uncertain effects, or interrupts every position by the rule of [Items]. A failure
// takes one place in Summary.Failures, whatever the size of the batch. Retrying requires every
// operation to tolerate duplicate effects.
//
// The Err of each result wraps the error of handler. If the caller replaces or wraps it, the runner
// records that result as a failure of its own.
func WholeBatch[T any](
	handler func(context.Context, []T) error,
) func(context.Context, []T) []Result {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, items []T) []Result {
		err := handler(ctx, items)
		if err == nil {
			return nil
		}

		result := failedOrInterrupted(ctx, err)
		result.Err = &batchError{err: err}
		results := make([]Result, len(items))
		for index := range results {
			results[index] = result
		}
		return results
	}
}

func failedOrInterrupted(ctx context.Context, err error) Result {
	failed := Result{State: ResultFailed, Err: err}
	if ctx.Err() == nil {
		return failed
	}
	abort := abortIn(ctx)
	if abort == nil {
		return failed
	}
	// Some calls, such as those of net/http, return the cause of the context.
	if !errors.Is(err, ctx.Err()) && !errors.Is(err, abort) {
		return failed
	}
	return Result{State: ResultInterrupted, Err: err, byAbort: true}
}

// abortIn returns the abort that ended ctx, which can be of another runner, or nil.
func abortIn(ctx context.Context) *abortError {
	var abort *abortError
	if errors.As(context.Cause(ctx), &abort) {
		return abort
	}
	return nil
}

// PeerCanceled reports an attempted operation that the end of ctx interrupted. Call it only after
// ctx has ended, or the whole response is invalid. If an abort of the runner ended ctx, the item is
// interrupted. If ctx ended for another reason, such as your own timeout, the item failed with
// ctx.Err().
func PeerCanceled(ctx context.Context) Result {
	err := ctx.Err()
	if err == nil {
		return Result{State: ResultInterrupted}
	}
	if abortIn(ctx) == nil {
		return Result{State: ResultFailed, Err: err}
	}
	return Result{State: ResultInterrupted, Err: err, byAbort: true}
}
