package runner

import (
	"context"
	"errors"
)

// Items adapts a per-item handler. An error fails its item, unless a runner abort interrupted it.
// An item is interrupted if the abort ended ctx and the error wraps ctx.Err() or
// context.Cause(ctx). Any other error is a failure, also during an abort, such as a timeout of the
// handler or an error that equals the reason of the abort.
//
// Items continues after failures and checks cancellation between items. Uncalled positions are
// unattempted. Failure policy therefore takes effect after the entire batch response returns.
// Call the adapter with the context that the runner passes, and put timeouts inside handler. If
// another context ends first, the unattempted positions make the response invalid.
func Items[T any](handler func(context.Context, T) error) func(context.Context, []T) []Result {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, items []T) []Result {
		results := make([]Result, len(items))
		for index, item := range items {
			if ctx.Err() != nil {
				for remaining := index; remaining < len(items); remaining++ {
					results[remaining].State = ResultUnattempted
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

// WholeBatch adapts a batch operation. Nil means every position succeeded. An error fails every
// position with uncertain effects, or interrupts every position by the rule of [Items]. A failure
// takes one place in Summary.Failures, whatever the size of the batch. Retrying requires every
// operation to tolerate duplicate effects.
//
// Compare State and Err in a test of a handler, because the results of a failed call also carry a
// mark that no other Result equals.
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
		failure := err // Taking the address of err would allocate for each successful call.
		result.batchErr = &failure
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
	var abort *abortRecord
	if !errors.As(context.Cause(ctx), &abort) {
		return failed
	}
	// Some calls, such as those of net/http, return the cause of the context.
	if !errors.Is(err, ctx.Err()) && !errors.Is(err, abort) {
		return failed
	}
	return Result{State: ResultInterrupted, Err: err, abort: abort}
}

// PeerCanceled reports an attempted operation that a runner abort interrupted. Call it only after
// ctx is canceled. Without a runner abort, it makes the whole response invalid, so report your own
// timeout or a canceled sibling with ResultFailed.
func PeerCanceled(ctx context.Context) Result {
	err := ctx.Err()
	return Result{State: ResultInterrupted, Err: err, peerCanceled: err != nil}
}
