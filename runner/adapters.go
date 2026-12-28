package runner

import (
	"context"
	"errors"
)

// Items adapts a per-item handler. An error fails its item, unless a runner abort interrupted it.
// An item is interrupted if the runner has aborted and the error matches the error or the cause of
// the runner's context. Any other error is a failure, also during an abort, and so is a timeout of
// the handler while the runner has not aborted.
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
	runnerCtx := runnerContext(ctx)
	if runnerCtx.Err() == nil {
		return Result{State: ResultFailed, Err: err}
	}
	if errors.Is(err, runnerCtx.Err()) || errors.Is(err, context.Cause(runnerCtx)) {
		return PeerCanceled(runnerCtx)
	}
	return Result{State: ResultFailed, Err: err}
}

type runnerContextKey struct{}

// runnerContext returns the runner's own context, also when ctx was derived with a timeout.
// Without a runner, such as in a test of a handler, it returns ctx.
func runnerContext(ctx context.Context) context.Context {
	if runnerCtx, ok := ctx.Value(runnerContextKey{}).(context.Context); ok {
		return runnerCtx
	}
	return ctx
}

// PeerCanceled reports an attempted operation that a runner abort interrupted. Call it only after
// ctx is canceled. Without a runner abort, it makes the whole response invalid, so report your own
// timeout or a canceled sibling with ResultFailed.
func PeerCanceled(ctx context.Context) Result {
	err := ctx.Err()
	return Result{State: ResultInterrupted, Err: err, peerCanceled: err != nil}
}
