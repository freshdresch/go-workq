package runner

import "context"

// Items adapts a per-item handler. Ordinary errors, including context errors, become failures.
// It continues after failures and checks cancellation between items. Uncalled positions are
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
				results[index] = Result{State: ResultFailed, Err: err}
			}
		}
		return results
	}
}

// WholeBatch adapts a batch operation. Nil means every position succeeded. An error fails every
// position with uncertain effects. Retrying requires every operation to tolerate duplicate effects.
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
		results := make([]Result, len(items))
		for index := range results {
			results[index] = Result{State: ResultFailed, Err: err}
		}
		return results
	}
}

// PeerCanceled reports an attempted operation that a runner abort interrupted. Call it only after
// ctx is canceled. Without a runner abort, it makes the whole response invalid, so report your own
// timeout or a canceled sibling with ResultFailed.
func PeerCanceled(ctx context.Context) Result {
	err := ctx.Err()
	return Result{State: ResultInterrupted, Err: err, peerCanceled: err != nil}
}
