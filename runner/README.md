# runner

`runner` owns a bounded `workq` queue, a fixed worker group, submission admission, optional retries, and terminal cleanup. `New` starts a single-use runner after validating its configuration. The owner must call `Shutdown`, `StopAdmission` followed by `Wait`, or `Abort` followed by `Wait`. Construct a new runner for another run.

This program processes three jobs with two workers and then stops:

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/freshdresch/go-workq/runner"
)

type job struct{ id int }

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	pool, err := runner.New(runner.Config[job]{
		Capacity: 4,
		Workers:  2,
		Handler: runner.Items(func(_ context.Context, item job) error {
			if item.id < 0 {
				return errors.New("invalid job")
			}
			return nil
		}),
	})
	if err != nil {
		return err
	}

	jobs := []job{{id: 1}, {id: 2}, {id: 3}}
	accepted, err := pool.SubmitBatch(ctx, jobs)
	if err != nil {
		// The runner owns jobs[:accepted], even after an error. The rest is still yours.
		pool.Abort(fmt.Errorf("submit after %d jobs: %w", accepted, err))
	}
	if err := pool.Shutdown(ctx); err != nil {
		return err
	}

	summary := pool.Summary()
	fmt.Println(summary.Accepted, summary.Succeeded, summary.Failed, summary.Abandoned)
	return nil
}
```

It prints `3 3 0 0`. `Shutdown` stops admission and waits until the accepted jobs are finished.

A handler gets the items that are there, up to `Queue.MaxReceiveBatch`. **The runner never waits for a fuller batch.** To do that, [collect items for a limited time](../workq/README.md#collect-a-batch-for-a-limited-time) from a `workq` queue, and submit each batch as one item.

See [executable examples](example_test.go) for a finite job, service shutdown, external abort, native partial results, retries, resource release, and two-stage supervision.

## Submit and reconcile

`SubmitBatch(ctx, items)` returns the exact accepted prefix length, even on error. The runner owns `items[:n]`, and the caller owns `items[n:]`. Release or retry only that suffix. Never replay the accepted prefix because the submission returned an error. Acceptance does not establish success. Accepted items can reach handlers and terminal callbacks before submission returns.

The runner shallow-copies values into its queue. After submission returns, callers may reuse slice storage but must not concurrently mutate shared accepted payloads. A handler borrows its input slice and must not retain or modify its slots. Join asynchronous processing before claiming success, or define an application ownership transfer that counts as success.

The submission context controls publication only. Canceling it after acceptance does not cancel handlers. A pre-canceled nonempty call accepts nothing after checking the admission gate, while `workq.Push` accepts an item if there is room. Cancellation racing publication can still accept a prefix through the queue's fast path. After admission closes, all new calls return zero and `ErrStopped`, even with a canceled context or an empty batch. An admitted empty batch succeeds. Admitted calls can keep publishing during graceful drain until their own cancellation or runner abort.

`OnTerminal` runs once per accepted occurrence in all terminal states. Duplicate payload values are separate occurrences. When it owns resource release, handlers must not release those resources too. Callback calls can overlap on workers. Queued abort cleanup invokes callbacks after workers exit. A callback error records cleanup failure and aborts even under `FailureModeContinue`. Other callbacks still run. The application must retain information needed to repair failed external cleanup.

## Results and retries

A nil handler response means every position succeeded. A non-nil response must have one valid `Result` per input position, and the handler must set the state of each one. The zero state, `ResultUnknown`, is invalid, so a position that the handler skips by mistake does not count as a success. `ResultSucceeded` requires no error. `ResultFailed` requires an error. `ResultUnattempted` requires no error and runner abort. `ResultInterrupted` is valid only from the helpers `PeerCanceled`, `Items`, and `WholeBatch`.

Return `PeerCanceled(ctx)` for an attempted operation that the end of its context interrupted. If an abort of the runner ended the context, the item is abandoned. If it ended for another reason, such as your own timeout, the item fails with `ctx.Err()`. A `PeerCanceled` result from a context that has not ended makes the whole response invalid. Invalid responses abort, establish no successes, and are never retried.

`Items` and `WholeBatch` turn the error of a handler into results. If an abort ended the context of the handler and the error wraps `ctx.Err()` or `context.Cause(ctx)`, the items count as abandoned, as with `PeerCanceled`. If the run has no failures, `Wait` returns the reason of the abort. The error of an interrupted handler, such as a failed rollback that it joins with `ctx.Err()`, reaches only `OnTerminal`. Some calls report a cancellation with an error of their own, such as `signal: killed` from `os/exec`. If the context has ended, return `errors.Join(ctx.Err(), err)` for them. Any other error is a failure, also during an abort. That includes a timeout that your handler sets itself, an error that equals the reason of the abort, and an abort of another runner that ends a merged context. In that last case, the item counts as abandoned if this runner aborts too.

The helpers find the abort in `context.Cause(ctx)`. If you build a context by hand, for example from `context.WithoutCancel`, cancel it with `context.Cause(ctx)` of the handler's context. Otherwise the abort looks like a failure.

`Items` continues after ordinary item failures in the same batch. If an abort ended its context, it leaves the remaining items unattempted. If the context ended for another reason, it still calls the handler for each of them. Failure policy applies when the whole batch returns. Use `Queue.MaxReceiveBatch: 1` for an item-sized failure boundary. `WholeBatch` maps a failure to every position, and `OnTerminal` gets it for each item. It takes one place in `Summary.Failures` and in the error of `Wait`, whatever the size of the batch. A result whose `Err` you replace or wrap gets a place of its own. `WholeBatch` cannot infer which external writes committed. Prefer native per-position results for partial progress. Failed and abandoned items can have external effects. Neither terminal callbacks nor `Wait` provide durable acknowledgment.

Retries are disabled by default. A non-nil `RetryConfig` requires positive `MaxAttempts`, including the original attempt, and a callable `Delay`. `Delay` gets a `FailedAttempt` with the number of the attempt, the maximum, and the error. It must return promptly and support concurrent calls. It is called once for each failed item that has attempts left, even after an abort. It must return a nonnegative duration even when declining retry. A negative delay aborts in either failure mode. Retrying ambiguous effects requires idempotency or application reconciliation.

Retries stay in worker-held storage. A worker finishes its held subset before acquiring fresh work. Long delays can occupy every worker and block submission. Abort cancels retry waits. Intermediate failures that later succeed add attempts but do not make the final result fail. Terminal failures remain failures even if abort races them. Retry candidates become abandoned on abort and preserve their latest ordinary error. An item that the abort of this runner left unattempted has zero attempts unless earlier attempts occurred. An item that `Items` skipped because of an abort of another runner has a failed attempt.

## Stop, abort, and join

Stop service sources first, then call `Shutdown` with a fresh grace context derived from `context.Background()`. Separately join source goroutines that the application started. `StopAdmission` closes admission synchronously and starts drain. `Wait` joins but does not stop an open runner. `Shutdown` stops admission and joins. Grace cancellation, including explicit cancellation, requests global abort. A cancellation observed by any concurrent `Shutdown` caller can abort the shared run. It is not a private timeout on waiting.

`Abort(cause)` closes admission, cancels the runner context, and closes `Aborting` before returning. In a handler, `context.Cause(ctx)` then returns an error that wraps the one of `AbortCause`, so compare it with `errors.Is`. `Abort` does not join. Nil cause means `ErrAborted`. The first committed cause wins. `AbortCause` can observe that cause before publication finishes. Observing `Aborting` closed guarantees publication finished. `Done` and `Wait` require every admitted submission, worker, and terminal callback to finish. A late abort after completion changes nothing. Completion racing grace cancellation can resolve either way. After completion wins, later grace expiration cannot alter the outcome.

Deadlines are cooperative. Shutdown can exceed its grace period while application functions remain blocked. Handlers, terminal callbacks, and retry policies must support concurrent calls. They must not join their own runner or block submitting to it. The runner does not recover application panics. Normal completion guarantees require application functions to return without `runtime.Goexit`.

## Compose stages

The [pipeline example](example_test.go) has two stages with different item types, and its supervisor takes them through a small interface. Create downstream stages first. Forward with the upstream handler context, and forward in batches. On an Apple M3 Pro, `Submit` took about 480 ns and 13 allocations with a context that can end, and 140 ns and one allocation with `context.Background()`. `SubmitBatch` with 32 items took about 15 ns for each item, also with a context that can end. Reconcile every returned forwarding prefix immediately. Downstream acceptance means ownership transfer only when the application defines that transfer as upstream success. It does not prove downstream processing success. Retry only unaccepted forwarding suffixes. Retrying a whole upstream operation can duplicate already accepted downstream work. The pipeline example disables upstream retries for this reason.

Keep an application-owned supervisor active while shutting down stages in upstream-to-downstream order. Watch each stage's `Aborting` and `Done`, disable handled channels, and propagate an abort cause to all dependent stages before joining any stage. If `Done` arrives first, inspect `AbortCause` and propagate it when non-nil. A gracefully completed stage leaves `Aborting` open forever. Join the supervisor too. The example preserves stage attribution across forwarding failures.

`FailureModeContinue` still returns a final failure, but provides no early operational-failure notification. A supervisor can inspect `Wait` after `Done` for those completed failures. Use `FailureModeAbort` when dependent stages need prompt cancellation. Early publication lets a peer release resources needed by a blocked terminal callback. It does not resolve arbitrary dependency cycles or noncooperative functions.

Self-feeding tasks need outstanding-work accounting and inline overflow processing. Use the existing [workq self-feeding recipe](../workq/lifecycle.md#self-feeding-queues). Blocking recursive submission can deadlock every worker. The runner does not infer quiescence or support recursive completion rules.

## Reports and memory

Read final `Summary` and `Diagnostics` after `Wait`. Accepted occurrences then reconcile as `Accepted == Succeeded + Failed + Abandoned`. Live counts can represent different instants and need not reconcile. Each `Summary` call costs O(workers + retained failures): it reads the worker counters and copies the retained failure records. Returned failure slices are detached, but application error objects remain shared and immutable. `Wait` returns an aggregate of retained operational failures, otherwise the abort cause, otherwise nil. `errors.Is` matches retained causes. `ErrOmittedFailures` reports truncation. `AbortCause` remains in `Summary` even when operational failures take precedence in `Wait`.

`ErrorLimit` defaults to 16 and bounds retained failures by count. A failed `WholeBatch` call counts as one. It does not bound bytes because an error can retain arbitrary objects. Omitted failures are counted. Queue diagnostics describe transfers, waits, and wakes, not terminal outcomes. Abort cleanup receives count as transfers too.

For queue capacity C, W workers, and effective receive limit B, the queue and worker payload arrays contain C + W*B slots. Retry subsets compact in place without a second payload batch. After workers exit, abort cleanup uses another B-slot payload buffer. Workers hold O(W*B) outcome and retry metadata, and cleanup has B outcomes. Loop variables, callback arguments, and in-place swaps add O(W) transient payload value copies. `Submit` also creates a one-element submission slice per call. `Items` and failing `WholeBatch` allocate at most B result entries per invocation. Native response storage belongs to the handler and must remain stable until the runner consumes it.

Accounting uses one atomic Accepted counter and four atomic outcome counters per worker, plus four for queued cleanup. Outcome counters track Succeeded, Failed, Abandoned, and Attempts.

P concurrent admitted submissions add O(P) bookkeeping. Callers whose context has a nil `Done` channel use the runner context directly and avoid the cancellation bridge and its registrations. Callers with a non-nil `Done` channel retain the bridge. Before submission returns, the runner stops its caller and abort registrations and joins any callbacks that started. Queue capacity does not bound P. Caller input slices, referenced payload memory, application reconciliation storage, and handler-created resources are outside the payload-slot bound. Bound source concurrency and input batch sizes when total memory must be bounded. Completion clears runner references to terminal payloads and joins cancellation registrations, workers, and cleanup.
