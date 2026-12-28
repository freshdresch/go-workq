package runner

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestItemsOrdinaryFailures(t *testing.T) {
	failure := errors.New("item failure")
	var calls []int
	handler := Items(func(_ context.Context, item int) error {
		calls = append(calls, item)
		if item == 2 {
			return failure
		}
		if item == 3 {
			return context.Canceled
		}
		return nil
	})
	results := handler(context.Background(), []int{1, 2, 3, 4})
	assert.Equal(t, []int{1, 2, 3, 4}, calls)
	require.NoError(t, validateResults(results, 4, false))
	assert.Equal(t, []Result{
		succeeded, {State: ResultFailed, Err: failure},
		{State: ResultFailed, Err: context.Canceled}, succeeded,
	}, results)
}

func TestItemsCancellationBetweenItems(t *testing.T) {
	ctx, abort := abortableContext()
	unattempted := Result{State: ResultUnattempted, byAbort: true}
	var calls []int
	handler := Items(func(_ context.Context, item int) error {
		calls = append(calls, item)
		abort()
		return nil
	})
	results := handler(ctx, []int{1, 2, 3})
	assert.Equal(t, []int{1}, calls)
	assert.Equal(t, []Result{succeeded, unattempted, unattempted}, results)
	require.NoError(t, validateResults(results, 3, true))
	calls = nil
	results = handler(ctx, []int{4, 5})
	assert.Empty(t, calls)
	assert.Equal(t, []Result{unattempted, unattempted}, results)
	assert.Empty(t, handler(ctx, nil))
}

func TestWholeBatch(t *testing.T) {
	failure := errors.New("uncertain batch")
	items := []int{1, 2, 3}
	for _, handlerErr := range []error{nil, failure, context.DeadlineExceeded} {
		calls := 0
		handler := WholeBatch(func(ctx context.Context, batch []int) error {
			calls++
			assert.Equal(t, context.Background(), ctx)
			assert.Equal(t, items, batch)
			return handlerErr
		})
		results := handler(context.Background(), items)
		assert.Equal(t, 1, calls)
		require.NoError(t, validateResults(results, len(items), false))
		if handlerErr == nil {
			assert.Nil(t, results)
			continue
		}
		for _, result := range results {
			assert.Equal(t, ResultFailed, result.State)
			assert.ErrorIs(t, result.Err, handlerErr)
		}
	}
}

func TestNilAdaptersPreserveConfigValidation(t *testing.T) {
	assert.Nil(t, Items[int](nil))
	assert.Nil(t, WholeBatch[int](nil))
}

func TestPeerCanceled(t *testing.T) {
	ctx, abort := abortableContext()
	liveMarker := PeerCanceled(ctx)
	require.Error(t, validateResults([]Result{liveMarker}, 1, false))
	abort()
	require.Error(t, validateResults([]Result{liveMarker}, 1, true))
	marker := PeerCanceled(ctx)
	require.NoError(t, validateResults([]Result{marker}, 1, true))
	assert.Equal(t, ResultInterrupted, marker.State)
	assert.ErrorIs(t, marker.Err, context.Canceled)
	require.Error(t, validateResults([]Result{
		{State: ResultInterrupted, Err: context.Canceled},
	}, 1, true))
}

type intBatchHandler = func(context.Context, []int) []Result

var adapters = map[string]func(func(context.Context, int) error) intBatchHandler{
	"Items": Items[int],
	"WholeBatch": func(handler func(context.Context, int) error) intBatchHandler {
		return WholeBatch(func(ctx context.Context, items []int) error {
			return handler(ctx, items[0])
		})
	},
}

func TestAdaptersTellAnAbortFromAFailure(t *testing.T) {
	const grace = time.Second
	failure := errors.New("disk failure")
	cases := map[string]struct {
		timeoutAround time.Duration
		handlerErr    func(context.Context) error
		want          error
		outcomeErr    error
		abandoned     uint64
		failed        uint64
	}{
		"context error joined with another": {
			timeoutAround: time.Hour,
			handlerErr:    func(ctx context.Context) error { return errors.Join(ctx.Err(), failure) },
			want:          context.DeadlineExceeded,
			outcomeErr:    failure,
			abandoned:     1,
		},
		"cause": {
			timeoutAround: time.Hour,
			handlerErr:    context.Cause, // As net/http does.
			want:          context.DeadlineExceeded,
			outcomeErr:    context.DeadlineExceeded,
			abandoned:     1,
		},
		"failure during the abort": {
			timeoutAround: time.Hour,
			handlerErr:    func(context.Context) error { return failure },
			want:          failure,
			outcomeErr:    failure,
			failed:        1,
		},
		"own timeout during the abort": {
			timeoutAround: time.Hour,
			handlerErr: func(ctx context.Context) error {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
				defer cancel()
				<-ctx.Done()
				return ctx.Err()
			},
			want:       context.DeadlineExceeded,
			outcomeErr: context.DeadlineExceeded,
			failed:     1,
		},
		"timeout around the adapter before the abort": {
			timeoutAround: grace / 2,
			handlerErr: func(ctx context.Context) error {
				time.Sleep(2 * grace)
				return ctx.Err()
			},
			want:       context.DeadlineExceeded,
			outcomeErr: context.DeadlineExceeded,
			failed:     1,
		},
	}
	for name, adapt := range adapters {
		for caseName, test := range cases {
			t.Run(name+"/"+caseName, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					handler := adapt(func(ctx context.Context, _ int) error {
						<-ctx.Done()
						return test.handlerErr(ctx)
					})
					run, err := New(Config[int]{
						Capacity: 1,
						Workers:  1,
						Handler: func(ctx context.Context, items []int) []Result {
							ctx, cancel := context.WithTimeout(ctx, test.timeoutAround)
							defer cancel()
							return handler(ctx, items)
						},
						OnTerminal: func(_ int, outcome ItemOutcome) error {
							assert.ErrorIs(t, outcome.Err, test.outcomeErr)
							return nil
						},
					})
					require.NoError(t, err)
					require.NoError(t, run.Submit(t.Context(), 1))
					graceCtx, cancel := context.WithTimeout(t.Context(), grace)
					defer cancel()

					require.ErrorIs(t, run.Shutdown(graceCtx), test.want)
					summary := run.Summary()
					assert.Equal(t, test.abandoned, summary.Abandoned)
					assert.Equal(t, test.failed, summary.Failed)
					assert.Equal(t, uint64(1), summary.Attempts)
				})
			})
		}
	}
}

// fieldError is comparable, but comparing two of them panics if problems holds a slice.
type fieldError struct{ problems any }

func (e fieldError) Error() string { return fmt.Sprint(e.problems) }

func TestAbortByOneItemAndTheErrorOfItsPeer(t *testing.T) {
	outage := errors.New("database is down")
	cases := map[string]struct {
		first     error
		peerErr   func(context.Context) error
		failed    uint64
		abandoned uint64
	}{
		"interrupted": {
			first:     outage,
			peerErr:   func(ctx context.Context) error { return ctx.Err() },
			failed:    1,
			abandoned: 1,
		},
		"same sentinel": {
			first:   outage,
			peerErr: func(context.Context) error { return outage },
			failed:  2,
		},
		"errors that cannot be compared": {
			first:   fieldError{[]string{"name"}},
			peerErr: func(context.Context) error { return fieldError{[]string{"tags"}} },
			failed:  2,
		},
	}
	for name, adapt := range adapters {
		for caseName, test := range cases {
			t.Run(name+"/"+caseName, func(t *testing.T) {
				peerStarted := make(chan struct{})
				run, err := New(Config[int]{
					Capacity: 2,
					Workers:  2,
					Queue:    QueueConfig{MaxReceiveBatch: 1},
					Handler: adapt(func(ctx context.Context, item int) error {
						if item == 1 {
							<-peerStarted
							return test.first
						}
						close(peerStarted)
						<-ctx.Done()
						assert.EqualError(t, context.Cause(ctx), test.first.Error())
						return test.peerErr(ctx)
					}),
				})
				require.NoError(t, err)
				_, err = run.SubmitBatch(t.Context(), []int{1, 2})
				require.NoError(t, err)

				require.Error(t, run.Shutdown(t.Context()))
				summary := run.Summary()
				assert.Equal(t, test.first, summary.AbortCause)
				assert.Equal(t, test.failed, summary.Failed)
				assert.Equal(t, test.abandoned, summary.Abandoned)
				assert.Len(t, summary.Failures, int(test.failed))
			})
		}
	}
}

// The end of a context that this runner did not end is a failure of each item, unless this runner
// aborts too.
func TestEndOfAnotherContext(t *testing.T) {
	first := errors.New("first item failed")
	type operation func(context.Context) error
	handlers := map[string]struct {
		handler     func(operation) intBatchHandler
		interrupted int
		succeeded   int
	}{
		"Items": {
			handler: func(run operation) intBatchHandler {
				return Items(func(ctx context.Context, item int) error {
					if item == 1 {
						return first
					}
					return run(ctx)
				})
			},
			interrupted: 2,
		},
		"WholeBatch": {
			handler: func(run operation) intBatchHandler {
				return WholeBatch(func(ctx context.Context, _ []int) error { return run(ctx) })
			},
			interrupted: 3,
		},
		"WholeBatch changed to successes": {
			handler: func(run operation) intBatchHandler {
				batch := WholeBatch(func(ctx context.Context, _ []int) error { return run(ctx) })
				return func(ctx context.Context, items []int) []Result {
					results := batch(ctx, items)
					for index := range results {
						results[index].State = ResultSucceeded
						results[index].Err = nil
					}
					return results
				}
			},
			succeeded: 3,
		},
		"PeerCanceled": {
			handler: func(run operation) intBatchHandler {
				return func(ctx context.Context, _ []int) []Result {
					_ = run(ctx)
					return []Result{PeerCanceled(ctx), PeerCanceled(ctx), PeerCanceled(ctx)}
				}
			},
			interrupted: 3,
		},
	}
	ends := map[string]struct {
		timeout    time.Duration
		abortOther bool
		abortOwn   bool
	}{
		"timeout":                 {timeout: time.Second},
		"abort of another runner": {timeout: time.Hour, abortOther: true},
		"abort of both":           {timeout: time.Hour, abortOther: true, abortOwn: true},
	}
	for name, test := range handlers {
		for endName, end := range ends {
			t.Run(name+"/"+endName, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					other, err := New(validConfig())
					require.NoError(t, err)
					defer func() { _ = other.Shutdown(t.Context()) }()
					var run *Runner[int]
					handler := test.handler(func(ctx context.Context) error {
						if end.abortOther {
							other.Abort(errors.New("stop the other runner"))
						}
						<-ctx.Done()
						if end.abortOwn {
							run.Abort(nil)
						}
						return ctx.Err()
					})
					config := validConfig()
					config.Workers = 1
					config.FailureMode = FailureModeContinue
					config.Handler = func(ctx context.Context, items []int) []Result {
						ctx, cancelTimeout := context.WithTimeout(ctx, end.timeout)
						defer cancelTimeout()
						ctx, cancel := context.WithCancelCause(ctx)
						defer cancel(nil)
						stop := context.AfterFunc(other.ctx, func() {
							cancel(context.Cause(other.ctx))
						})
						defer stop()
						return handler(ctx, items)
					}
					run, err = New(config)
					require.NoError(t, err)
					_, err = run.SubmitBatch(t.Context(), []int{1, 2, 3})
					require.NoError(t, err)

					err = run.Shutdown(t.Context())
					summary := run.Summary()
					abandoned := 0
					if end.abortOwn {
						abandoned = test.interrupted
					} else {
						assert.NoError(t, summary.AbortCause)
					}
					assert.EqualValues(t, test.succeeded, summary.Succeeded)
					assert.EqualValues(t, abandoned, summary.Abandoned)
					assert.EqualValues(t, 3-test.succeeded-abandoned, summary.Failed)
					assert.Equal(t, name == "Items", errors.Is(err, first))
				})
			})
		}
	}
}

func TestWholeBatchFailureRecords(t *testing.T) {
	first := errors.New("first call")
	second := errors.New("second call")
	replaced := errors.New("replaced by the handler")
	fail := func(err error) intBatchHandler {
		return WholeBatch(func(context.Context, []int) error { return err })
	}
	config := validConfig()
	config.FailureMode = FailureModeContinue
	config.Handler = func(ctx context.Context, items []int) []Result {
		results := append(fail(first)(ctx, items[:3]), fail(second)(ctx, items[3:])...)
		results[1].Err = replaced
		return results
	}
	var outcomeErrs []error
	config.OnTerminal = func(_ int, outcome ItemOutcome) error {
		outcomeErrs = append(outcomeErrs, outcome.Err)
		return nil
	}
	run := newRunnerState[int](nil, 16, 1, nil)
	run.config = config
	run.processBatch(0, []int{1, 2, 3, 4, 5}, make([]ItemOutcome, 5))

	assert.Equal(t, []error{first, replaced, first, second, second}, outcomeErrs)
	assert.Equal(t, []FailureRecord{
		{Boundary: BoundaryHandler, Err: first},
		{Boundary: BoundaryHandler, Err: replaced},
		{Boundary: BoundaryHandler, Err: second},
	}, run.Summary().Failures)
}

// The first item has no attempts left, so it fails, and Delay decides about the others.
func TestRetriesOfOneResponseWithDifferentAttempts(t *testing.T) {
	cases := map[string]struct {
		adapter string
		delay   time.Duration
		want    []FailureBoundary
	}{
		"WholeBatch retried": {
			adapter: "WholeBatch",
			want:    []FailureBoundary{BoundaryHandler, BoundaryHandler},
		},
		"WholeBatch with a negative delay": {
			adapter: "WholeBatch",
			delay:   -time.Second,
			want:    []FailureBoundary{BoundaryHandler, BoundaryRetryPolicy},
		},
		"Items with a negative delay": {
			adapter: "Items",
			delay:   -time.Second,
			want: []FailureBoundary{
				BoundaryHandler, BoundaryHandler, BoundaryRetryPolicy, BoundaryHandler,
			},
		},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			failure := errors.New("failure")
			run := newRunnerState[int](nil, 16, 1, func() {})
			run.config = Config[int]{
				FailureMode: FailureModeContinue,
				Handler: adapters[test.adapter](func(context.Context, int) error {
					return failure
				}),
				Retry: &RetryConfig{
					MaxAttempts: 2,
					Delay: func(failed FailedAttempt) (time.Duration, bool) {
						assert.Same(t, failure, failed.Err)
						return test.delay, true
					},
				},
			}
			run.processHeldBatch(
				0,
				&run.accounting.workerOutcomes[0],
				[]int{1, 2, 3},
				make([]ItemOutcome, 3),
				[]retryItem{{attempts: 1}, {}, {}},
				&retryTimer{},
			)

			var boundaries []FailureBoundary
			for _, failure := range run.Summary().Failures {
				boundaries = append(boundaries, failure.Boundary)
			}
			assert.Equal(t, test.want, boundaries)
			assert.EqualValues(t, 3, run.Summary().Failed)
			assert.Equal(t, test.delay < 0, run.AbortCause() != nil)
		})
	}
}
