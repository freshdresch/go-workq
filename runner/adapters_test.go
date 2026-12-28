package runner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls []int
	handler := Items(func(_ context.Context, item int) error {
		calls = append(calls, item)
		cancel()
		return nil
	})
	results := handler(ctx, []int{1, 2, 3})
	assert.Equal(t, []int{1}, calls)
	assert.Equal(t, []Result{
		succeeded, {State: ResultUnattempted}, {State: ResultUnattempted},
	}, results)
	require.NoError(t, validateResults(results, 3, true))
	calls = nil
	results = handler(ctx, []int{4, 5})
	assert.Empty(t, calls)
	assert.Equal(t, []Result{
		{State: ResultUnattempted}, {State: ResultUnattempted},
	}, results)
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
	ctx, cancel := context.WithCancel(context.Background())
	liveMarker := PeerCanceled(ctx)
	require.Error(t, validateResults([]Result{liveMarker}, 1, false))
	cancel()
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
		abandoned     uint64
		failed        uint64
	}{
		"context error": {
			timeoutAround: time.Hour,
			handlerErr:    func(ctx context.Context) error { return fmt.Errorf("write: %w", ctx.Err()) },
			want:          context.DeadlineExceeded,
			abandoned:     1,
		},
		"cause": {
			timeoutAround: time.Hour,
			handlerErr:    context.Cause,
			want:          context.DeadlineExceeded,
			abandoned:     1,
		},
		"failure during the abort": {
			timeoutAround: time.Hour,
			handlerErr:    func(context.Context) error { return failure },
			want:          failure,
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
			want:   context.DeadlineExceeded,
			failed: 1,
		},
		"timeout around the adapter before the abort": {
			timeoutAround: grace / 2,
			handlerErr: func(ctx context.Context) error {
				time.Sleep(2 * grace)
				return ctx.Err()
			},
			want:   context.DeadlineExceeded,
			failed: 1,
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

// net/http returns the cause of the context, not its error.
func TestAbortInterruptsAnHTTPCall(t *testing.T) {
	cause := errors.New("stop")
	received := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(received)
		<-r.Context().Done()
	}))
	defer server.Close()
	run, err := New(Config[string]{
		Capacity: 1,
		Workers:  1,
		Handler: Items(func(ctx context.Context, url string) error {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return err
			}
			response, err := server.Client().Do(request)
			if err != nil {
				return err
			}
			return response.Body.Close()
		}),
	})
	require.NoError(t, err)
	require.NoError(t, run.Submit(t.Context(), server.URL))
	<-received
	run.Abort(cause)

	require.ErrorIs(t, run.Wait(), cause)
	assert.Equal(t, uint64(1), run.Summary().Abandoned)
}

// A stage that ends its call when the stage before it aborts has a failed item, not an abort.
func TestAbortOfAnotherRunnerIsAFailure(t *testing.T) {
	type request struct{ ctx context.Context }
	cases := map[string]struct {
		wrap      func([]Result) []Result
		succeeded uint64
		failed    uint64
	}{
		"reported": {
			wrap:   func(results []Result) []Result { return results },
			failed: 1,
		},
		"changed to a success by the handler": {
			wrap: func(results []Result) []Result {
				results[0].State = ResultSucceeded
				results[0].Err = nil
				return results
			},
			succeeded: 1,
		},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			wait := WholeBatch(func(ctx context.Context, _ []request) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			})
			second, err := New(Config[request]{
				Capacity:    1,
				Workers:     1,
				FailureMode: FailureModeContinue,
				Handler: func(ctx context.Context, items []request) []Result {
					ctx, cancel := context.WithCancelCause(ctx)
					defer cancel(nil)
					requestCtx := items[0].ctx
					stop := context.AfterFunc(requestCtx, func() { cancel(context.Cause(requestCtx)) })
					defer stop()
					return test.wrap(wait(ctx, items))
				},
			})
			require.NoError(t, err)
			first, err := New(Config[int]{
				Capacity: 1,
				Workers:  1,
				Handler: Items(func(ctx context.Context, _ int) error {
					if err := second.Submit(ctx, request{ctx}); err != nil {
						return err
					}
					<-ctx.Done()
					return ctx.Err()
				}),
			})
			require.NoError(t, err)
			require.NoError(t, first.Submit(t.Context(), 1))
			<-started
			first.Abort(errors.New("stage 1 stops"))
			require.Error(t, first.Wait())
			_ = second.Shutdown(t.Context())

			summary := second.Summary()
			assert.Equal(t, test.succeeded, summary.Succeeded)
			assert.Equal(t, test.failed, summary.Failed)
			assert.NoError(t, summary.AbortCause)
		})
	}
}

// A timeout of the application is a failure, inside the operation or around the adapter.
func TestOwnTimeoutStaysAFailure(t *testing.T) {
	waitForEnd := func(ctx context.Context, _ int) error {
		<-ctx.Done()
		return ctx.Err()
	}
	for name, adapt := range adapters {
		handlers := map[string]intBatchHandler{
			"inside": adapt(func(ctx context.Context, item int) error {
				ctx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				return waitForEnd(ctx, item)
			}),
			"around": func(ctx context.Context, items []int) []Result {
				ctx, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				return adapt(waitForEnd)(ctx, items)
			},
		}
		for place, handler := range handlers {
			t.Run(name+"/"+place, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run, err := New(Config[int]{
						Capacity: 1, Workers: 1, FailureMode: FailureModeContinue, Handler: handler,
					})
					require.NoError(t, err)
					require.NoError(t, run.Submit(t.Context(), 1))

					require.ErrorIs(t, run.Shutdown(t.Context()), context.DeadlineExceeded)
					summary := run.Summary()
					assert.Equal(t, uint64(1), summary.Failed)
					assert.Equal(t, BoundaryHandler, summary.Failures[0].Boundary)
					assert.NoError(t, summary.AbortCause)
				})
			})
		}
	}
}

func TestWholeBatchErrorTakesOnePlace(t *testing.T) {
	const (
		batches   = 3
		batchSize = 100
	)
	var outcomes []ItemOutcome
	var batchErrs []error
	run, err := New(Config[int]{
		Capacity:    256,
		Workers:     1,
		FailureMode: FailureModeContinue,
		Queue:       QueueConfig{MaxPushBatch: batchSize, MaxReceiveBatch: batchSize},
		Handler: WholeBatch(func(_ context.Context, items []int) error {
			err := fmt.Errorf("batch starting at %d failed", items[0])
			batchErrs = append(batchErrs, err)
			return err
		}),
		OnTerminal: func(_ int, outcome ItemOutcome) error {
			outcomes = append(outcomes, outcome)
			return nil
		},
	})
	require.NoError(t, err)
	for range batches {
		_, err := run.SubmitBatch(t.Context(), make([]int, batchSize))
		require.NoError(t, err)
	}

	err = run.Shutdown(t.Context())
	for _, batchErr := range batchErrs {
		require.ErrorIs(t, err, batchErr)
	}
	summary := run.Summary()
	assert.Len(t, summary.Failures, len(batchErrs))
	assert.Zero(t, summary.OmittedFailures)
	assert.Equal(t, uint64(batches*batchSize), summary.Failed)
	require.Len(t, outcomes, batches*batchSize)
	for _, outcome := range outcomes {
		assert.Equal(t, TerminalFailed, outcome.State)
		assert.Error(t, outcome.Err)
	}
}

// The errors of two WholeBatch calls in one response are two errors.
func TestTwoWholeBatchCallsInOneResponse(t *testing.T) {
	first := errors.New("first half")
	second := errors.New("second half")
	fail := func(err error) intBatchHandler {
		return WholeBatch(func(context.Context, []int) error { return err })
	}
	config := validConfig()
	config.Workers = 1
	config.FailureMode = FailureModeContinue
	config.Queue = QueueConfig{MaxPushBatch: 4, MaxReceiveBatch: 4}
	config.Handler = func(ctx context.Context, items []int) []Result {
		return append(fail(first)(ctx, items[:2]), fail(second)(ctx, items[2:])...)
	}
	run := newRunnerState[int](nil, 16, 1, nil)
	run.config = config
	run.processBatch(0, []int{1, 2, 3, 4}, make([]ItemOutcome, 4))

	summary := run.Summary()
	assert.Equal(t, uint64(4), summary.Failed)
	require.Len(t, summary.Failures, 2)
	assert.Same(t, first, summary.Failures[0].Err)
	assert.Same(t, second, summary.Failures[1].Err)
}

// An abandoned item still tells its owner what the interrupted handler reported.
func TestInterruptedOutcomeKeepsTheHandlerError(t *testing.T) {
	cause := errors.New("stop")
	rollback := errors.New("rollback failed")
	for name, adapt := range adapters {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			var outcome ItemOutcome
			run, err := New(Config[int]{
				Capacity: 1,
				Workers:  1,
				Handler: adapt(func(ctx context.Context, _ int) error {
					close(started)
					<-ctx.Done()
					return errors.Join(ctx.Err(), rollback)
				}),
				OnTerminal: func(_ int, got ItemOutcome) error {
					outcome = got
					return nil
				},
			})
			require.NoError(t, err)
			require.NoError(t, run.Submit(t.Context(), 1))
			<-started
			run.Abort(cause)

			require.ErrorIs(t, run.Wait(), cause)
			assert.Equal(t, TerminalAbandoned, outcome.State)
			assert.ErrorIs(t, outcome.Err, cause)
			assert.ErrorIs(t, outcome.Err, rollback)
		})
	}
}

// One item of the batch has no attempts left, so the call fails it and asks Delay for the others.
func TestWholeBatchRetriesWithDifferentAttempts(t *testing.T) {
	cases := map[string]struct {
		delay time.Duration
		calls int
		want  []FailureBoundary
	}{
		"retried": {
			calls: 2,
			want:  []FailureBoundary{BoundaryHandler, BoundaryHandler},
		},
		"negative delay": {
			delay: -time.Second,
			calls: 1,
			want:  []FailureBoundary{BoundaryHandler, BoundaryRetryPolicy},
		},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			calls := 0
			run := newRunnerState[int](nil, 16, 1, func() {})
			run.config = Config[int]{
				FailureMode: FailureModeContinue,
				Handler: WholeBatch(func(context.Context, []int) error {
					calls++
					return fmt.Errorf("call %d failed", calls)
				}),
				Retry: &RetryConfig{
					MaxAttempts: 2,
					Delay: func(FailedAttempt) (time.Duration, bool) {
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
			assert.Equal(t, test.calls, calls)
			assert.Equal(t, test.want, boundaries)
			assert.Equal(t, uint64(3), run.Summary().Failed)
			assert.Equal(t, test.delay < 0, run.AbortCause() != nil)
		})
	}
}
