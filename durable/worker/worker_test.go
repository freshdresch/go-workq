package worker_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

var errRefused = errors.New("refused")

func TestMain(m *testing.M) {
	code := m.Run()
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	if strings.Contains(string(stacks), "worker.(*pool)") {
		fmt.Fprintf(os.Stderr, "a goroutine outlived Run:\n%s\n", stacks)
		code = 1
	}
	os.Exit(code)
}

type retryPolicy func() time.Duration

func (p retryPolicy) RetryDelay(durable.FailedAttempt) time.Duration { return p() }

func retryAfter(delay time.Duration) retryPolicy {
	return func() time.Duration { return delay }
}

func queueConfig(t *testing.T) durable.Config {
	t.Helper()
	policy := durable.Policy{
		MaxPayload: 16 << 10, MaxCodec: 64,
		MaxPendingItems: 1000, MaxPendingPayload: 1 << 20,
		MaxReceipts: 1000, MaxProducers: 4, DatabaseLimit: 64 << 20,
	}
	runtimeConfig, err := durable.DefaultRuntime(policy)
	require.NoError(t, err)
	return durable.Config{
		Policy: policy, Durability: durable.ProcessCrash, Runtime: runtimeConfig,
	}
}

// openQueue returns a queue that holds records with the sequences 1 to count.
func openQueue(t *testing.T, config durable.Config, count int) *durable.Queue {
	t.Helper()
	queue, err := durable.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	entries := make([]durable.Entry, count)
	for index := range entries {
		entries[index].ID = recordID(index + 1)
	}
	_, err = queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
	return queue
}

// openRetryQueue returns a queue whose failed records wait for an hour.
func openRetryQueue(t *testing.T, count int) *durable.Queue {
	t.Helper()
	config := queueConfig(t)
	config.Retry.Policy = retryAfter(time.Hour)
	return openQueue(t, config, count)
}

func recordID(sequence int) durable.ID { return durable.ID{Sequence: uint64(sequence)} }

func statusOf(t *testing.T, queue *durable.Queue, sequence int) durable.StatusKind {
	t.Helper()
	statuses, err := queue.Lookup(t.Context(), []durable.ID{recordID(sequence)})
	require.NoError(t, err)
	return statuses[0].Kind
}

func recordOf(t *testing.T, queue *durable.Queue, sequence int) durable.Record {
	t.Helper()
	record, err := queue.LookupRecord(t.Context(), recordID(sequence))
	require.NoError(t, err)
	return record
}

// TestFirstMatchingResultDecides ends every handler after a stop canceled its context.
func TestFirstMatchingResultDecides(t *testing.T) {
	t.Parallel()
	type attempts struct {
		state  durable.RecordState
		failed durable.Count
		text   string
	}
	snoozed := worker.Snooze(time.Hour)
	tests := []struct {
		name    string
		handler func() error
		want    attempts
	}{
		{
			"a panic with a final error", func() error { panic(worker.Final(errRefused)) },
			attempts{durable.RecordScheduled, 1, "panic: refused"},
		},
		{
			"final and snoozed", func() error { return errors.Join(snoozed, worker.Final(errRefused)) },
			attempts{durable.RecordDead, 1, "snoozed for 1h0m0s\nrefused"},
		},
		{
			"snoozed", func() error { return fmt.Errorf("%w: %w", errRefused, snoozed) },
			attempts{durable.RecordScheduled, 0, ""},
		},
		{
			"an unrelated error", func() error { return errRefused },
			attempts{durable.RecordReady, 0, ""},
		},
	}
	runStopped := func(t *testing.T, handler func() error) *durable.Queue {
		queue := openRetryQueue(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		require.NoError(t, worker.Run(ctx, queue, worker.Config{
			Workers: 1, StopTimeout: time.Nanosecond,
			Handler: func(ctx context.Context, _ durable.Delivery) error {
				cancel()
				<-ctx.Done()
				return handler()
			},
		}))
		return queue
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := recordOf(t, runStopped(t, tc.handler), 1)
			assert.Equal(t, tc.want, attempts{got.State, got.FailedAttempts, got.LastError})
		})
	}
	t.Run("nil", func(t *testing.T) {
		t.Parallel()
		queue := runStopped(t, func() error { return nil })
		assert.Equal(t, durable.StatusAcknowledged, statusOf(t, queue, 1))
	})
}

func TestTimeoutCountsAttempt(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	var failure worker.Failure
	require.NoError(t, worker.Run(ctx, queue, worker.Config{
		Workers: 1, Timeout: time.Nanosecond,
		Handler: func(ctx context.Context, _ durable.Delivery) error {
			<-ctx.Done()
			return context.Cause(ctx)
		},
		OnFailure: func(_ context.Context, reported worker.Failure) {
			failure = reported
			cancel()
		},
	}))
	assert.ErrorIs(t, failure.Err, context.DeadlineExceeded)
	assert.Equal(t, recordID(1), failure.Delivery.ID)
	record := recordOf(t, queue, 1)
	assert.Equal(t, durable.Count(1), record.FailedAttempts)
	assert.True(t, record.DueAt.Equal(failure.Result.RetryAt))
}

type contextKey struct{}

func TestStopWaitsThenCancelsHandler(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"cancel", "StopDelivery"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := openRetryQueue(t, 2)
			parent := context.WithValue(t.Context(), contextKey{}, "value")
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			stop := map[string]func(){"cancel": cancel, "StopDelivery": queue.StopDelivery}[name]
			var failures []worker.Failure
			started := time.Now()
			require.NoError(t, worker.Run(ctx, queue, worker.Config{
				Workers: 1, StopTimeout: 50 * time.Millisecond,
				Handler: func(ctx context.Context, _ durable.Delivery) error {
					stop()
					<-ctx.Done()
					return fmt.Errorf("%v: %w", ctx.Value(contextKey{}), context.Cause(ctx))
				},
				OnFailure: func(ctx context.Context, failure worker.Failure) {
					assert.NoError(t, ctx.Err())
					failures = append(failures, failure)
				},
			}))
			assert.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond)
			require.Len(t, failures, 1, "no record is taken after the stop")
			assert.ErrorIs(t, failures[0].Err, worker.ErrStopping)
			assert.ErrorContains(t, failures[0].Err, "value")
			assert.True(t, failures[0].Released)
			assert.Zero(t, failures[0].Result)
			assert.Zero(t, recordOf(t, queue, 1).FailedAttempts)
			assert.Zero(t, queue.Snapshot().Outcomes.Failures)
		})
	}
}

func TestDefaultWorkersAndTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers = 16
		// openQueue closes in a cleanup, which runs outside of the bubble.
		queue, err := durable.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), durable.Config{})
		require.NoError(t, err)
		for sequence := range workers + 1 {
			entry := durable.Entry{ID: recordID(sequence)}
			_, err := queue.SubmitBatch(t.Context(), []durable.Entry{entry})
			require.NoError(t, err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		var running, timedOut, stopped atomic.Int32
		finished := make(chan error, 1)
		go func() {
			finished <- worker.Run(ctx, queue, worker.Config{
				Handler: func(ctx context.Context, _ durable.Delivery) error {
					running.Add(1)
					defer running.Add(-1)
					<-ctx.Done()
					switch context.Cause(ctx) {
					case context.DeadlineExceeded:
						timedOut.Add(1)
					case worker.ErrStopping:
						stopped.Add(1)
					}
					return ctx.Err()
				},
			})
		}()

		time.Sleep(59 * time.Second)
		assert.Equal(t, int32(workers), running.Load())
		assert.Zero(t, timedOut.Load())
		time.Sleep(2 * time.Second)
		assert.Equal(t, int32(workers), timedOut.Load())

		cancel()
		time.Sleep(19 * time.Second)
		assert.Zero(t, stopped.Load())
		assert.Empty(t, finished)
		time.Sleep(2 * time.Second)
		assert.Positive(t, stopped.Load())
		require.NoError(t, <-finished)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestNegativeTimeoutsLetHandlerFinish(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	handling, finish := make(chan context.Context), make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- worker.Run(ctx, queue, worker.Config{
			Workers: 2, Timeout: -1, StopTimeout: -1,
			Handler: func(ctx context.Context, _ durable.Delivery) error {
				_, limited := ctx.Deadline()
				assert.False(t, limited)
				handling <- ctx
				<-finish
				return ctx.Err()
			},
		})
	}()
	handlerCtx := <-handling
	cancel()
	assert.NoError(t, handlerCtx.Err())
	assert.Empty(t, finished)
	close(finish)
	require.NoError(t, <-finished)
	assert.Equal(t, durable.StatusAcknowledged, statusOf(t, queue, 1))
}

func TestEveryWorkerIsUsed(t *testing.T) {
	t.Parallel()
	// More workers than one Receive may take.
	const workers = 100
	queue := openRetryQueue(t, workers)
	queue.StopAdmission()
	arrived, allArrived := make(chan struct{}, workers), make(chan struct{})
	go func() {
		for range workers {
			<-arrived
		}
		close(allArrived)
	}()
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: workers,
		Handler: func(context.Context, durable.Delivery) error {
			arrived <- struct{}{}
			<-allArrived
			return nil
		},
	}))
	assert.Equal(t, uint64(workers), queue.Snapshot().Outcomes.Acks)
}

// TestRecordReceivedDuringStopIsReleased tries until a stop interrupts Receive. It cannot show
// that this happens to every such record, because a stop just after Receive runs the handler.
func TestRecordReceivedDuringStopIsReleased(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 0)
	held := func() durable.Count {
		return queue.Snapshot().Delivery.Held
	}
	released := false
	for sequence := 1; !released; sequence++ {
		if sequence > 200 {
			// On one CPU, a stop rarely interrupts Receive.
			require.Equal(t, 1, runtime.GOMAXPROCS(0), "the handler got every record")
			t.Skip("no stop interrupted Receive")
		}
		ctx, cancel := context.WithCancel(t.Context())
		handled := false
		finished := make(chan error, 1)
		go func() {
			finished <- worker.Run(ctx, queue, worker.Config{
				Workers: 1,
				Handler: func(context.Context, durable.Delivery) error {
					handled = true
					<-ctx.Done()
					return nil
				},
			})
		}()
		_, err := queue.SubmitBatch(t.Context(), []durable.Entry{{ID: recordID(sequence)}})
		require.NoError(t, err)
		for held() == 0 {
			runtime.Gosched()
		}
		cancel()
		require.NoError(t, <-finished)
		require.Zero(t, held())
		released = !handled
	}

	queue.StopAdmission()
	attempts := make(chan durable.Count, 1)
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			attempts <- delivery.Attempt
			return nil
		},
	}))
	assert.Equal(t, durable.Count(1), <-attempts)
}

func TestDrainContinuesAfterOnFailureDropsDeadHead(t *testing.T) {
	for _, freesKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("freesKey=%t", freesKey), func(t *testing.T) {
			testDropInOnFailure(t, freesKey)
		})
	}
}

func testDropInOnFailure(t *testing.T, freesKey bool) {
	t.Parallel()
	const records = 5
	queue := openRetryQueue(t, 0)
	entries := make([]durable.Entry, records)
	for index := range entries {
		entries[index] = durable.Entry{
			ID: recordID(index + 1), SerialKey: "account", FreeSerialKeyWhenDead: freesKey,
		}
	}
	_, err := queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
	queue.StopAdmission()
	var handled []uint64
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 2,
		// The key orders the calls, so they need no lock.
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			handled = append(handled, delivery.ID.Sequence)
			return worker.Final(errRefused)
		},
		OnFailure: func(ctx context.Context, failure worker.Failure) {
			// The queue is drained until the Drop, and the idle worker makes Run receive again.
			time.Sleep(10 * time.Millisecond)
			_, err := queue.Drop(ctx, failure.Delivery.ID)
			assert.NoError(t, err)
		},
	}))
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, handled)
}

func TestConcurrentRunsShareQueue(t *testing.T) {
	t.Parallel()
	const records = 200
	queue := openRetryQueue(t, records)
	queue.StopAdmission()
	handled := make(chan durable.ID, 2*records)
	config := worker.Config{
		Workers: 4,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			handled <- delivery.ID
			return nil
		},
	}
	other := make(chan error, 1)
	go func() { other <- worker.Run(t.Context(), queue, config) }()
	require.NoError(t, worker.Run(t.Context(), queue, config))
	require.NoError(t, <-other)
	assert.Len(t, handled, records)
	assert.Equal(t, uint64(records), queue.Snapshot().Outcomes.Acks)
}

// noAttempt is an OnAttempt for results that the queue does not store.
func noAttempt(t *testing.T) func(context.Context, worker.Attempt) {
	return func(_ context.Context, attempt worker.Attempt) {
		assert.Fail(t, "OnAttempt was called", "%v", attempt.Outcome)
	}
}

func TestAbortCancelsHandler(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 2)
	errAborted := errors.New("aborted")
	var running sync.WaitGroup
	running.Add(2)
	config := worker.Config{
		Workers: 2, Timeout: time.Hour, OnAttempt: noAttempt(t),
		Handler: func(ctx context.Context, _ durable.Delivery) error {
			running.Done()
			running.Wait()
			queue.Abort(errAborted)
			<-ctx.Done()
			assert.ErrorIs(t, context.Cause(ctx), errAborted)
			return errRefused
		},
	}
	err := worker.Run(t.Context(), queue, config)
	assert.ErrorIs(t, err, errAborted)
	results := worker.ResultErrors(fmt.Errorf("stop the service: %w", err))
	var ids []durable.ID
	for _, result := range results {
		ids = append(ids, result.ID)
		assert.Equal(t, errRefused, result.HandlerErr)
		assert.Equal(t, durable.NotApplied, result.Decision, "the queue refused the release")
	}
	assert.ElementsMatch(t, []durable.ID{recordID(1), recordID(2)}, ids)
	err = worker.Run(t.Context(), queue, config)
	assert.ErrorIs(t, err, errAborted)
	assert.Empty(t, worker.ResultErrors(err))
}

func TestMaintenanceReleasesSucceededRecord(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%t", canceled), func(t *testing.T) {
			testMaintenanceRelease(t, canceled)
		})
	}
}

func testMaintenanceRelease(t *testing.T, canceled bool) {
	t.Parallel()
	config := queueConfig(t)
	config.Retry.MaxAttempts = 1
	config.Runtime.SQLite.CheckpointTrigger, config.Runtime.SQLite.WALRefusal = 1, 512<<10
	queue := openQueue(t, config, 1)
	var failures []worker.Failure
	err := worker.Run(t.Context(), queue, worker.Config{
		Workers: 1, OnAttempt: noAttempt(t),
		OnFailure: func(_ context.Context, failure worker.Failure) {
			failures = append(failures, failure)
		},
		Handler: func(ctx context.Context, delivery durable.Delivery) error {
			want := durable.ErrMaintenanceRequired
			if canceled {
				cancelJob(ctx, t, queue, delivery.ID)
				want = worker.ErrCanceled
			}
			large := make([]durable.Entry, 60)
			for index := range large {
				large[index] = durable.Entry{ID: recordID(index + 2), Payload: make([]byte, 16<<10)}
			}
			_, err := queue.SubmitBatch(t.Context(), large)
			assert.NoError(t, err)
			<-ctx.Done()
			assert.ErrorIs(t, context.Cause(ctx), want)
			return nil
		},
	})
	assert.ErrorIs(t, err, durable.ErrMaintenanceRequired)
	var result *worker.ResultError
	require.ErrorAs(t, err, &result)
	assert.Equal(t, recordID(1), result.ID)
	assert.Equal(t, durable.NotApplied, result.Decision)
	assert.NoError(t, result.HandlerErr)
	assert.Zero(t, recordOf(t, queue, 1).FailedAttempts)
	assert.Zero(t, queue.Snapshot().Delivery.Held, "the record was released")
	if !canceled {
		assert.Empty(t, failures)
		return
	}
	require.Len(t, failures, 1)
	assert.True(t, failures[0].Canceled)
	assert.ErrorIs(t, failures[0].Err, worker.ErrCanceled)
}

func TestBadRecordsDoNotStopRun(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 2)
	ctx, cancel := context.WithCancel(t.Context())
	snoozed := false
	require.NoError(t, worker.Run(ctx, queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			if delivery.ID == recordID(1) {
				_, err := queue.Release(ctx, delivery.Token)
				assert.ErrorIs(t, err, durable.ErrStaleToken, "a second handler would run at once")
				return worker.Snooze(time.Hour)
			}
			if !snoozed {
				snoozed = true
				return worker.Snooze(-time.Second)
			}
			cancel()
			return nil
		},
	}))
	assert.Equal(t, durable.RecordScheduled, recordOf(t, queue, 1).State)
	assert.Equal(t, durable.StatusAcknowledged, statusOf(t, queue, 2))
}

type panickingError struct{}

func (panickingError) Error() string { panic("broken Error method") }

func TestPanicsFailOnlyTheirRecord(t *testing.T) {
	t.Parallel()
	config := queueConfig(t)
	config.Retry.Policy = retryPolicy(func() time.Duration { panic("broken policy") })
	queue := openQueue(t, config, 4)
	queue.StopAdmission()
	failures := make(map[durable.ID]worker.Failure)
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			switch delivery.ID.Sequence {
			case 1:
				panicInHandler()
			case 2:
				return panickingError{}
			case 3:
				return errRefused
			}
			return nil
		},
		OnFailure: func(_ context.Context, failure worker.Failure) {
			failures[failure.Delivery.ID] = failure
		},
	}))
	assert.Equal(t, durable.StatusAcknowledged, statusOf(t, queue, 4))
	handlerErrs := make(map[int]error)
	for sequence, text := range map[int]string{
		// The policy also panics for the first record, so its second report is final.
		1: "panic: broken policy", 2: "panic: broken Error method", 3: "panic: broken policy",
	} {
		record := recordOf(t, queue, sequence)
		assert.Equal(t, durable.RecordDead, record.State)
		assert.Equal(t, text, record.LastError)
		assert.True(t, failures[recordID(sequence)].Result.Dead)
		var panicked *worker.PanicError
		require.ErrorAs(t, failures[recordID(sequence)].Err, &panicked)
		handlerErrs[sequence] = panicked.HandlerErr
	}
	var panicked *worker.PanicError
	require.ErrorAs(t, handlerErrs[1], &panicked)
	assert.Equal(t, "broken handler", panicked.Value)
	assert.NoError(t, panicked.HandlerErr)
	assert.Equal(t, panickingError{}, handlerErrs[2])
	assert.Equal(t, errRefused, handlerErrs[3])
}

func panicInHandler() { panic("broken handler") }

// TestPanicNilIsFailure cannot run in parallel, because it changes the environment.
func TestPanicNilIsFailure(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	config := queueConfig(t)
	config.Retry.Policy = retryPolicy(func() time.Duration { panic(nil) })
	queue := openQueue(t, config, 2)
	queue.StopAdmission()
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			if delivery.ID == recordID(1) {
				return errRefused
			}
			panic(nil)
		},
	}))
	for sequence := 1; sequence <= 2; sequence++ {
		record := recordOf(t, queue, sequence)
		assert.Equal(t, durable.RecordDead, record.State, "the policy panicked too")
		assert.Equal(t, "panic: <nil>", record.LastError)
	}
}

func TestDrainWaitsForRetryAfterPanic(t *testing.T) {
	t.Parallel()
	config := queueConfig(t)
	config.Retry.Policy = retryAfter(0)
	queue := openQueue(t, config, 1)
	queue.StopAdmission()
	var panicked *worker.PanicError
	var handlerCtx context.Context
	require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 1,
		Handler: func(ctx context.Context, delivery durable.Delivery) error {
			handlerCtx = ctx
			if delivery.Attempt == 1 {
				panicInHandler()
			}
			return nil
		},
		OnFailure: func(_ context.Context, failure worker.Failure) {
			assert.ErrorAs(t, failure.Err, &panicked)
			assert.ErrorIs(t, handlerCtx.Err(), context.Canceled, "the context ends with the handler")
		},
	}))
	assert.Equal(t, durable.StatusAcknowledged, statusOf(t, queue, 1))
	require.NotNil(t, panicked)
	assert.Equal(t, "broken handler", panicked.Value)
	assert.Contains(t, string(panicked.Stack), "panicInHandler")
}

func TestGoexitFailsAttemptAndStops(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 2)
	assert.ErrorContains(t, worker.Run(t.Context(), queue, worker.Config{
		Workers: 1,
		Handler: func(context.Context, durable.Delivery) error {
			runtime.Goexit()
			return nil
		},
	}), "Goexit")
	assert.Equal(t, durable.Count(1), recordOf(t, queue, 1).FailedAttempts)
	assert.Zero(t, recordOf(t, queue, 2).FailedAttempts)
}

func TestRunRefusesInvalidInput(t *testing.T) {
	t.Parallel()
	queue := openRetryQueue(t, 0)
	handler := func(context.Context, durable.Delivery) error { return nil }
	for _, config := range []worker.Config{
		{Workers: 1},
		{Workers: -1, Handler: handler},
	} {
		assert.ErrorIs(t, worker.Run(t.Context(), queue, config), durable.ErrInvalidInput)
	}
	valid := worker.Config{Workers: 1, Handler: handler}
	assert.ErrorIs(t, worker.Run(t.Context(), nil, valid), durable.ErrInvalidInput)
	var missing context.Context
	assert.ErrorIs(t, worker.Run(missing, queue, valid), durable.ErrInvalidInput)
}
