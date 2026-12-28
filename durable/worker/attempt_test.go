package worker_test

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

// hookCalls are the calls that the hooks got for one record.
type hookCalls struct {
	names    []string
	failure  worker.Failure
	attempts []worker.Attempt
}

// watchHooks sets both hooks and calls attempted after each OnAttempt.
func watchHooks(config *worker.Config, attempted func()) *sync.Map {
	var calls sync.Map
	of := func(delivery durable.Delivery) *hookCalls {
		found, _ := calls.LoadOrStore(delivery.ID, &hookCalls{})
		return found.(*hookCalls)
	}
	config.OnFailure = func(_ context.Context, failure worker.Failure) {
		record := of(failure.Delivery)
		record.names, record.failure = append(record.names, "OnFailure"), failure
	}
	config.OnAttempt = func(_ context.Context, attempt worker.Attempt) {
		record := of(attempt.Delivery)
		record.names = append(record.names, "OnAttempt")
		record.attempts = append(record.attempts, attempt)
		attempted()
	}
	return &calls
}

func callsOf(t *testing.T, calls *sync.Map, sequence int) *hookCalls {
	t.Helper()
	found, ok := calls.Load(recordID(sequence))
	require.True(t, ok, "record %d", sequence)
	return found.(*hookCalls)
}

func TestHooksForEachEndOfAnAttempt(t *testing.T) {
	t.Parallel()
	const workers, repeats = 16, 25
	const slow = 20 * time.Millisecond
	kinds := []struct {
		name    string
		cancel  bool
		handler func() error
		want    worker.Outcome
	}{
		{"succeeds", false, func() error { return nil }, worker.OutcomeAcknowledged},
		{"fails", false, func() error { return errRefused }, worker.OutcomeRetried},
		{"fails for good", false, func() error { return worker.Final(errRefused) },
			worker.OutcomeDead},
		{"panics slowly", false, func() error { time.Sleep(slow); panic("broken") },
			worker.OutcomeRetried},
		{"snoozes", false, func() error { return worker.Snooze(time.Hour) }, worker.OutcomeSnoozed},
		{"canceled and fails", true, func() error { return errRefused }, worker.OutcomeCanceled},
		{"canceled and snoozes", true, func() error { return worker.Snooze(0) },
			worker.OutcomeCanceled},
		{"canceled and succeeds", true, func() error { return nil }, worker.OutcomeAcknowledged},
	}
	kindOf := func(id durable.ID) int { return int(id.Sequence-1) % len(kinds) }
	queue := openRetryQueue(t, len(kinds)*repeats)
	ctx, cancel := context.WithCancel(t.Context())
	var remaining sync.WaitGroup
	remaining.Add(len(kinds) * repeats)
	go func() {
		remaining.Wait()
		cancel()
	}()
	config := worker.Config{
		Workers: workers,
		Handler: func(ctx context.Context, delivery durable.Delivery) error {
			kind := kinds[kindOf(delivery.ID)]
			if kind.cancel {
				cancelJob(context.WithoutCancel(ctx), t, queue, delivery.ID)
			}
			return kind.handler()
		},
	}
	calls := watchHooks(&config, remaining.Done)
	started := time.Now()
	require.NoError(t, worker.Run(ctx, queue, config))

	for sequence := 1; sequence <= len(kinds)*repeats; sequence++ {
		kind, got := kinds[kindOf(recordID(sequence))], callsOf(t, calls, sequence)
		require.Len(t, got.attempts, 1, kind.name)
		attempt := got.attempts[0]
		assert.Equal(t, kind.want.String(), attempt.Outcome.String(), kind.name)
		assert.WithinRange(t, attempt.Started, started, time.Now())
		assert.GreaterOrEqual(t, attempt.Duration, time.Duration(0))
		if kind.name == "panics slowly" {
			assert.GreaterOrEqual(t, attempt.Duration, slow)
		}
		switch kind.want {
		case worker.OutcomeAcknowledged, worker.OutcomeSnoozed:
			assert.Equal(t, []string{"OnAttempt"}, got.names, kind.name)
			assert.Equal(t, kind.want == worker.OutcomeSnoozed, attempt.Err != nil, kind.name)
		default:
			assert.Equal(t, []string{"OnFailure", "OnAttempt"}, got.names, kind.name)
			assert.Equal(t, got.failure.Err, attempt.Err, kind.name)
			assert.Equal(t, got.failure.Delivery, attempt.Delivery)
		}
	}
}

func TestHooksAfterAStopAndAGoexit(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]worker.Outcome{
		"stop": worker.OutcomeReleased, "Goexit": worker.OutcomeRetried,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := openRetryQueue(t, 1)
			ctx, cancel := context.WithCancel(t.Context())
			config := worker.Config{
				Workers: 1, StopTimeout: time.Nanosecond,
				Handler: func(ctx context.Context, _ durable.Delivery) error {
					if name == "Goexit" {
						runtime.Goexit()
					}
					cancel()
					<-ctx.Done()
					return context.Cause(ctx)
				},
			}
			calls := watchHooks(&config, func() {})
			err := worker.Run(ctx, queue, config)
			assert.Equal(t, name == "Goexit", err != nil)
			got := callsOf(t, calls, 1)
			assert.Equal(t, []string{"OnFailure", "OnAttempt"}, got.names)
			assert.Equal(t, want, got.attempts[0].Outcome)
			assert.Equal(t, got.failure.Err, got.attempts[0].Err)
			assert.Positive(t, got.attempts[0].Duration)
		})
	}
}
