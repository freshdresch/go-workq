package worker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

// cancelJob cancels a held record with the context of its own handler.
func cancelJob(ctx context.Context, t *testing.T, queue *durable.Queue, id durable.ID) {
	t.Helper()
	result, err := queue.Cancel(ctx, id)
	assert.NoError(t, err)
	assert.Equal(t, durable.CancelResult{Decision: durable.Applied, Held: true}, result)
}

func TestHandlerThatCancelsItsOwnRecord(t *testing.T) {
	t.Parallel()
	// The answer to the handler races with the end of its context.
	const records = 200
	for _, tc := range []struct {
		name    string
		end     func(context.Context) error
		wantErr error
		want    durable.StatusKind
	}{
		{"watches its context", func(ctx context.Context) error {
			<-ctx.Done()
			return context.Cause(ctx)
		}, worker.ErrCanceled, durable.StatusDropped},
		{"ignores its context", func(context.Context) error { return errRefused },
			errRefused, durable.StatusDropped},
		{"snoozes", func(context.Context) error {
			return errors.Join(errRefused, worker.Snooze(time.Hour))
		}, errRefused, durable.StatusDropped},
		{"succeeds", func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}, nil, durable.StatusAcknowledged},
		{"panics", func(context.Context) error { panic(errRefused) }, nil, durable.StatusDropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			queue := openRetryQueue(t, records)
			queue.StopAdmission()
			failures := 0
			require.NoError(t, worker.Run(t.Context(), queue, worker.Config{
				Workers: 1,
				Handler: func(ctx context.Context, delivery durable.Delivery) error {
					assert.NotNil(t, delivery.Canceled())
					cancelJob(ctx, t, queue, delivery.ID)
					return tc.end(ctx)
				},
				OnFailure: func(_ context.Context, failure worker.Failure) {
					failures++
					assert.True(t, failure.Dropped)
					assert.False(t, failure.Released || failure.Result.Dead)
					if tc.wantErr != nil {
						assert.ErrorIs(t, failure.Err, tc.wantErr)
					}
				},
			}))
			assert.Equal(t, tc.want, statusOf(t, queue, records))
			outcomes := queue.Snapshot().Outcomes
			assert.Equal(t, uint64(records), outcomes.Canceled+outcomes.Acks)
			assert.Equal(t, outcomes.Canceled, uint64(failures))
		})
	}
}

func TestCancelBesideAnotherEndOfTheContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		config            worker.Config
		stop, cancelFirst bool
		want              error
		released          bool
	}{
		{"after the time limit", worker.Config{Timeout: time.Nanosecond}, false, false,
			context.DeadlineExceeded, false},
		{"after a stop", worker.Config{StopTimeout: time.Nanosecond}, true, false,
			worker.ErrStopping, true},
		{"before a stop", worker.Config{StopTimeout: time.Nanosecond}, true, true,
			worker.ErrCanceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			queue := openRetryQueue(t, 1)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			var failures []worker.Failure
			tc.config.Workers = 1
			tc.config.Handler = func(ctx context.Context, delivery durable.Delivery) error {
				if tc.cancelFirst {
					cancelJob(t.Context(), t, queue, delivery.ID)
					<-ctx.Done()
				}
				if tc.stop {
					stop()
				}
				<-ctx.Done()
				if !tc.cancelFirst {
					cancelJob(t.Context(), t, queue, delivery.ID)
				}
				return context.Cause(ctx)
			}
			tc.config.OnFailure = func(_ context.Context, failure worker.Failure) {
				failures = append(failures, failure)
				stop()
			}
			require.NoError(t, worker.Run(ctx, queue, tc.config))
			require.Len(t, failures, 1)
			assert.ErrorIs(t, failures[0].Err, tc.want)
			assert.True(t, failures[0].Dropped)
			assert.Equal(t, tc.released, failures[0].Released)
			assert.Equal(t, durable.StatusDropped, statusOf(t, queue, 1))
		})
	}
}
