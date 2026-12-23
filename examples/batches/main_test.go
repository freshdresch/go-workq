package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
)

var errRefused = errors.New("refused")

type retryAtOnce struct{}

func (retryAtOnce) RetryDelay(durable.FailedAttempt) time.Duration { return 0 }

// openSource returns a queue that has loaded every source record, so the first batches are full.
func openSource(t *testing.T) *durable.Queue {
	t.Helper()
	config := exampleConfig()
	runtime, err := durable.DefaultRuntime(config.Policy)
	require.NoError(t, err)
	runtime.SQLite.CheckpointTrigger, runtime.SQLite.WALRefusal = 1, 1<<20
	config.Runtime = runtime
	config.Durability = durable.ProcessCrash
	config.Retry.Policy = retryAtOnce{}
	queue, err := durable.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	_, err = queue.SubmitBatch(t.Context(), sourceEntries())
	require.NoError(t, err)
	for int(queue.Snapshot().Delivery.Claims) < len(sourceEntries()) {
		time.Sleep(time.Millisecond)
	}
	return queue
}

// assertAllReleased checks that no attempt counted or counts at the next Open.
func assertAllReleased(t *testing.T, queue *durable.Queue) {
	t.Helper()
	snapshot := queue.Snapshot()
	assert.Equal(t, snapshot.Delivery.Unpublished, snapshot.Delivery.Claims, "records are still held")
	assert.Zero(t, snapshot.Outcomes.Failures)
	assert.Zero(t, snapshot.Outcomes.Acks)
}

func TestRunPrintsEveryRecordOnce(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	args := []string{"batches", "-directory", directory}
	var want, output bytes.Buffer
	for _, entry := range sourceEntries() {
		want.Write(append(entry.Payload, '\n'))
	}
	for range 2 {
		require.NoError(t, run(t.Context(), args, &output, io.Discard))
		assert.Equal(t, want.String(), output.String())
	}
}

func TestFailedBatchRetriesOrDies(t *testing.T) {
	t.Parallel()
	queue := openSource(t)
	calls, succeeded := 0, 0
	handler := func(_ context.Context, batch []durable.Delivery) error {
		calls++
		// The first two batches fail once, and the one with the first record every time.
		hasFirst := slices.ContainsFunc(batch, func(delivery durable.Delivery) bool {
			return delivery.ID.Sequence == 1
		})
		if calls <= 2 || hasFirst {
			return errRefused
		}
		succeeded++
		return nil
	}
	err := processSource(t.Context(), queue, handler)
	assert.ErrorContains(t, err, "source sequence 1 is dead, not acknowledged")
	record, err := queue.LookupRecord(t.Context(), sourceEntries()[0].ID)
	require.NoError(t, err)
	assert.Equal(t, durable.RecordDead, record.State)
	assert.Equal(t, "handler failed: refused", record.LastError)
	snapshot := queue.Snapshot()
	assert.Equal(t, uint64(len(sourceEntries())), snapshot.Outcomes.Acks+snapshot.Outcomes.Dead)
	assert.Equal(t, uint64(succeeded), snapshot.AckLatency.Count, "one Ack for each batch")
}

func TestInterruptSpendsNoAttempt(t *testing.T) {
	t.Parallel()
	queue := openSource(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := processBatches(ctx, queue, func(ctx context.Context, _ []durable.Delivery) error {
		cancel()
		<-ctx.Done()
		return ctx.Err()
	})
	assert.ErrorIs(t, err, context.Canceled)
	assertAllReleased(t, queue)
}

func TestInterruptLetsHandlerSucceed(t *testing.T) {
	t.Parallel()
	queue := openSource(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := processBatches(ctx, queue, func(context.Context, []durable.Delivery) error {
		cancel()
		return nil
	})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, uint64(batchSize), queue.Snapshot().Outcomes.Acks)
}

// TestPanicFailsOnlyItsBatch cannot run in parallel, because it changes the environment.
func TestPanicFailsOnlyItsBatch(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	queue := openSource(t)
	queue.StopAdmission()
	var stored string
	calls := 0
	require.NoError(t, processBatches(t.Context(), queue,
		func(ctx context.Context, _ []durable.Delivery) error {
			calls++
			switch calls {
			case 1:
				panic("broken handler")
			case 2:
				record, err := queue.LookupRecord(ctx, sourceEntries()[0].ID)
				assert.NoError(t, err)
				stored = record.LastError
				panic(nil)
			}
			return nil
		}))
	assert.Contains(t, stored, "handler panicked: broken handler\ngoroutine")
	assert.Equal(t, uint64(2*batchSize), queue.Snapshot().Outcomes.Failures)
	assert.Equal(t, uint64(len(sourceEntries())), queue.Snapshot().Outcomes.Acks)
}

type brokenError struct{ text string }

func (e *brokenError) Error() string { return e.text }

func TestBrokenHandlersSettleTheirBatch(t *testing.T) {
	t.Parallel()
	queue := openSource(t)
	queue.StopAdmission()
	calls := 0
	require.NoError(t, processBatches(t.Context(), queue,
		func(_ context.Context, batch []durable.Delivery) error {
			calls++
			switch calls {
			case 1:
				var missing *brokenError
				return missing // Its Error method panics.
			case 2:
				return context.Canceled // Without an interrupt, this is a failure.
			}
			clear(batch)
			return nil
		}))
	assert.Equal(t, uint64(2*batchSize), queue.Snapshot().Outcomes.Failures)
	assert.Equal(t, uint64(len(sourceEntries())), queue.Snapshot().Outcomes.Acks)
}

func TestMaintenanceReleasesSucceededBatch(t *testing.T) {
	t.Parallel()
	queue := openSource(t)
	err := processBatches(t.Context(), queue, func(ctx context.Context, _ []durable.Delivery) error {
		large := make([]durable.Entry, 30)
		for index := range large {
			large[index].ID.Sequence = uint64(index)
			large[index].Payload = make([]byte, 64<<10)
		}
		_, err := queue.SubmitBatch(t.Context(), large)
		assert.NoError(t, err)
		<-ctx.Done()
		return nil
	})
	assert.ErrorIs(t, err, durable.ErrMaintenanceRequired)
	assert.ErrorContains(t, err, "[1 2 3 4]")
	assertAllReleased(t, queue)
}

func TestAbortNamesEveryRecord(t *testing.T) {
	t.Parallel()
	for outcome, end := range map[string]func() error{
		"handler succeeded":                func() error { return nil },
		"handler failed: refused":          func() error { return errRefused },
		"handler panicked: broken handler": func() error { panic("broken handler") },
	} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			queue := openSource(t)
			errAborted := errors.New("disk gone")
			err := processBatches(t.Context(), queue,
				func(ctx context.Context, _ []durable.Delivery) error {
					queue.Abort(errAborted)
					<-ctx.Done()
					return end()
				})
			assert.ErrorIs(t, err, errAborted)
			assert.ErrorContains(t, err, "[1 2 3 4] not confirmed ("+outcome)
			assert.Equal(t, 1, strings.Count(err.Error(), "disk gone"))
		})
	}
}
