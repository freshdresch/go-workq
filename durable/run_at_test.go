//go:build linux || darwin

package durable

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func submitAt(t *testing.T, queue *Queue, sequence uint64, runAt time.Time) {
	t.Helper()
	_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: sequence}, RunAt: runAt}})
	require.NoError(t, err)
}

func TestFirstRunWaitsForRunAt(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	queue, directory := openTestQueue(t, config)
	near := time.Now().Add(100 * time.Millisecond)
	submitAt(t, queue, 0, near)
	submitAt(t, queue, 1, time.Now().Add(-time.Hour))
	assert.Equal(t, uint64(1), receiveOne(t, queue).ID.Sequence, "a time that has passed means now")
	submitAt(t, queue, 0, time.Time{})
	checkAttempts(t, queue, AttemptRecord{
		State: RecordScheduled, MaxAttempts: 25, DueAt: ceilMillis(near),
	})
	assert.Equal(t, Count(1), queue.Snapshot().Store.Delayed)

	delivery := receiveOne(t, queue)
	assert.False(t, time.Now().Before(near))
	assert.Zero(t, delivery.ID.Sequence)
	assert.Equal(t, Count(1), delivery.Attempt)
	record, err := queue.LookupAttempts(t.Context(), ID{})
	require.NoError(t, err)
	assert.Equal(t, ceilMillis(near), record.ReadyAt, "a moved record keeps its due time")
	assert.Zero(t, queue.Snapshot().Store.Delayed)

	later := time.Now().Add(100 * time.Millisecond)
	submitAt(t, queue, 2, later)
	for _, sequence := range []uint64{0, 1} {
		_, err := queue.Drop(t.Context(), ID{Sequence: sequence})
		assert.ErrorIs(t, err, ErrConflict, "a claimed record")
	}
	require.NoError(t, queue.Close(t.Context()))
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), receiveOne(t, queue).ID.Sequence)
	assert.False(t, time.Now().Before(later))
	require.NoError(t, queue.Close(t.Context()))
}

func TestRunAtRefusals(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	for _, seconds := range []int64{
		math.MaxInt64, math.MaxInt64 / 1000, math.MinInt64 / 1000, math.MinInt64,
	} {
		_, err := queue.SubmitBatch(t.Context(), []Entry{{RunAt: time.Unix(seconds, 0)}})
		assert.ErrorIs(t, err, ErrInvalidInput, "%d", seconds)
	}
	submitAt(t, queue, 0, time.Unix(math.MaxInt64/1000-1, 999_999_999))
	record, err := queue.LookupAttempts(t.Context(), ID{})
	require.NoError(t, err)
	assert.Equal(t, time.Unix(math.MaxInt64/1000, 0), record.DueAt)

	v1, _ := openTestQueue(t, testConfig(t))
	_, err = v1.SubmitBatch(t.Context(), []Entry{{RunAt: time.Unix(1, 0)}})
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestDelayedRecordIsNoFailureUntilItFails(t *testing.T) {
	config := retryConfig(t, 0, 50*time.Millisecond)
	queue, directory := openTestQueue(t, config)
	far := time.Now().Add(time.Hour)
	submitAt(t, queue, 0, far)
	submitAt(t, queue, 1, far)
	query := FailureQuery{State: RecordScheduled, Limit: 9}
	records, err := queue.ListFailures(t.Context(), query)
	require.NoError(t, err)
	assert.Empty(t, records)

	_, err = queue.RetryNow(t.Context(), ID{Sequence: 1})
	require.NoError(t, err)
	queue.StopAdmission()
	retry := failOne(t, queue, FailRequest{})
	records, err = queue.ListFailures(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, uint64(1), records[0].ID.Sequence)
	delivery := receiveOne(t, queue)
	assert.False(t, time.Now().Before(retry.RetryAt), "a drain waits for a retry")
	_, err = queue.AckBatch(t.Context(), []Token{delivery.Token})
	require.NoError(t, err)
	_, err = queue.Receive(t.Context(), 1)
	assert.ErrorIs(t, err, ErrDrained, "a drain does not wait for a delayed record")
	require.NoError(t, queue.Close(t.Context()))

	request := resizeRequest(t, directory)
	request.Next.MaxPendingItems++
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	assert.Equal(t, Count(1), inspection.Store.Delayed)
	assert.Equal(t, RetryCounts{}, inspection.Store.Retries)
}
