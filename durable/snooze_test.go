//go:build linux || darwin

package durable

import (
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func snoozeOne(t *testing.T, queue *Queue, delay time.Duration) SnoozeResult {
	t.Helper()
	request := SnoozeRequest{Token: receiveOne(t, queue).Token, Delay: delay}
	result, err := queue.Snooze(t.Context(), request)
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	again, err := queue.Snooze(t.Context(), request)
	assert.ErrorIs(t, err, ErrStaleToken)
	assert.Equal(t, SnoozeResult{Decision: NotApplied}, again)
	return result
}

func TestSnoozedRecordReturnsWithItsAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = time.Hour
		config := retryConfig(t, 0, 0)
		queue, directory := openTestQueue(t, config)
		submitSequences(t, queue, 1)
		first := snoozeOne(t, queue, delay)
		assert.True(t, first.DueAt.Equal(time.Now().Add(delay)))
		assert.Equal(t, Count(1), queue.Snapshot().Store.Delayed)
		assert.Equal(t, RetryCounts{}, queue.Snapshot().Store.Retries)

		failOne(t, queue, FailRequest{})
		assert.True(t, first.DueAt.Equal(time.Now()))
		failed, err := queue.LookupAttempts(t.Context(), ID{})
		require.NoError(t, err)
		second := snoozeOne(t, queue, 2*delay)
		assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
		assert.Zero(t, queue.Snapshot().Store.Delayed)
		checkAttempts(t, queue, AttemptRecord{
			State: RecordScheduled, FailedAttempts: 1, MaxAttempts: 25, FailedAt: failed.FailedAt,
			DueAt: second.DueAt, LastError: errWork.Error(),
		})
		require.NoError(t, queue.Close(t.Context()))

		queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
		assert.Equal(t, Count(2), receiveOne(t, queue).Attempt)
		assert.True(t, second.DueAt.Equal(time.Now()))
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestDrainLeavesSnoozedRecordThatNeverFailed(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	submitSequences(t, queue, 1)
	snoozeOne(t, queue, 0)
	snoozed := snoozeOne(t, queue, math.MaxInt64)
	queue.StopAdmission()
	assert.Greater(t, time.Until(snoozed.DueAt), 290*365*day)
	_, err := queue.Receive(t.Context(), 1)
	assert.ErrorIs(t, err, ErrDrained)
}
