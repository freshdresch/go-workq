//go:build linux || darwin

package durable

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCanceledRelease(t *testing.T) {
	for _, config := range []Config{testConfig(t), v2Config(t, Synchronized)} {
		t.Run(string(config.Policy.Format), func(t *testing.T) {
			queue, _ := openTestQueue(t, config)
			submitSequences(t, queue, 1)
			held := receiveOne(t, queue)
			ctx, cancel := context.WithCancel(t.Context())
			entered, resume := make(chan struct{}), make(chan struct{})
			gate := make(chan error, 1)
			go func() {
				_, err := queue.submitBatchObserved(t.Context(), nil,
					executionGate{entered: entered, release: resume})
				gate <- err
			}()
			<-entered
			queue.mu.Lock()
			target := queue.lastSequence + 1
			queue.mu.Unlock()
			var result ReleaseResult
			var err error
			released := make(chan struct{})
			go func() {
				defer close(released)
				result, err = queue.Release(ctx, held.Token)
			}()
			waitForHandoff(t, queue, target)
			cancel()
			<-released
			assert.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, Unknown, result.Decision)
			assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.UnknownResponses)
			close(resume)
			require.NoError(t, <-gate)

			// The abandoned Release still runs, and its token cannot release the next attempt.
			next := receiveOne(t, queue)
			assert.Equal(t, held.Attempt, next.Attempt)
			result, err = queue.Release(t.Context(), held.Token)
			assert.ErrorIs(t, err, ErrStaleToken)
			assert.Equal(t, NotApplied, result.Decision)

			result, err = queue.Release(ctx, next.Token)
			assert.ErrorIs(t, err, context.Canceled)
			assert.Equal(t, NotApplied, result.Decision)
			var missing context.Context
			result, err = queue.Release(missing, next.Token)
			assert.ErrorIs(t, err, ErrInvalidInput)
			assert.Equal(t, NotApplied, result.Decision)
			releaseHeld(t, queue, next.Token)
			assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.UnknownResponses)
		})
	}
}

func TestRecordHeldUntilItsResult(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	checkHeld := func(sequence uint64, state RecordState, held bool) {
		t.Helper()
		record, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
		require.NoError(t, err)
		assert.Equal(t, state, record.State)
		assert.Equal(t, held, record.Held)
	}
	checkHeld(0, RecordReady, false)
	failed, last := receiveOne(t, queue), receiveOne(t, queue)
	checkHeld(0, RecordReady, true)
	_, err := queue.Fail(t.Context(), FailRequest{Token: failed.Token, Err: errWork})
	require.NoError(t, err)
	checkHeld(0, RecordScheduled, false)
	releaseHeld(t, queue, last.Token)
	checkHeld(1, RecordReady, false)
	receiveOne(t, queue)
	require.NoError(t, queue.Close(t.Context()))

	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	checkHeld(1, RecordScheduled, false)
	_, err = queue.RetryNow(t.Context(), ID{Sequence: 1})
	require.NoError(t, err)
	last = receiveOne(t, queue)
	queue.mu.Lock()
	_ = queue.enterMaintenanceLocked(MaintenanceWALRefusal)
	queue.mu.Unlock()
	checkHeld(1, RecordReady, true)
	releaseHeld(t, queue, last.Token)
	checkHeld(1, RecordReady, false)
	require.ErrorIs(t, queue.Close(t.Context()), ErrMaintenanceRequired)
}
