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

func submitAt(t *testing.T, queue *Queue, sequence uint64, runAt time.Time) {
	t.Helper()
	_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: sequence}, RunAt: runAt}})
	require.NoError(t, err)
}

func TestFirstRunWaitsForRunAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, time.Hour)
		queue, directory := openTestQueue(t, config)
		near := time.Now().Add(time.Hour)
		submitAt(t, queue, 0, near)
		submitAt(t, queue, 1, time.Now().Add(-time.Hour))
		assert.Equal(t, uint64(1), receiveOne(t, queue).ID.Sequence, "a past time means now")
		submitAt(t, queue, 0, time.Time{})
		checkRecord(t, queue, Record{
			State: RecordScheduled, MaxAttempts: 25, DueAt: ceilMillis(near),
		})
		assert.Equal(t, Count(1), queue.Snapshot().Store.Delayed)

		delivery := receiveOne(t, queue)
		assert.True(t, near.Equal(time.Now()))
		assert.Zero(t, delivery.ID.Sequence)
		assert.Equal(t, Count(1), delivery.Attempt)
		record, err := queue.LookupRecord(t.Context(), ID{})
		require.NoError(t, err)
		assert.Equal(t, ceilMillis(near), record.ReadyAt, "a moved record keeps its due time")
		assert.Zero(t, queue.Snapshot().Store.Delayed)

		// Reopening schedules the held records again after about a second.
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
		assert.True(t, later.Equal(time.Now()))
		require.NoError(t, queue.Close(t.Context()))
	})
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
	record, err := queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	assert.Equal(t, time.Unix(math.MaxInt64/1000, 0), record.DueAt)

	v1, _ := openTestQueue(t, testConfig(t))
	_, err = v1.SubmitBatch(t.Context(), []Entry{{RunAt: time.Unix(1, 0)}})
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestDelayedRecordIsNoFailureUntilItFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, 50*time.Millisecond)
		queue, directory := openTestQueue(t, config)
		far := time.Now().Add(time.Hour)
		submitAt(t, queue, 0, far)
		submitAt(t, queue, 1, far)
		query := RecordQuery{State: RecordScheduled, Failed: true, Limit: 9}
		records, err := queue.ListRecords(t.Context(), query)
		require.NoError(t, err)
		assert.Empty(t, records)

		_, err = queue.RetryNow(t.Context(), ID{Sequence: 1})
		require.NoError(t, err)
		queue.StopAdmission()
		retry := failOne(t, queue, FailRequest{})
		records, err = queue.ListRecords(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, records, 1)
		assert.Equal(t, uint64(1), records[0].ID.Sequence)
		delivery := receiveOne(t, queue)
		assert.True(t, retry.RetryAt.Equal(time.Now()), "a drain waits for a retry")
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
	})
}

func TestDrainDeliversWhatIsDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, 0)
		queue, directory := openTestQueue(t, config)
		due := time.Now().Add(time.Hour)
		submitAt(t, queue, 0, due)
		submitAt(t, queue, 1, due.Add(365*day))
		require.NoError(t, queue.Close(t.Context()))
		time.Sleep(time.Until(due) + time.Microsecond)

		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		queue.StopAdmission()
		snoozed := snoozeOne(t, queue, 0)
		assert.True(t, snoozed.DueAt.After(time.Now()), "rounded up to a millisecond")
		delivery := receiveOne(t, queue)
		_, err = queue.AckBatch(t.Context(), []Token{delivery.Token})
		require.NoError(t, err)

		started := time.Now()
		_, err = queue.Receive(t.Context(), 1)
		assert.ErrorIs(t, err, ErrDrained)
		assert.Zero(t, time.Since(started))
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestDrainEndsAfterDueTimeOfDroppedRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := groupFixture(t, v2Config(t, Synchronized))
		dropped := Entry{RunAt: time.Now().Add(time.Hour)}
		later := Entry{ID: ID{Sequence: 1}, RunAt: time.Now().Add(365 * day)}
		runGroup(t, queue, submitCommand(dropped, later), &command{kind: dropCommand})
		queue.StopAdmission()
		time.Sleep(time.Hour)
		received := make(chan error, 1)
		go func() {
			_, err := queue.Receive(t.Context(), 1)
			received <- err
		}()
		synctest.Wait()

		// The coordinator calls this when the dropped record would have been due.
		require.NoError(t, queue.moveDueRecords(t.Context()))
		assert.ErrorIs(t, <-received, ErrDrained)
	})
}

func TestDrainEndsAfterClockMovedBackDespiteTicks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := v2Config(t, Synchronized)
		config.Runtime.SQLite.CheckpointInterval = time.Second
		queue, _ := openTestQueue(t, config)
		due := time.Now().Add(time.Hour)
		submitAt(t, queue, 0, due)
		queue.StopAdmission()
		synctest.Wait()
		setNextDue := func(at time.Time) {
			queue.mu.Lock()
			defer queue.mu.Unlock()
			queue.nextDue = at
		}

		setNextDue(time.Now())
		received := make(chan error, 1)
		go func() {
			_, err := queue.Receive(t.Context(), 1)
			received <- err
		}()
		synctest.Wait()
		// Seen from a clock that moved back, the due time is in the future again.
		setNextDue(due)
		started := time.Now()
		require.ErrorIs(t, <-received, ErrDrained)
		assert.LessOrEqual(t, time.Since(started), 2*time.Second)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestAcceptedAtNeverChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, time.Hour)
		queue, directory := openTestQueue(t, config)
		accepted := ceilMillis(time.Now())
		submitSequences(t, queue, 3)
		submitAt(t, queue, 3, accepted.Add(3*time.Hour))
		time.Sleep(time.Hour)
		submitSequences(t, queue, 3)

		snoozeOne(t, queue, time.Hour)
		failOne(t, queue, FailRequest{Final: true})
		failures, err := queue.ListRecords(t.Context(), RecordQuery{State: RecordDead, Limit: 1})
		require.NoError(t, err)
		require.Len(t, failures, 1)
		assert.Equal(t, accepted, failures[0].AcceptedAt)
		_, err = queue.Drop(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		ids := []ID{{}, {Sequence: 1}, {Sequence: 2}, {Sequence: 3}}
		want := []Status{
			{ID: ids[0], Kind: StatusPending, AcceptedAt: accepted},
			{ID: ids[1], Kind: StatusDead, AcceptedAt: accepted},
			{ID: ids[2], Kind: StatusDropped, AcceptedAt: accepted, FinishedAt: ceilMillis(time.Now())},
			{ID: ids[3], Kind: StatusPending, AcceptedAt: accepted},
		}
		// Without a close, these files are what a crash leaves.
		files := readFiles(t, directory)
		delete(files, databaseName+"-shm")
		crashed := t.TempDir()
		writeFiles(t, crashed, files)
		inspection, err := Inspect(t.Context(), crashed, ids)
		require.NoError(t, err)
		assert.Equal(t, want, inspection.Statuses)
		require.NoError(t, queue.Close(t.Context()))

		request := resizeRequest(t, directory)
		request.Next.MaxReceipts++
		_, err = Resize(t.Context(), directory, request)
		require.NoError(t, err)
		time.Sleep(time.Hour)
		config.Policy, config.Retry.DeadRetention = request.Next, time.Minute
		queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
		_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
		require.NoError(t, err)
		passMaintenanceTurn(t, queue)
		want[0].Kind, want[0].FinishedAt = StatusAcknowledged, ceilMillis(time.Now())
		want[1].Kind, want[1].FinishedAt = StatusExpired, ceilMillis(time.Now())
		assert.Equal(t, ids[3], receiveOne(t, queue).ID, "due now")
		record, err := queue.LookupRecord(t.Context(), ids[3])
		require.NoError(t, err)
		assert.Equal(t, RecordReady, record.State)
		assert.Equal(t, accepted, record.AcceptedAt)
		statuses, err := queue.Lookup(t.Context(), ids)
		require.NoError(t, err)
		assert.Equal(t, want, statuses)
		require.NoError(t, queue.Close(t.Context()))
	})
}
