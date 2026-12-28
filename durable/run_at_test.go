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
			State: RecordScheduled, MaxAttempts: 25, DueAt: ceilMillis(near), RunAt: ceilMillis(near),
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

func checkRunAt(t *testing.T, queue *Queue, id ID, want time.Time, when string) {
	t.Helper()
	record, err := queue.LookupRecord(t.Context(), id)
	require.NoError(t, err)
	assert.Equal(t, want, record.RunAt, when)
}

func TestRunAtIsKeptToTheMillisecond(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	passed := time.UnixMilli(time.Now().Add(-time.Hour).UnixMilli())
	for sequence, test := range []struct {
		runAt time.Time
		want  time.Time
	}{
		{time.Time{}, time.Time{}},
		{passed, passed},
		{passed.Add(1), passed.Add(time.Millisecond)},
		{time.UnixMilli(1), time.UnixMilli(1)},
		{time.Unix(0, 1), time.UnixMilli(1)},
		{time.Unix(0, 0), time.UnixMilli(1)},
		{time.Unix(0, -1), time.UnixMilli(1)},
		{time.Unix(-3600, 0), time.UnixMilli(1)},
	} {
		submitAt(t, queue, uint64(sequence), test.runAt)
		delivery := receiveSequence(t, queue, uint64(sequence))
		assert.Equal(t, test.want, delivery.RunAt, "%v", test.runAt)
		checkRunAt(t, queue, delivery.ID, test.want, test.runAt.String())
	}
}

func TestRunAtStaysTheSame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, time.Hour)
		queue, directory := openTestQueue(t, config)
		first, second := keyed(0, "a"), keyed(1, "a")
		second.RunAt = time.Now().Add(time.Hour)
		want := ceilMillis(second.RunAt)
		submitEntries(t, queue, first, second)
		second.RunAt = second.RunAt.Add(day)
		submitEntries(t, queue, second)
		time.Sleep(2 * time.Hour)
		ackOne(t, queue, receiveSequence(t, queue, 0))
		receive := func(after string) Delivery {
			t.Helper()
			delivery := receiveSequence(t, queue, 1)
			assert.Equal(t, want, delivery.RunAt, after)
			checkRunAt(t, queue, second.ID, want, "held after "+after)
			return delivery
		}
		retryNow := func(after string) {
			t.Helper()
			checkRunAt(t, queue, second.ID, want, after)
			require.NoError(t, errorOf(queue.RetryNow(t.Context(), second.ID)))
		}

		releaseHeld(t, queue, receive("a wait for the serial key").Token)
		request := SnoozeRequest{Token: receive("a release").Token, Delay: time.Hour}
		require.NoError(t, errorOf(queue.Snooze(t.Context(), request)))
		retryNow("a snooze")
		failed := FailRequest{Token: receive("RetryNow of a scheduled record").Token, Err: errWork}
		require.NoError(t, errorOf(queue.Fail(t.Context(), failed)))
		checkRunAt(t, queue, second.ID, want, "a failure")
		failed = FailRequest{Token: receive("a retry").Token, Err: errWork, Final: true}
		require.NoError(t, errorOf(queue.Fail(t.Context(), failed)))
		retryNow("a death")

		queue = reopened(t, queue, directory, config)
		releaseHeld(t, queue, receive("RetryNow of a dead record and a restart").Token)
		require.NoError(t, queue.Close(t.Context()))
		resize := resizeRequest(t, directory)
		resize.Next.MaxPendingItems++
		require.NoError(t, errorOf(Resize(t.Context(), directory, resize)))
		config.Policy = resize.Next
		queue = reopened(t, queue, directory, config)
		receive("Resize")

		// Without a close, these files are what a crash leaves.
		files := readFiles(t, directory)
		delete(files, databaseName+"-shm")
		require.NoError(t, queue.Close(t.Context()))
		crashed := t.TempDir()
		writeFiles(t, crashed, files)
		var err error
		queue, err = Open(t.Context(), crashed, config)
		require.NoError(t, err)
		require.Equal(t, RecoveryStats{Retried: 1}, queue.Snapshot().Recovered)
		receive("a crash")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestFinishedReceiptsHaveNoRunAt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, 0)
		config.Retry.DeadRetention = time.Millisecond
		queue, directory := openTestQueue(t, config)
		for sequence := range uint64(5) {
			submitAt(t, queue, sequence, time.Now().Add(-time.Hour))
		}
		ackOne(t, queue, receiveSequence(t, queue, 0))
		cancelHeld(t, queue, receiveSequence(t, queue, 1))
		failOne(t, queue, FailRequest{Final: true})
		time.Sleep(2 * time.Millisecond)
		passMaintenanceTurn(t, queue)
		require.Equal(t, uint64(1), queue.Snapshot().Outcomes.Expired)
		canceled := receiveSequence(t, queue, 3)
		cancelHeld(t, queue, canceled)
		releaseHeld(t, queue, canceled.Token)
		dropSequence(t, queue, 4)
		queue = reopened(t, queue, directory, config)
		assert.Equal(t, RecoveryStats{Canceled: 1}, queue.Snapshot().Recovered)
		require.NoError(t, queue.Close(t.Context()))

		opened, err := openOffline(t.Context(), directory)
		require.NoError(t, err)
		var receipts int
		var planned int
		require.NoError(t, opened.storage.conn.QueryRowContext(
			t.Context(), "SELECT count(*),count(run_at) FROM receipts",
		).Scan(&receipts, &planned))
		assert.Equal(t, 5, receipts)
		assert.Zero(t, planned)
		require.NoError(t, opened.close())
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
}

func TestDelayedRecordIsNoFailureUntilItFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, 50*time.Millisecond)
		queue, directory := openTestQueue(t, config)
		far := time.Now().Add(time.Hour)
		submitAt(t, queue, 0, far)
		submitAt(t, queue, 1, far)
		query := RecordQuery{List: ListRetrying, Limit: 9}
		assert.Empty(t, listSequences(t, queue, query))

		_, err := queue.RetryNow(t.Context(), ID{Sequence: 1})
		require.NoError(t, err)
		queue.StopAdmission()
		retry := failOne(t, queue, FailRequest{})
		assert.Equal(t, []uint64{1}, listSequences(t, queue, query))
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
		queue := groupFixture(t, largeConfig(t, Synchronized))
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
		config := largeConfig(t, Synchronized)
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
		failures, err := queue.ListRecords(t.Context(), RecordQuery{List: ListDead, Limit: 1})
		require.NoError(t, err)
		require.Len(t, failures.Records, 1)
		assert.Equal(t, accepted, failures.Records[0].AcceptedAt)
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
