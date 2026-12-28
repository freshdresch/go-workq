//go:build linux || darwin

package durable

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeliverySaysSinceWhenTheRecordWasReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, retryConfig(t, 0, time.Hour))
		opened := time.Now()
		assert.Equal(t, opened, queue.Snapshot().OpenedAt)
		// receive takes the record after it has waited, and returns when it became ready.
		receive := func(sequence uint64) (Delivery, time.Time) {
			t.Helper()
			time.Sleep(time.Minute)
			record, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
			require.NoError(t, err)
			delivery := receiveSequence(t, queue, sequence)
			assert.Equal(t, record.ReadyAt, delivery.ReadyAt)
			assert.Equal(t, time.Now(), queue.Snapshot().HeldSince)
			return delivery, delivery.ReadyAt
		}
		fail := func(delivery Delivery) {
			t.Helper()
			_, err := queue.Fail(t.Context(), FailRequest{Token: delivery.Token, Err: errWork})
			require.NoError(t, err)
		}

		submitEntries(t, queue, keyed(1, "a"), keyed(2, "a"))
		held, readyAt := receive(1)
		assert.Equal(t, opened, readyAt, "accepted")
		releaseHeld(t, queue, held.Token)
		assert.Zero(t, queue.Snapshot().HeldSince)
		held, readyAt = receive(1)
		assert.Equal(t, opened, readyAt, "released")
		fail(held)
		due := time.Now().Add(time.Hour)
		time.Sleep(2 * time.Hour)
		held, readyAt = receive(1)
		assert.Equal(t, due, readyAt, "retried")
		fail(held)
		retried := time.Now()
		_, err := queue.RetryNow(t.Context(), ID{Sequence: 1})
		require.NoError(t, err)
		held, readyAt = receive(1)
		assert.Equal(t, retried, readyAt, "RetryNow")
		promoted := time.Now()
		ackOne(t, queue, held)
		_, readyAt = receive(2)
		assert.Equal(t, promoted, readyAt, "unblocked")

		due = time.Now().Add(time.Hour)
		submitEntries(t, queue, Entry{ID: ID{Sequence: 3}, RunAt: due})
		time.Sleep(time.Hour)
		since := queue.Snapshot().HeldSince
		assert.Equal(t, due, receiveSequence(t, queue, 3).ReadyAt, "due")
		assert.Equal(t, since, queue.Snapshot().HeldSince, "record 2 is held for longer")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestBacklogCoversLoadedRecordsUntilDeliveryStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, limitedConfig(t, Limit{Name: "api", MaxRunning: 5}))
		accepted := time.Now()
		submitPriority(t, queue, PriorityLow, 1, 2)
		submitEntries(t, queue, limitedEntry(10, "api"), limitedEntry(11, "api"))
		settleLoads(t, queue)
		time.Sleep(3 * time.Hour)
		snapshot := queue.Snapshot()
		assert.Equal(t, Count(4), snapshot.Delivery.Loaded)
		assert.Equal(t, accepted, snapshot.BacklogSince)
		assert.Equal(t, PriorityBacklog{Low: accepted}, snapshot.BacklogByPriority)
		assert.Equal(t, accepted, queue.Limits()[0].BacklogSince)

		queue.StopDelivery()
		snapshot = queue.Snapshot()
		assert.Zero(t, snapshot.BacklogSince)
		assert.Zero(t, snapshot.BacklogByPriority)
		assert.Zero(t, queue.Limits()[0].BacklogSince)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestOutcomesCountEachRecordOnce(t *testing.T) {
	config := retryConfig(t, 1, 0)
	queue, _ := openTestQueue(t, config)
	ready, equal := flagged(1, "work"), flagged(2, "work")
	entries := []Entry{ready, equal, {ID: ID{Sequence: 3}}, {ID: ID{Sequence: 4}}}
	submitEntries(t, queue, entries...)
	submitEntries(t, queue, entries...)
	held := receiveSequence(t, queue, 1)
	ackOne(t, queue, held)
	ackOne(t, queue, held)
	held = receiveSequence(t, queue, 3)
	cancelHeld(t, queue, held)
	_, err := queue.Fail(t.Context(), FailRequest{Token: held.Token, Err: errWork})
	require.NoError(t, err)
	_, err = queue.Cancel(t.Context(), ID{Sequence: 4})
	require.NoError(t, err)
	dropSequence(t, queue, 4)

	submitEntries(t, queue, Entry{ID: ID{Sequence: 5}}, Entry{ID: ID{Sequence: 6}})
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	dropSequence(t, queue, 5)
	receiveSequence(t, queue, 6)
	got := queue.Snapshot().Outcomes
	assert.Equal(t, OutcomeStats{
		Accepted: 5, Skipped: 2, Acks: 1, Failures: 2, Dead: 1, Canceled: 1, Dropped: 2,
		Commits: got.Commits,
	}, got)

	queue = reopen(t, queue, config, 0)
	snapshot := queue.Snapshot()
	assert.Equal(t, RecoveryStats{Dead: 1}, snapshot.Recovered)
	assert.Equal(t, OutcomeStats{}, snapshot.Outcomes)
	require.NoError(t, queue.Close(t.Context()))
}

func TestRecordLimitIsWhereSubmissionsEnd(t *testing.T) {
	for name, payload := range map[string]int{"small": 0, "large": 16 << 10} {
		t.Run(name, func(t *testing.T) {
			config := retryConfig(t, 0, time.Hour)
			config.Durability = ProcessCrash
			config.Policy.DatabaseLimit = 2 << 20
			queue, _ := openTestQueue(t, config)
			empty := queue.Snapshot().Store.RecordLimit
			assert.Less(t, empty, config.Policy.DatabaseLimit)
			fillDatabase(t, queue, payload, 0)
			store := queue.Snapshot().Store
			assert.Less(t, store.RecordLimit, empty)
			used := Bytes(store.PageCount-store.FreePages) * pageSize
			assert.LessOrEqual(t, used, store.RecordLimit)
			assert.Greater(t, used, store.RecordLimit-Bytes(payload)-8*pageSize)
		})
	}
	t.Run("reserve above the limit", func(t *testing.T) {
		config := retryConfig(t, 0, time.Hour)
		config.Policy.DatabaseLimit = basePages * pageSize
		queue, _ := openTestQueue(t, config)
		assert.Zero(t, queue.Snapshot().Store.RecordLimit)
	})
}
