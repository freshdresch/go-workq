//go:build linux || darwin

package durable

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ageRecords makes every record look as if it entered its state two hours ago.
var ageRecords = fmt.Sprintf(
	"UPDATE receipts SET state_at=x'%x'", storedMillis(time.Now().Add(-2*time.Hour)))

func submitAndAck(t *testing.T, queue *Queue, ids ...ID) (last Token) {
	t.Helper()
	for _, id := range ids {
		_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: id}})
		require.NoError(t, err)
		last = receiveOne(t, queue).Token
		_, err = queue.AckBatch(t.Context(), []Token{last})
		require.NoError(t, err)
	}
	return last
}

func waitRemoved(t *testing.T, queue *Queue, want uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return queue.Snapshot().Outcomes.ReceiptsRemoved >= want
	}, 10*time.Second, time.Millisecond)
}

func TestReceiptLeavesAfterItsPeriod(t *testing.T) {
	const period = 50 * time.Millisecond
	config := retryConfig(t, 0, time.Hour)
	config.ReceiptRetention = period
	config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
	queue, _ := openTestQueue(t, config)
	finished := time.Now()
	token := submitAndAck(t, queue, ID{})
	waitRemoved(t, queue, 1)
	assert.GreaterOrEqual(t, time.Since(finished), period)
	assert.Equal(t, StoreCounts{}, queue.Snapshot().Store.Counts)

	_, err := queue.AckBatch(t.Context(), []Token{token})
	assert.ErrorIs(t, err, ErrStaleToken)
	statuses, err := queue.Lookup(t.Context(), []ID{{}})
	require.NoError(t, err)
	assert.Equal(t, StatusAbsent, statuses[0].Kind)
	submitSequences(t, queue, 1)
	assert.Zero(t, receiveOne(t, queue).ID, "the ID is new work")
}

func TestSweepKeepsPendingYoungAndRetired(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Retry.DeadRetention = -1
	queue, directory := openTestQueue(t, config)
	finished, pending, floor := [16]byte{1}, [16]byte{2}, [16]byte{3}
	submitAndAck(t, queue, ID{Producer: finished}, ID{Producer: pending},
		ID{Producer: floor}, ID{Producer: floor, Sequence: 1})
	_, err := queue.RetireThrough(t.Context(), floor, 0)
	require.NoError(t, err)
	// More rows than one turn reads, so the pass must continue behind them.
	const total = sweepBatch*sweepRowsPerReceipt - 1
	submitSequences(t, queue, total)
	_, err = queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Producer: pending, Sequence: 1}}})
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	editStore(t, directory, ageRecords)
	editStore(t, directory, makeDead+" WHERE state=0 AND id>x'02'")

	kept := StoreCounts{
		PendingItems: total + 1, Receipts: total + 4, Producers: 4, RetiredProducers: 1,
	}
	swept := kept
	swept.Receipts, swept.Producers = total+1, 3
	for _, test := range []struct {
		retention time.Duration
		removed   uint64
		want      StoreCounts
	}{{0, 0, kept}, {3 * time.Hour, 0, kept}, {time.Hour, 3, swept}} {
		config.ReceiptRetention = test.retention
		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		waitRemoved(t, queue, test.removed)
		passMaintenanceTurn(t, queue)
		assert.Equal(t, test.removed, queue.Snapshot().Outcomes.ReceiptsRemoved)
		assert.Equal(t, test.want, queue.Snapshot().Store.Counts, "%v", test.retention)
		statuses, err := queue.Lookup(t.Context(), []ID{{Producer: floor}})
		require.NoError(t, err)
		assert.Equal(t, StatusRetired, statuses[0].Kind)
		require.NoError(t, queue.Close(t.Context()))
		inspection, err := Inspect(t.Context(), directory, nil)
		require.NoError(t, err)
		assert.Equal(t, test.want, inspection.Store.Counts)
	}
}

func TestSweepBeforeCleanupKeepsTheMarker(t *testing.T) {
	config := expandedRuntime(t)
	config.Policy.Profile = FormatV2
	config.ReceiptRetention = time.Hour
	queue := retiredChunkFixture(t, config)
	require.NoError(t, queue.sweepReceipts(t.Context()))
	commits := queue.Snapshot().Outcomes.Commits
	require.NoError(t, queue.sweepReceipts(t.Context()))
	assert.Equal(t, commits, queue.Snapshot().Outcomes.Commits, "young receipts cause no write")

	storage := queue.opened.storage
	_, err := storage.conn.ExecContext(t.Context(), ageRecords)
	require.NoError(t, err)
	for range 16 {
		require.NoError(t, queue.sweepReceipts(t.Context()))
	}
	want := StoreCounts{Producers: 1, RetiredProducers: 1, CleanupMarkers: 1}
	assert.Equal(t, want, queue.Snapshot().Store.Counts)
	require.NoError(t, queue.cleanupTurn(t.Context()))
	want.CleanupMarkers = 0
	metadata, err := storage.readMetadata(t.Context())
	require.NoError(t, err)
	assert.Equal(t, want, metadata.counts)
	_, _, err = storage.validateLogicalState(t.Context(), metadata)
	assert.NoError(t, err)
}

func TestFullStoreStartsASweepEarly(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Policy.MaxPendingItems, config.Policy.MaxReceipts = 1, 1
	config.ReceiptRetention = time.Hour
	config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
	queue, _ := openTestQueue(t, config)
	submitAndAck(t, queue, ID{})
	var next time.Time
	var ageErr error
	require.Eventually(t, func() bool {
		_, err := queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
			next = queue.sweep.next
		}))
		return err == nil && time.Until(next) > time.Minute
	}, 10*time.Second, time.Millisecond, "the first pass ends")
	_, err := queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
		_, ageErr = queue.opened.storage.conn.ExecContext(t.Context(), ageRecords)
	}))
	require.NoError(t, err)
	require.NoError(t, ageErr)

	entry := Entry{ID: ID{Sequence: 1}}
	_, err = queue.SubmitBatch(t.Context(), []Entry{entry})
	require.ErrorIs(t, err, ErrCapacity)
	waitRemoved(t, queue, 1)
	_, err = queue.SubmitBatch(t.Context(), []Entry{entry})
	assert.NoError(t, err)
}

func TestBacklogSinceIsTheNextRecordToLoad(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 1, 1
	config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
	queue, _ := openTestQueue(t, config)
	assert.Zero(t, queue.Snapshot().BacklogSince)
	for sequence := range uint64(3) {
		submitAt(t, queue, sequence, time.Time{})
		time.Sleep(2 * time.Millisecond) // The store keeps whole milliseconds.
	}
	for sequence := range uint64(3) {
		held := receiveOne(t, queue)
		var want time.Time
		if sequence < 2 {
			next, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence + 1})
			require.NoError(t, err)
			want = next.ReadyAt
		}
		assert.Eventually(t, func() bool {
			return queue.Snapshot().BacklogSince.Equal(want)
		}, 10*time.Second, time.Millisecond, "while record %d is held", sequence)
		_, err := queue.AckBatch(t.Context(), []Token{held.Token})
		require.NoError(t, err)
	}
}

func TestGrowingProducerDoesNotHoldThePass(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.ReceiptRetention = time.Hour
	queue := groupFixture(t, config)
	token := encodeToken(queue.opened.metadata.uuid, 1, ID{}, 1)
	queue.claims[0] = claim{used: true, acquired: true, delivery: Delivery{Token: token}}
	entries := make([]Entry, 65)
	for index := range entries[1:] {
		entries[index+1].ID = ID{Producer: [16]byte{0xff}, Sequence: uint64(index)}
	}
	runGroup(t, queue, submitCommand(entries...))
	startClaims(t, queue)
	runGroup(t, queue, &command{kind: ackCommand, tokens: []Token{token}})
	_, err := queue.opened.storage.conn.ExecContext(t.Context(), ageRecords)
	require.NoError(t, err)

	for turn := range uint64(4) {
		last := ID{Producer: [16]byte{0xff}, Sequence: 64 + turn}
		runGroup(t, queue, submitCommand(Entry{ID: last}))
		require.NoError(t, queue.sweepReceipts(t.Context()))
	}
	assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.ReceiptsRemoved)
}

func TestDroppedAndExpiredReceiptsLeaveToo(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Retry.DeadRetention, config.ReceiptRetention = time.Millisecond, time.Millisecond
	config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
	queue, _ := openTestQueue(t, config)
	submitAt(t, queue, 0, time.Now().Add(time.Hour))
	_, err := queue.Drop(t.Context(), ID{})
	require.NoError(t, err)
	waitRemoved(t, queue, 1)
	submitAt(t, queue, 1, time.Time{})
	failOne(t, queue, FailRequest{Final: true})
	waitRemoved(t, queue, 2)
	assert.Equal(t, StoreCounts{}, queue.Snapshot().Store.Counts)
}

func TestSweepTurnRemovesWhatWasAccepted(t *testing.T) {
	const accepted = sweepCommit + 100
	config := v2Config(t, Synchronized)
	config.ReceiptRetention = time.Hour
	entries, commands := make([]Entry, accepted), make([]*command, accepted+1)
	for index := range entries {
		id := ID{Sequence: uint64(index)}
		entries[index] = Entry{ID: id, RunAt: time.Now().Add(time.Hour)}
		commands[index+1] = &command{kind: dropCommand, id: id}
	}
	for _, test := range []struct {
		name         string
		duringCommit func(*Queue)
		want         uint64
	}{
		{"running", func(*Queue) {}, accepted},
		{"closing", func(queue *Queue) { queue.closing = true }, sweepCommit},
		{"aborting", func(queue *Queue) { queue.aborting = true }, sweepCommit},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue := groupFixture(t, config)
			require.NoError(t, queue.startSweep(t.Context()))
			commands[0] = submitCommand(entries...)
			runGroup(t, queue, commands...)
			_, err := queue.opened.storage.conn.ExecContext(t.Context(), ageRecords)
			require.NoError(t, err)
			require.NoError(t, hookCommits(queue.opened, func() int {
				test.duringCommit(queue)
				return 0
			}))
			require.NoError(t, queue.sweepReceipts(t.Context()))
			assert.Equal(t, test.want, queue.Snapshot().Outcomes.ReceiptsRemoved)
		})
	}
}

func TestOnlyRefusalThatReceiptsCauseHurriesTheSweep(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*DurablePolicy)
		hurry  bool
	}{
		{"pending items", func(policy *DurablePolicy) { policy.MaxPendingItems = 1 }, false},
		{"pending payload", func(policy *DurablePolicy) {
			policy.MaxPayload, policy.MaxPendingPayload = 1, 1
		}, false},
		{"receipts", func(policy *DurablePolicy) {
			policy.MaxPendingItems, policy.MaxReceipts = 1, 1
		}, true},
		{"producers", func(policy *DurablePolicy) { policy.MaxProducers = 1 }, true},
		{"pages", func(policy *DurablePolicy) { policy.DatabaseLimit = 40 * pageSize }, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := v2Config(t, Synchronized)
			test.change(&config.Policy)
			config.ReceiptRetention = time.Hour
			config.Runtime.SQLite.CheckpointInterval = time.Minute
			queue := groupFixture(t, config)
			queue.endSweep()
			group := runGroup(
				t,
				queue,
				submitCommand(Entry{RunAt: time.Now().Add(time.Hour)}),
				&command{kind: dropCommand},
				submitCommand(
					Entry{ID: ID{Sequence: 1}, Payload: []byte{1}},
					Entry{ID: ID{Producer: [16]byte{1}}, Payload: []byte{1}},
				),
			)
			assert.ErrorIs(t, group.commands[2].err, ErrCapacity)
			assert.False(t, queue.sweepDue(time.Now()), "less than a CheckpointInterval")
			assert.Equal(t, test.hurry, queue.sweepDue(time.Now().Add(time.Minute)))
			queue.config.PauseRetention = true
			assert.False(t, queue.sweepDue(time.Now().Add(time.Minute)))
		})
	}
}

func TestSweepStartsAtAnyStoredReceipt(t *testing.T) {
	config := v2Config(t, Synchronized)
	queue := groupFixture(t, config)
	queue.opened.metadata.lastOrder = 1 << 40
	entries := []Entry{{}, {ID: ID{Sequence: 1}}, {ID: ID{Sequence: 2}}}
	runGroup(t, queue, submitCommand(entries...))
	// The receipts of many later records are gone.
	queue.opened.metadata.lastOrder = 1 << 50
	starts := make(map[string]bool)
	for range 100 {
		require.NoError(t, queue.startSweep(t.Context()))
		starts[string(queue.sweep.start)] = true
	}
	assert.Len(t, starts, len(entries))
}
