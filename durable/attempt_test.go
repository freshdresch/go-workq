//go:build linux

package durable

import (
	"context"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func submitSequences(t *testing.T, queue *Queue, count int) {
	t.Helper()
	for start := 0; start < count; {
		entries := make([]Entry, min(count-start, int(queue.config.Runtime.Batches.SubmitItems)))
		for index := range entries {
			entries[index].ID.Sequence = uint64(start + index)
		}
		_, err := queue.SubmitBatch(t.Context(), entries)
		require.NoError(t, err)
		start += len(entries)
	}
}

// holdAttempt leaves record 0 held, record 1 released, and record 2 never received.
func holdAttempt(t *testing.T, directory string) *Queue {
	t.Helper()
	queue, err := Open(t.Context(), directory, v2Config(t, Synchronized))
	require.NoError(t, err)
	submitSequences(t, queue, 3)
	assert.Equal(t, uint64(0), receiveOne(t, queue).ID.Sequence)
	require.NoError(t, queue.Release(receiveOne(t, queue).Token))
	return queue
}

func TestOnlyHeldDeliveryCostsAnAttempt(t *testing.T) {
	for _, end := range []string{"kill", "abort", "close"} {
		t.Run(end, func(t *testing.T) {
			request := newCrashFixture(t, crashRequest{Operation: "attempt", Phase: "applied"})
			before := time.Now()
			switch end {
			case "kill":
				killCrashChild(t, request)
			case "abort":
				queue := holdAttempt(t, request.Directory)
				queue.Abort(nil)
				require.ErrorIs(t, queue.Wait(), ErrStopped)
			case "close":
				require.NoError(t, holdAttempt(t, request.Directory).Close(t.Context()))
			}

			queue, err := Open(t.Context(), request.Directory, v2Config(t, Synchronized))
			require.NoError(t, err)
			after := time.Now()
			assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
			for range 2 {
				delivery := receiveOne(t, queue)
				assert.NotZero(t, delivery.ID.Sequence)
				assert.Equal(t, Count(1), delivery.Attempt)
				assert.Equal(t, Count(25), delivery.MaxAttempts)
				_, err = queue.AckBatch(t.Context(), []Token{delivery.Token})
				require.NoError(t, err)
			}
			require.NoError(t, queue.Close(t.Context()))

			opened, err := openOffline(t.Context(), request.Directory)
			require.NoError(t, err)
			defer func() { assert.NoError(t, opened.close()) }()
			var failed, due []byte
			require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
				"SELECT failed_attempts,due_at FROM receipts WHERE state=2").Scan(&failed, &due))
			assert.Equal(t, []byte{0, 0, 0, 1}, failed)
			millis, err := decodeUint64(due)
			require.NoError(t, err)
			dueAt := time.UnixMilli(int64(millis))
			assert.WithinRange(t, dueAt, before.Add(900*time.Millisecond), after.Add(1101*time.Millisecond))
		})
	}
}

func TestPoisonRecordDies(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Retry.MaxAttempts = 3
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	reopen := func() {
		require.NoError(t, queue.Close(t.Context()))
		var err error
		queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
	}
	for attempt := range config.Retry.MaxAttempts {
		poison := receiveOne(t, queue)
		assert.Zero(t, poison.ID.Sequence)
		assert.Equal(t, attempt+1, poison.Attempt)
		reopen()
		later := receiveOne(t, queue)
		assert.Equal(t, uint64(1), later.ID.Sequence)
		require.NoError(t, queue.Release(later.Token))
		if attempt+1 == config.Retry.MaxAttempts {
			break
		}
		assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
		require.NoError(t, queue.Close(t.Context()))
		// Nothing moves due records yet, so this edit stands in for the end of the delay.
		editStore(t, directory, "UPDATE receipts SET state=0,due_at=zeroblob(8) WHERE state=2")
		reopen()
	}
	assert.Equal(t, RetryCounts{Dead: 1}, queue.Snapshot().Store.Retries)
	require.NoError(t, queue.Close(t.Context()))
}

func TestLoweredMaximumKillsUsedUpRecords(t *testing.T) {
	config := v2Config(t, Synchronized)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 3)
	require.NoError(t, queue.Close(t.Context()))
	editStore(t, directory, `UPDATE receipts
 SET failed_attempts=x'00000003',failed_at=x'0000000000000001';
 UPDATE receipts SET state=2,due_at=x'0000000000000001' WHERE id=(SELECT min(id) FROM receipts);
 UPDATE receipts SET max_attempts=x'00000009' WHERE id=(SELECT max(id) FROM receipts)`)

	config.Retry.MaxAttempts = 3
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Dead: 2}, queue.Snapshot().Store.Retries)
	delivery := receiveOne(t, queue)
	assert.Equal(t, uint64(2), delivery.ID.Sequence, "its own maximum still allows attempts")
	assert.Equal(t, Count(4), delivery.Attempt)
	assert.Equal(t, Count(9), delivery.MaxAttempts)
	_, err = queue.AckBatch(t.Context(), []Token{delivery.Token})
	require.NoError(t, err)
	queue.StopAdmission()
	_, err = queue.Receive(t.Context(), 1)
	assert.ErrorIs(t, err, ErrDrained)
	require.NoError(t, queue.Close(t.Context()))
}

func TestCanceledRecoveryCountsNothingTwice(t *testing.T) {
	// After the canceled batch, the next Open still needs two.
	const total = 2*recoveryBatch + 44
	config := v2Config(t, Synchronized)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, total)
	require.NoError(t, queue.Close(t.Context()))
	editStore(t, directory, "UPDATE receipts SET started=1")

	opened, err := openOffline(t.Context(), directory)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, opened.storage.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		require.True(t, ok)
		connection.RegisterCommitHook(func() int {
			cancel()
			return 0
		})
		return nil
	}))
	require.ErrorIs(t, opened.recoverAttempts(ctx, config, true), context.Canceled)
	require.NoError(t, opened.close())
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: recoveryBatch}, inspection.Store.Retries)

	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: total}, queue.Snapshot().Store.Retries)
	require.NoError(t, queue.Close(t.Context()))
	opened, err = openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	var once int
	require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM receipts WHERE failed_attempts=x'00000001'").Scan(&once))
	assert.Equal(t, total, once)
}

func TestStartLargerThanGroupLimit(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Runtime.Batches.SubmitItems, config.Runtime.Batches.AckItems = 2, 2
	config.Runtime.Group.Operations = 2
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 4)
	// The coordinator loads every record before it answers this later command.
	_, err := queue.Lookup(t.Context(), nil)
	require.NoError(t, err)
	deliveries, err := queue.Receive(t.Context(), 4)
	require.NoError(t, err)
	require.Len(t, deliveries, 4)
	_, err = queue.AckBatch(t.Context(), []Token{deliveries[0].Token, deliveries[3].Token})
	require.NoError(t, err)
}

func TestCutoffWhileStartWaits(t *testing.T) {
	for _, test := range []struct {
		name    string
		cut     func(*Queue)
		refused bool
	}{
		{"stop delivery", (*Queue).StopDelivery, false},
		{"maintenance", func(q *Queue) {
			q.mu.Lock()
			defer q.mu.Unlock()
			_ = q.enterMaintenanceLocked(WALEnvelopeExceeded)
		}, true},
		{"closing", func(q *Queue) {
			q.mu.Lock()
			defer q.mu.Unlock()
			q.cutoffLocked()
		}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := v2Config(t, Synchronized)
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := Open(t.Context(), directory, config)
			require.NoError(t, err)
			submitSequences(t, queue, 2)
			held := receiveOne(t, queue)
			entered, resume := make(chan struct{}), make(chan struct{})
			gate := make(chan error, 1)
			go func() {
				_, err := queue.submitBatchObserved(t.Context(), nil,
					executionGate{entered: entered, release: resume})
				gate <- err
			}()
			<-entered
			queue.mu.Lock()
			target := queue.lastSequence + 2
			queue.mu.Unlock()
			// The Release waits behind the gate too, and every cutoff here allows it.
			released := make(chan error, 1)
			go func() { released <- queue.Release(held.Token) }()
			acquired := &acquisitionGate{acquired: make(chan struct{}), resume: make(chan struct{})}
			close(acquired.resume)
			var deliveries []Delivery
			received := make(chan error, 1)
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				var err error
				deliveries, err = queue.receiveObserved(ctx, 1, acquired)
				received <- err
			}()
			<-acquired.acquired
			waitForHandoff(t, queue, target)
			cancel()
			test.cut(queue)
			close(resume)
			require.NoError(t, <-gate)
			require.NoError(t, <-released)
			err = <-received
			if test.refused {
				assert.ErrorIs(t, err, ErrStopped)
				assert.Empty(t, deliveries)
				assert.Zero(t, queue.Snapshot().Delivery.Claims)
			} else {
				require.NoError(t, err)
				require.Len(t, deliveries, 1)
				require.NoError(t, queue.Release(deliveries[0].Token))
			}

			// A maintenance stop is also the terminal error that Close returns.
			_ = queue.Close(t.Context())
			queue, err = Open(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Zero(t, queue.Snapshot().Store.Retries)
			assert.Equal(t, Count(1), receiveOne(t, queue).Attempt)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

func TestAckNeedsAStartAndItsOwnDurability(t *testing.T) {
	queue := groupFixture(t, v2Config(t, Synchronized))
	runGroup(t, queue, submitCommand(Entry{}))
	delivery := Delivery{Token: encodeToken(queue.opened.metadata.uuid, 1, ID{}, 1)}
	queue.claims[0] = claim{used: true, acquired: true, delivery: delivery}
	ack := &command{kind: ackCommand, tokens: []Token{delivery.Token}}
	start := &command{kind: startCommand, deliveries: []Delivery{delivery}}
	checkMode := func(want int64) {
		t.Helper()
		settings, err := queue.opened.storage.readSettings(t.Context())
		require.NoError(t, err)
		assert.Equal(t, want, settings.Synchronous)
	}

	assert.ErrorIs(t, runGroup(t, queue, ack).commands[0].err, ErrStaleToken)
	require.NoError(t, runGroup(t, queue, start).commands[0].err)
	checkMode(synchronousNormal)
	require.NoError(t, runGroup(t, queue, ack).commands[0].err)
	checkMode(synchronousFull)
}

func TestDefaultRetryDelay(t *testing.T) {
	assert.InDelta(t, 625*time.Second, defaultRetryDelay(5), float64(63*time.Second))
	assert.Equal(t, time.Duration(math.MaxInt64), defaultRetryDelay(math.MaxUint32))
}
