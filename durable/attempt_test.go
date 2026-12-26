//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type beforeExecute func()

func (f beforeExecute) BeforeExecute() { f() }

// hookCommits runs hook in each later COMMIT, which fails if hook does not return zero.
func hookCommits(opened *validatedStore, hook func() int) error {
	return opened.storage.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		if !ok {
			return ErrUnsupported
		}
		connection.RegisterCommitHook(hook)
		return nil
	})
}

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
	releaseHeld(t, queue, receiveOne(t, queue).Token)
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
				"SELECT failed_attempts,state_at FROM receipts WHERE state=2").Scan(&failed, &due))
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
		releaseHeld(t, queue, later.Token)
		if attempt+1 == config.Retry.MaxAttempts {
			break
		}
		assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
		require.NoError(t, queue.Close(t.Context()))
		// Making the record due already stands in for the delay.
		// The insert fails if the last recovery kept the older error.
		editStore(t, directory, `INSERT INTO failures SELECT id,x'21' FROM receipts WHERE state=2;
 UPDATE receipts SET state_at=x'0000000000000001' WHERE state=2`)
		reopen()
	}
	assert.Equal(t, RetryCounts{Dead: 1}, queue.Snapshot().Store.Retries)
	require.NoError(t, queue.Close(t.Context()))
}

func TestRetriedRecordRunsAgainUnderALowerMaximum(t *testing.T) {
	service := retryConfig(t, 1, 0)
	queue, directory := openTestQueue(t, service)
	submitSequences(t, queue, 1)
	require.True(t, failOne(t, queue, FailRequest{}).Dead)
	require.NoError(t, queue.Close(t.Context()))

	queue, err := Open(t.Context(), directory, v2Config(t, Synchronized))
	require.NoError(t, err)
	result, err := queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	require.NoError(t, queue.Close(t.Context()))

	queue, err = Open(t.Context(), directory, service)
	require.NoError(t, err)
	record, err := queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	require.Equal(t, RecordReady, record.State)
	retried := receiveOne(t, queue)
	assert.Equal(t, []Count{2, 1}, []Count{retried.Attempt, retried.MaxAttempts})
	failed, err := queue.Fail(t.Context(), FailRequest{Token: retried.Token, Err: errWork})
	require.NoError(t, err)
	assert.Equal(t, FailResult{Decision: Applied, Attempt: 2, Dead: true}, failed)
	require.NoError(t, queue.Close(t.Context()))
}

func TestToolWithALowerMaximumKeepsRecordsOfAService(t *testing.T) {
	service := retryConfig(t, 3, time.Hour)
	queue, directory := openTestQueue(t, service)
	submitSequences(t, queue, 1)
	failOne(t, queue, FailRequest{})
	want, err := queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))

	queue, err = Open(t.Context(), directory, retryConfig(t, 1, 0))
	require.NoError(t, err)
	want.MaxAttempts = 1
	checkRecord(t, queue, want)
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))

	queue, err = Open(t.Context(), directory, service)
	require.NoError(t, err)
	assert.False(t, failOne(t, queue, FailRequest{}).Dead)
	require.NoError(t, queue.Close(t.Context()))
}

func TestRecoveryAppliesTheMaximum(t *testing.T) {
	for _, test := range []struct {
		name            string
		record, session Count
		want            RetryCounts
	}{
		{"record", 1, 0, RetryCounts{Dead: 1}},
		{"lowered session", 0, 1, RetryCounts{Dead: 1}},
		{"record over session", 9, 1, RetryCounts{Scheduled: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := v2Config(t, Synchronized)
			queue, directory := openTestQueue(t, config)
			_, err := queue.SubmitBatch(t.Context(), []Entry{{MaxAttempts: test.record}})
			require.NoError(t, err)
			receiveOne(t, queue)
			require.NoError(t, queue.Close(t.Context()))

			config.Retry.MaxAttempts = test.session
			queue, err = Open(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, test.want, queue.Snapshot().Store.Retries)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

func TestRecoveryCheckpoints(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Runtime.SQLite.CheckpointTrigger = 1
	for _, blocked := range []bool{false, true} {
		t.Run(strconv.FormatBool(blocked), func(t *testing.T) {
			queue, directory := openTestQueue(t, config)
			submitSequences(t, queue, 2*recoveryBatch)
			require.NoError(t, queue.Close(t.Context()))
			editStore(t, directory, "UPDATE receipts SET started=1")
			opened, err := openOffline(t.Context(), directory)
			require.NoError(t, err)
			defer func() { assert.NoError(t, opened.close()) }()
			_, err = opened.storage.conn.ExecContext(t.Context(), "PRAGMA busy_timeout=0")
			require.NoError(t, err)

			if blocked {
				path := filepath.Join(directory, "queue.sqlite3")
				reader, err := connectStore(t.Context(), path, config, false)
				require.NoError(t, err)
				defer func() { assert.NoError(t, reader.close()) }()
				_, err = reader.conn.ExecContext(t.Context(), "BEGIN; SELECT count(*) FROM receipts")
				require.NoError(t, err)
				commits := 0
				require.NoError(t, hookCommits(opened, func() int {
					commits++
					if commits == 2 {
						_, err := reader.conn.ExecContext(t.Context(), "ROLLBACK")
						assert.NoError(t, err)
					}
					return 0
				}))
			}

			require.NoError(t, opened.recoverAttempts(t.Context(), config))
			assert.Equal(t, RetryCounts{Scheduled: 2 * recoveryBatch}, opened.metadata.retries)
			wal, err := opened.offlineWALBytes()
			require.NoError(t, err)
			assert.Equal(t, blocked, wal > 0, "recovery stops trying after a blocked checkpoint")
		})
	}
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
	require.NoError(t, hookCommits(opened, func() int {
		cancel()
		return 0
	}))
	require.ErrorIs(t, opened.recoverAttempts(ctx, config), context.Canceled)
	require.NoError(t, opened.close())
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: recoveryBatch}, inspection.Store.Retries)

	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: total}, queue.Snapshot().Store.Retries)
	require.NoError(t, queue.Close(t.Context()))

	editStore(t, directory, "UPDATE receipts SET state_at=x'0000000000000001'")
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Eventually(t, func() bool {
		return queue.Snapshot().Store.Retries.Scheduled == 0
	}, 10*time.Second, time.Millisecond)
	assert.Equal(t, uint64(3), queue.Snapshot().Outcomes.Commits, "one for each dueBatch")
	require.NoError(t, queue.Close(t.Context()))
	opened, err = openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	var once int
	require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM receipts WHERE failed_attempts=x'00000001'").Scan(&once))
	assert.Equal(t, total, once)
}

func TestFailedStartAndRelease(t *testing.T) {
	failNextCommit := func(opened *validatedStore) error {
		commits := 0
		return hookCommits(opened, func() int {
			commits++
			// The command that installs the hook commits first.
			return commits - 1
		})
	}
	setStarted := func(started int) func(*validatedStore) error {
		return func(opened *validatedStore) error {
			_, err := opened.storage.conn.ExecContext(context.Background(),
				"UPDATE receipts SET started=?", started)
			return err
		}
	}
	for _, test := range []struct {
		name      string
		release   bool
		setup     func(*validatedStore) error
		decision  Decision
		scheduled Count
	}{
		{"start commit", false, failNextCommit, Unknown, 1},
		{"release commit", true, failNextCommit, Unknown, 1},
		{"start changes no row", false, setStarted(1), Unknown, 2},
		{"release changes no row", true, setStarted(0), NotApplied, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := v2Config(t, Synchronized)
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := Open(t.Context(), directory, config)
			require.NoError(t, err)
			submitSequences(t, queue, 2)
			held := receiveOne(t, queue)
			var setupErr error
			_, err = queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
				setupErr = test.setup(queue.opened)
			}))
			require.NoError(t, errors.Join(err, setupErr))

			unknown := uint64(0)
			if test.release {
				var released ReleaseResult
				released, err = queue.Release(t.Context(), held.Token)
				assert.Equal(t, test.decision, released.Decision)
				if test.decision == Unknown {
					unknown = 1
				}
			} else {
				var deliveries []Delivery
				deliveries, err = queue.Receive(t.Context(), 1)
				assert.Nil(t, deliveries)
				assert.ErrorIs(t, err, ErrStopped)
			}
			require.ErrorIs(t, err, ErrStorage)
			assert.ErrorIs(t, queue.Wait(), ErrStorage)
			assert.Equal(t, unknown, queue.Snapshot().Outcomes.UnknownResponses)

			queue, err = Open(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, RetryCounts{Scheduled: test.scheduled}, queue.Snapshot().Store.Retries)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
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
			go func() { released <- errorOf(queue.Release(t.Context(), held.Token)) }()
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
				releaseHeld(t, queue, deliveries[0].Token)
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
	var starts, acks [3]*command
	for index := range starts {
		id := ID{Sequence: uint64(index)}
		runGroup(t, queue, submitCommand(Entry{ID: id}))
		delivery := Delivery{ID: id, Token: encodeToken(queue.opened.metadata.uuid, 1, id, 1)}
		queue.claims[index] = claim{used: true, acquired: true, delivery: delivery}
		starts[index] = &command{kind: startCommand, deliveries: []Delivery{delivery}}
		acks[index] = &command{kind: ackCommand, tokens: []Token{delivery.Token}}
	}
	checkMode := func(want int64) {
		t.Helper()
		settings, err := queue.opened.storage.readSettings(t.Context())
		require.NoError(t, err)
		assert.Equal(t, want, settings.Synchronous)
	}

	assert.ErrorIs(t, runGroup(t, queue, acks[0]).commands[0].err, ErrStaleToken)
	require.NoError(t, runGroup(t, queue, starts[0]).commands[0].err)
	checkMode(synchronousNormal)
	require.NoError(t, runGroup(t, queue, acks[0]).commands[0].err)
	checkMode(synchronousFull)

	runGroup(t, queue, starts[1])
	checkMode(synchronousNormal)
	mixed := runGroup(t, queue, starts[2], acks[1])
	require.NoError(t, errors.Join(mixed.commands[0].err, mixed.commands[1].err))
	checkMode(synchronousFull)
}

func TestCachedStatementsKeepDurability(t *testing.T) {
	storage := groupFixture(t, v2Config(t, Synchronized)).opened.storage
	// The driver reuses statements, and SQLite applies this setting while it compiles one.
	// Like the coordinator's context, this one cannot be canceled, which the driver treats apart.
	ctx := context.WithoutCancel(t.Context())
	for index, durability := range []Durability{
		Synchronized, ProcessCrash, Synchronized, ProcessCrash, Synchronized,
	} {
		require.NoError(t, storage.selectDurability(ctx, durability))
		want := synchronousFull
		if durability == ProcessCrash {
			want = synchronousNormal
		}
		var actual int64
		// The comment makes the text unique, so this read is never a reused statement.
		query := fmt.Sprintf("PRAGMA synchronous /* %d */", index)
		require.NoError(t, storage.conn.QueryRowContext(ctx, query).Scan(&actual))
		assert.Equal(t, want, actual)
	}
}

func TestRetryDelayAndRounding(t *testing.T) {
	assert.InDelta(t, 625*time.Second, defaultRetryDelay(5), float64(63*time.Second))
	assert.Equal(t, time.Duration(math.MaxInt64), defaultRetryDelay(math.MaxUint32))
	now := time.UnixMilli(5).Add(time.Nanosecond)
	assert.Equal(t, time.UnixMilli(6), ceilMillis(now))
	assert.True(t, ceilMillis(now.Add(math.MaxInt64)).After(now))
}
