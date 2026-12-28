//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkRecord(t *testing.T, queue *Queue, want Record) {
	t.Helper()
	record, err := queue.LookupRecord(t.Context(), want.ID)
	require.NoError(t, err)
	if record.State == RecordReady {
		assert.WithinRange(t, record.ReadyAt, time.Now().Add(-time.Minute), time.Now())
		want.ReadyAt = record.ReadyAt
	}
	want.AcceptedAt = record.AcceptedAt
	assert.Equal(t, want, record)
}

func checkOutcomes(t *testing.T, want, got OutcomeStats) {
	t.Helper()
	assert.Equal(t, want.Failures, got.Failures)
	assert.Equal(t, want.Dead, got.Dead)
	assert.Equal(t, want.Expired, got.Expired)
}

// arrangeRecord moves the submitted record 0 to the named state.
func arrangeRecord(t *testing.T, queue *Queue, name string) {
	t.Helper()
	var err error
	switch name {
	case "dead", "scheduled":
		failOne(t, queue, FailRequest{Final: name == "dead"})
	case "expired":
		failOne(t, queue, FailRequest{Final: true})
		waitExpired(t, queue, 1)
	case "dropped":
		failOne(t, queue, FailRequest{Final: true})
		_, err = queue.Drop(t.Context(), ID{})
	case "retried":
		failOne(t, queue, FailRequest{})
		_, err = queue.RetryNow(t.Context(), ID{})
	case "claimed", "canceled":
		receiveOne(t, queue)
		if name == "canceled" {
			_, err = queue.Cancel(t.Context(), ID{})
		}
	case "acknowledged", "retired":
		_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
	}
	require.NoError(t, err)
	if name == "retired" {
		_, err = queue.RetireThrough(t.Context(), [16]byte{}, 0)
		require.NoError(t, err)
	}
}

//nolint:revive // It has the parameters of a method expression.
func cancelRecord(queue *Queue, ctx context.Context, id ID) (CommitResult, error) {
	result, err := queue.Cancel(ctx, id)
	return CommitResult{Decision: result.Decision}, err
}

func TestRetryNowDropAndCancelByState(t *testing.T) {
	type outcome struct {
		err   error
		state RecordState // RecordUnknown means that LookupRecord finds nothing.
		kind  StatusKind
	}
	for _, test := range []struct {
		name        string
		id          ID
		retry, drop outcome
	}{
		{"dead", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"scheduled", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"delayed", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"ready", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"retried", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"claimed", ID{}, outcome{nil, RecordReady, StatusPending},
			outcome{ErrConflict, RecordReady, StatusPending}},
		{"canceled", ID{}, outcome{ErrConflict, RecordReady, StatusPending},
			outcome{ErrConflict, RecordReady, StatusPending}},
		{"dropped", ID{}, outcome{ErrConflict, RecordUnknown, StatusDropped},
			outcome{nil, RecordUnknown, StatusDropped}},
		{"expired", ID{}, outcome{ErrConflict, RecordUnknown, StatusExpired},
			outcome{nil, RecordUnknown, StatusExpired}},
		{"acknowledged", ID{}, outcome{ErrConflict, RecordUnknown, StatusAcknowledged},
			outcome{ErrConflict, RecordUnknown, StatusAcknowledged}},
		{"retired", ID{}, outcome{ErrRetired, RecordUnknown, StatusRetired},
			outcome{ErrRetired, RecordUnknown, StatusRetired}},
		{"absent", ID{Sequence: 9}, outcome{ErrNotFound, RecordUnknown, StatusAbsent},
			outcome{ErrNotFound, RecordUnknown, StatusAbsent}},
	} {
		held := test.name == "claimed" || test.name == "canceled"
		cancel := test.drop
		if held {
			cancel = outcome{nil, RecordReady, StatusPending}
		}
		for command, want := range map[string]outcome{
			"retry": test.retry, "drop": test.drop, "cancel": cancel,
		} {
			t.Run(test.name+"/"+command, func(t *testing.T) {
				config := retryConfig(t, 0, time.Hour)
				if test.name == "expired" {
					config.Retry.DeadRetention = time.Millisecond
					config.Runtime.SQLite.CheckpointInterval = time.Millisecond
				}
				queue, directory := openTestQueue(t, config)
				entry := Entry{Payload: []byte("work")}
				if test.name == "delayed" {
					entry.RunAt = time.Now().Add(time.Hour)
				}
				_, err := queue.SubmitBatch(t.Context(), []Entry{entry})
				require.NoError(t, err)
				arrangeRecord(t, queue, test.name)

				change := map[string]func(*Queue, context.Context, ID) (CommitResult, error){
					"retry": (*Queue).RetryNow, "drop": (*Queue).Drop, "cancel": cancelRecord,
				}[command]
				result, err := change(queue, t.Context(), test.id)
				decision := Applied
				if want.err != nil {
					decision = NotApplied
				}
				assert.ErrorIs(t, err, want.err)
				assert.Equal(t, decision, result.Decision)
				record, err := queue.LookupRecord(t.Context(), test.id)
				if want.state == RecordUnknown {
					assert.ErrorIs(t, err, ErrNotFound)
				} else {
					assert.Equal(t, Count(25), record.MaxAttempts, "attempts remain, so none is added")
				}
				assert.Equal(t, want.state, record.State)
				canceled := test.name == "canceled" || (held && command == "cancel")
				assert.Equal(t, canceled, record.Canceled)
				statuses, err := queue.Lookup(t.Context(), []ID{test.id})
				require.NoError(t, err)
				assert.Equal(t, want.kind, statuses[0].Kind)

				// Inspect counts the records again, so the counts in memory must match it.
				queue.StopDelivery()
				require.NoError(t, queue.Close(t.Context()))
				inspection, err := Inspect(t.Context(), directory, nil)
				require.NoError(t, err)
				assert.Equal(t, inspection.Store.Retries, queue.Snapshot().Store.Retries)
				assert.Equal(t, inspection.Store.Counts, queue.Snapshot().Store.Counts)
				assert.Equal(t, inspection.Store.Scheduled, queue.Snapshot().Store.Scheduled)
			})
		}
	}
}

func TestUsedUpRecordGetsOneMoreAttempt(t *testing.T) {
	config := retryConfig(t, 2, time.Hour)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 1)
	checkRecord(t, queue, Record{State: RecordReady, MaxAttempts: 2})

	before := time.Now().Truncate(time.Millisecond)
	first := failOne(t, queue, FailRequest{})
	record, err := queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	assert.WithinRange(t, record.FailedAt, before, time.Now())
	want := Record{State: RecordScheduled, FailedAttempts: 1, MaxAttempts: 2,
		FailedAt: record.FailedAt, DueAt: first.RetryAt, LastError: errWork.Error(),
		AcceptedAt: record.AcceptedAt}
	assert.Equal(t, want, record)
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	want.State, want.DueAt = RecordReady, time.Time{}
	checkRecord(t, queue, want)
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	record, err = queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	assert.WithinRange(t, record.DeadAt, record.FailedAt, record.FailedAt.Add(time.Millisecond))
	want = Record{State: RecordDead, FailedAttempts: 2, MaxAttempts: 2,
		FailedAt: record.FailedAt, DeadAt: record.DeadAt, LastError: errWork.Error(),
		AcceptedAt: want.AcceptedAt}
	assert.Equal(t, want, record)
	checkOutcomes(t, OutcomeStats{Failures: 2, Dead: 1}, queue.Snapshot().Outcomes)

	queue.StopAdmission()
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	want.State, want.DeadAt = RecordReady, time.Time{}
	checkRecord(t, queue, want)
	retried := receiveOne(t, queue)
	assert.Equal(t, []Count{3, 2}, []Count{retried.Attempt, retried.MaxAttempts})
	require.NoError(t, queue.Close(t.Context()))

	before = time.Now().Truncate(time.Millisecond)
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	record, err = queue.LookupRecord(t.Context(), ID{})
	require.NoError(t, err)
	assert.WithinRange(t, record.FailedAt, before, time.Now())
	want = Record{State: RecordDead, FailedAttempts: 3, MaxAttempts: 2,
		FailedAt: record.FailedAt, DeadAt: record.DeadAt, LastError: "attempt interrupted",
		AcceptedAt: want.AcceptedAt}
	assert.Equal(t, want, record)
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	checkOutcomes(t, OutcomeStats{Failures: 1, Dead: 1}, queue.Snapshot().Outcomes)
	assert.Equal(t, RecoveryStats{Dead: 1}, queue.Snapshot().Recovered)
	require.NoError(t, queue.Close(t.Context()))

	editStore(t, directory, "UPDATE receipts SET failed_attempts=x'ffffffff'")
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	result, err := queue.RetryNow(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrCapacity)
	assert.Equal(t, NotApplied, result.Decision)
	require.NoError(t, queue.Close(t.Context()))
}

func TestDrainWaitsForHandedOffRetryNowAndDrop(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*Queue, context.Context, ID) (CommitResult, error)
		next   Delivery
	}{
		{"RetryNow", (*Queue).RetryNow, Delivery{Attempt: 2}},
		{"Drop", (*Queue).Drop, Delivery{ID: ID{Sequence: 1}, Attempt: 1}},
		{"Cancel", cancelRecord, Delivery{ID: ID{Sequence: 1}, Attempt: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
			submitEntries(t, queue, keyed(0, "a"), keyed(1, "a"))
			failOne(t, queue, FailRequest{Final: true})
			queue.StopAdmission()
			entered, resume := make(chan struct{}), make(chan struct{})
			gate, err := queue.reserve(t.Context(), &queue.ordinary, fixedCharge, false)
			require.NoError(t, err)
			gate.observer = executionGate{entered: entered, release: resume}
			require.NoError(t, queue.handoff(t.Context(), gate))
			<-entered
			queue.mu.Lock()
			target := queue.lastSequence + 1
			queue.mu.Unlock()
			changed := make(chan error, 1)
			go func() { changed <- errorOf(test.change(queue, t.Context(), ID{})) }()
			waitForHandoff(t, queue, target)
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			_, err = queue.Receive(ctx, 1)
			assert.ErrorIs(t, err, context.DeadlineExceeded, "not ErrDrained")

			close(resume)
			_, _, err = queue.await(t.Context(), &queue.ordinary, gate)
			require.NoError(t, err)
			require.NoError(t, <-changed)
			next := receiveOne(t, queue)
			assert.Equal(t, test.next, Delivery{ID: next.ID, Attempt: next.Attempt})
		})
	}
}

// TestDrainBesideNewCommands is for the race detector.
func TestDrainBesideNewCommands(t *testing.T) {
	queue, _ := openTestQueue(t, largeConfig(t, ProcessCrash))
	queue.StopAdmission()
	var callers sync.WaitGroup
	for range 4 {
		callers.Go(func() {
			for range 500 {
				_, err := queue.RetryNow(t.Context(), ID{})
				assert.ErrorIs(t, err, ErrNotFound)
			}
		})
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		callers.Wait()
	}()
	for {
		select {
		case <-finished:
			return
		default:
			_, _ = queue.Receive(t.Context(), 1)
		}
	}
}

func TestRetryNowKeepsRecordMaximum(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 1, time.Hour))
	_, err := queue.SubmitBatch(t.Context(), []Entry{{MaxAttempts: 3}})
	require.NoError(t, err)
	// Attempts remain after the first two failures. The third uses the record up.
	for failed := Count(1); failed <= 3; failed++ {
		assert.Equal(t, failed == 3, failOne(t, queue, FailRequest{}).Dead)
		_, err := queue.RetryNow(t.Context(), ID{})
		require.NoError(t, err)
		record, err := queue.LookupRecord(t.Context(), ID{})
		require.NoError(t, err)
		assert.Equal(t, RecordReady, record.State)
		assert.Equal(t, []Count{failed, 3}, []Count{record.FailedAttempts, record.MaxAttempts})
	}
}

func TestFailedReadStopsSession(t *testing.T) {
	faults := map[string]string{
		"query": "DROP TABLE failures",
		// SQLite starts a query of this view and then fails on its first row.
		"row": "DROP TABLE failures; CREATE VIEW failures AS SELECT id," +
			"abs(-9223372036854775807-1) AS error FROM receipts",
	}
	reads := map[string]func(*Queue) error{
		"lookup": func(queue *Queue) error {
			_, err := queue.LookupRecord(t.Context(), ID{})
			return err
		},
		"explain": func(queue *Queue) error {
			_, err := queue.Explain(t.Context(), ID{})
			return err
		},
		"list": func(queue *Queue) error {
			_, err := queue.ListRecords(t.Context(), RecordQuery{List: ListDead})
			return err
		},
	}
	for name, read := range reads {
		for fault, statement := range faults {
			t.Run(name+"/"+fault, func(t *testing.T) {
				directory := filepath.Join(t.TempDir(), "queue")
				queue, err := Open(t.Context(), directory, retryConfig(t, 1, 0))
				require.NoError(t, err)
				submitSequences(t, queue, 1)
				failOne(t, queue, FailRequest{})
				var setupErr error
				_, err = queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
					_, setupErr = queue.opened.storage.conn.ExecContext(t.Context(), statement)
				}))
				require.NoError(t, errors.Join(err, setupErr))

				assert.ErrorIs(t, read(queue), ErrStorage)
				assert.ErrorIs(t, queue.Close(t.Context()), ErrStorage)
			})
		}
	}
}

func TestFailedRollbackAfterHarmlessErrorStopsSession(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(t.Context(), directory, retryConfig(t, 0, 0))
	require.NoError(t, err)
	var setupErr error
	_, err = queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
		setupErr = queue.opened.storage.conn.Raw(func(raw any) error {
			raw.(*sqlite3.SQLiteConn).RegisterAuthorizer(func(action int, name, _, _ string) int {
				if action == sqlite3.SQLITE_TRANSACTION && name == "ROLLBACK" {
					return sqlite3.SQLITE_DENY
				}
				return sqlite3.SQLITE_OK
			})
			return nil
		})
	}))
	require.NoError(t, errors.Join(err, setupErr))

	_, err = queue.LookupRecord(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrStorage)
	assert.NotErrorIs(t, err, ErrNotFound)
	assert.ErrorContains(t, err, "is not pending", "the cause stays in the text")
	_, err = queue.SubmitBatch(t.Context(), []Entry{{}})
	assert.ErrorIs(t, err, ErrStopped)
	assert.ErrorIs(t, queue.Close(t.Context()), ErrStorage)
}

func TestDropBeforeDueTimeStrandsNothing(t *testing.T) {
	queue := groupFixture(t, largeConfig(t, Synchronized))
	runGroup(t, queue, submitCommand(Entry{}, Entry{ID: ID{Sequence: 1}}))
	var tokens [2]Token
	for index := range tokens {
		id := ID{Sequence: uint64(index)}
		tokens[index] = encodeToken(queue.opened.metadata.uuid, 1, id, uint64(index+1))
		queue.claims[index] = claim{used: true, acquired: true, delivery: Delivery{
			ID: id, Token: tokens[index], Attempt: 1, MaxAttempts: 2,
		}}
	}
	startClaims(t, queue)
	next := &failure{text: []byte{}, delay: time.Hour}
	runGroup(t, queue,
		&command{kind: failCommand, token: tokens[0], failure: &failure{text: []byte{}}},
		&command{kind: failCommand, token: tokens[1], failure: next},
		&command{kind: dropCommand},
	)
	require.True(t, queue.nextDue.Before(next.result.RetryAt), "the dropped record's due time")

	// The coordinator calls this when the dropped record would have been due.
	require.NoError(t, queue.moveDueRecords(t.Context()))
	assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
	// An earlier time would repeat the move at once, and a later or zero one would delay the record.
	assert.Equal(t, next.result.RetryAt, queue.nextDue)
}
