//go:build linux

package durable

import (
	"context"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkAttempts(t *testing.T, queue *Queue, want AttemptRecord) {
	t.Helper()
	record, err := queue.LookupAttempts(t.Context(), want.ID)
	require.NoError(t, err)
	assert.Equal(t, want, record)
}

func checkOutcomes(t *testing.T, want, got OutcomeStats) {
	t.Helper()
	assert.Equal(t, want.Failures, got.Failures)
	assert.Equal(t, want.Interrupted, got.Interrupted)
	assert.Equal(t, want.Dead, got.Dead)
}

// arrangeRecord moves the submitted record 0 to the named state.
func arrangeRecord(t *testing.T, queue *Queue, name string) {
	t.Helper()
	var err error
	switch name {
	case "dead", "scheduled":
		failOne(t, queue, FailRequest{Final: name == "dead"})
	case "dropped":
		failOne(t, queue, FailRequest{Final: true})
		_, err = queue.Drop(t.Context(), ID{})
	case "claimed":
		receiveOne(t, queue)
	case "acknowledged", "retired":
		_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
	}
	require.NoError(t, err)
	if name == "retired" {
		_, err = queue.RetireThrough(t.Context(), [16]byte{}, 0)
		require.NoError(t, err)
	}
}

func TestRetryNowAndDropByState(t *testing.T) {
	type outcome struct {
		err   error
		state RecordState // RecordUnknown means that LookupAttempts finds nothing.
		kind  StatusKind
	}
	for _, test := range []struct {
		name        string
		id          ID
		retry, drop outcome
	}{
		{"dead", ID{}, outcome{nil, RecordReady, Pending}, outcome{nil, RecordUnknown, Dropped}},
		{"scheduled", ID{}, outcome{nil, RecordReady, Pending},
			outcome{nil, RecordUnknown, Dropped}},
		{"ready", ID{}, outcome{nil, RecordReady, Pending},
			outcome{ErrConflict, RecordReady, Pending}},
		{"claimed", ID{}, outcome{nil, RecordReady, Pending},
			outcome{ErrConflict, RecordReady, Pending}},
		{"dropped", ID{}, outcome{ErrConflict, RecordUnknown, Dropped},
			outcome{nil, RecordUnknown, Dropped}},
		{"acknowledged", ID{}, outcome{ErrConflict, RecordUnknown, Acknowledged},
			outcome{ErrConflict, RecordUnknown, Acknowledged}},
		{"retired", ID{}, outcome{ErrRetired, RecordUnknown, Retired},
			outcome{ErrRetired, RecordUnknown, Retired}},
		{"absent", ID{Sequence: 9}, outcome{ErrNotFound, RecordUnknown, Absent},
			outcome{ErrNotFound, RecordUnknown, Absent}},
	} {
		for command, want := range map[string]outcome{"retry": test.retry, "drop": test.drop} {
			t.Run(test.name+"/"+command, func(t *testing.T) {
				queue, directory := openTestQueue(t, retryConfig(t, 0, time.Hour))
				_, err := queue.SubmitBatch(t.Context(), []Entry{{Payload: []byte("work")}})
				require.NoError(t, err)
				arrangeRecord(t, queue, test.name)

				change := queue.RetryNow
				if command == "drop" {
					change = queue.Drop
				}
				result, err := change(t.Context(), test.id)
				decision := Applied
				if want.err != nil {
					decision = NotApplied
				}
				assert.ErrorIs(t, err, want.err)
				assert.Equal(t, decision, result.Decision)
				record, err := queue.LookupAttempts(t.Context(), test.id)
				if want.state == RecordUnknown {
					assert.ErrorIs(t, err, ErrNotFound)
				} else {
					assert.Equal(t, Count(25), record.MaxAttempts, "attempts remain, so none is added")
				}
				assert.Equal(t, want.state, record.State)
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
			})
		}
	}
}

func TestUsedUpRecordGetsOneMoreAttempt(t *testing.T) {
	config := retryConfig(t, 2, time.Hour)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 1)
	want := AttemptRecord{State: RecordReady, MaxAttempts: 2}
	checkAttempts(t, queue, want)

	before := time.Now().Truncate(time.Millisecond)
	first := failOne(t, queue, FailRequest{})
	record, err := queue.LookupAttempts(t.Context(), ID{})
	require.NoError(t, err)
	assert.WithinRange(t, record.FailedAt, before, time.Now())
	want = AttemptRecord{State: RecordScheduled, FailedAttempts: 1, MaxAttempts: 2,
		FailedAt: record.FailedAt, RetryAt: first.RetryAt, LastError: errWork.Error()}
	assert.Equal(t, want, record)
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	want.State, want.RetryAt = RecordReady, time.Time{}
	checkAttempts(t, queue, want)
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	record, err = queue.LookupAttempts(t.Context(), ID{})
	require.NoError(t, err)
	want = AttemptRecord{State: RecordDead, FailedAttempts: 2, MaxAttempts: 2,
		FailedAt: record.FailedAt, LastError: errWork.Error()}
	assert.Equal(t, want, record)
	checkOutcomes(t, OutcomeStats{Failures: 2, Dead: 1}, queue.Snapshot().Outcomes)

	queue.StopAdmission()
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	want.State, want.MaxAttempts = RecordReady, 3
	checkAttempts(t, queue, want)
	retried := receiveOne(t, queue)
	assert.Equal(t, []Count{3, 3}, []Count{retried.Attempt, retried.MaxAttempts})
	require.NoError(t, queue.Close(t.Context()))

	before = time.Now().Truncate(time.Millisecond)
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	record, err = queue.LookupAttempts(t.Context(), ID{})
	require.NoError(t, err)
	assert.WithinRange(t, record.FailedAt, before, time.Now())
	want = AttemptRecord{State: RecordDead, FailedAttempts: 3, MaxAttempts: 3,
		FailedAt: record.FailedAt, LastError: "attempt interrupted"}
	assert.Equal(t, want, record)
	_, err = queue.RetryNow(t.Context(), ID{})
	require.NoError(t, err)
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	checkOutcomes(t, OutcomeStats{Failures: 1, Interrupted: 1, Dead: 2}, queue.Snapshot().Outcomes)
	require.NoError(t, queue.Close(t.Context()))

	editStore(t, directory, "UPDATE receipts SET failed_attempts=x'ffffffff'")
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	result, err := queue.RetryNow(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrCapacity)
	assert.Equal(t, NotApplied, result.Decision)
	require.NoError(t, queue.Close(t.Context()))
}

func TestListFailuresPages(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	// Accepting the records in reverse separates ID order from acceptance order.
	for sequence := uint64(6); sequence > 0; sequence-- {
		_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: sequence}}})
		require.NoError(t, err)
		if sequence < 6 {
			failOne(t, queue, FailRequest{Final: sequence%2 == 1})
			continue
		}
		receiveOne(t, queue)
	}
	queue.mu.Lock()
	_ = queue.enterMaintenanceLocked(WALEnvelopeExceeded)
	queue.mu.Unlock()
	list := func(query FailureQuery) (sequences []uint64) {
		t.Helper()
		records, err := queue.ListFailures(t.Context(), query)
		require.NoError(t, err)
		for _, record := range records {
			assert.Equal(t, query.State, record.State)
			checkAttempts(t, queue, record)
			sequences = append(sequences, record.ID.Sequence)
		}
		return sequences
	}
	assert.Equal(t, []uint64{1, 3}, list(FailureQuery{State: RecordDead, Limit: 2}))
	after := &ID{Sequence: 3}
	assert.Equal(t, []uint64{5}, list(FailureQuery{State: RecordDead, After: after, Limit: 2}))
	assert.Equal(t, []uint64{2, 4}, list(FailureQuery{State: RecordScheduled, Limit: 9}))
	assert.Empty(t, list(FailureQuery{State: RecordScheduled, After: &ID{Sequence: 4}, Limit: 9}))

	tooMany := int((config.Runtime.Ordinary.Retained-256)/2048) + 1
	for _, query := range []FailureQuery{
		{State: RecordDead},
		{State: RecordDead, Limit: -1},
		{State: RecordDead, Limit: tooMany},
		{State: RecordDead, Limit: math.MaxInt},
		{State: RecordReady, Limit: 1},
		{Limit: 1},
	} {
		records, err := queue.ListFailures(t.Context(), query)
		assert.ErrorIs(t, err, ErrInvalidInput, "%+v", query)
		assert.Nil(t, records)
	}
	_, err = queue.RetryNow(t.Context(), ID{Sequence: 1})
	assert.ErrorIs(t, err, ErrMaintenanceRequired)
	require.ErrorIs(t, queue.Close(t.Context()), ErrMaintenanceRequired)
}

func TestDrainWaitsForHandedOffRetryNow(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	submitSequences(t, queue, 1)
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
	retried := make(chan error, 1)
	go func() {
		_, err := queue.RetryNow(t.Context(), ID{})
		retried <- err
	}()
	waitForHandoff(t, queue, target)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = queue.Receive(ctx, 1)
	assert.ErrorIs(t, err, context.DeadlineExceeded, "not ErrDrained")

	close(resume)
	_, _, err = queue.await(t.Context(), &queue.ordinary, gate)
	require.NoError(t, err)
	require.NoError(t, <-retried)
	assert.Equal(t, Count(2), receiveOne(t, queue).Attempt)
}

func TestFailRetryNowAndDropInOneGroup(t *testing.T) {
	queue := groupFixture(t, v2Config(t, Synchronized))
	runGroup(t, queue, submitCommand(Entry{}))
	token := encodeToken(queue.opened.metadata.uuid, 1, ID{}, 1)
	delivery := Delivery{Token: token, Attempt: 1, MaxAttempts: 2}
	queue.claims[0] = claim{used: true, acquired: true, delivery: delivery}
	startClaims(t, queue)
	group := runGroup(t, queue,
		&command{kind: failCommand, token: token, failure: &failure{text: []byte{}}},
		&command{kind: retryNowCommand},
		&command{kind: dropCommand},
		&command{kind: ackCommand, tokens: []Token{token}},
	)
	for index, want := range []error{nil, nil, ErrConflict, ErrStaleToken} {
		assert.ErrorIs(t, group.commands[index].err, want)
	}
	assert.False(t, queue.claims[0].used)
	assert.Equal(t, RetryCounts{}, queue.Snapshot().Store.Retries)
	assert.Equal(t, Count(1), queue.Snapshot().Store.Counts.PendingItems)
}

func TestDropBeforeDueTimeStrandsNothing(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Retry.Policy = policyFunc(func(attempt FailedAttempt) time.Duration {
		return time.Second + time.Duration(attempt.ID.Sequence)*200*time.Millisecond
	})
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	failOne(t, queue, FailRequest{})
	failOne(t, queue, FailRequest{})
	_, err := queue.Drop(t.Context(), ID{})
	require.NoError(t, err)
	before := queue.Snapshot().Outcomes.Commits
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	deliveries, err := queue.Receive(ctx, 1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), deliveries[0].ID.Sequence)
	commits := queue.Snapshot().Outcomes.Commits - before
	assert.Equal(t, uint64(3), commits, "an empty move, a move, and a Start")
}
