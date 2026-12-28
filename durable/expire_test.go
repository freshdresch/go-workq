//go:build linux || darwin

package durable

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const day = 24 * time.Hour

// setDeadAge changes the dead records from the ID on.
func setDeadAge(t *testing.T, directory string, from ID, age time.Duration) {
	t.Helper()
	editStore(t, directory, fmt.Sprintf(
		"UPDATE receipts SET state_at=x'%x' WHERE state=3 AND id>=x'%x'",
		storedMillis(time.Now().Add(-age)), encodeID(from)))
}

// passMaintenanceTurn returns after expiry has had a turn, if the session allows one.
func passMaintenanceTurn(t *testing.T, queue *Queue) {
	t.Helper()
	for range queue.config.Runtime.maintenance.maxCommandTurns + 1 {
		_, err := queue.Lookup(t.Context(), nil)
		require.NoError(t, err)
	}
}

func waitExpired(t *testing.T, queue *Queue, want uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return queue.Snapshot().Outcomes.Expired == want
	}, 10*time.Second, time.Millisecond)
}

func TestDeadRecordExpiresAfterItsPeriod(t *testing.T) {
	const period = 50 * time.Millisecond
	config := retryConfig(t, 0, time.Hour)
	config.Retry.DeadRetention = period
	config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
	queue, directory := openTestQueue(t, config)
	entry := Entry{Payload: []byte("work")}
	_, err := queue.SubmitBatch(t.Context(), []Entry{entry})
	require.NoError(t, err)
	token := receiveOne(t, queue).Token
	queue.StopDelivery()
	died := time.Now()
	_, err = queue.Fail(t.Context(), FailRequest{Token: token, Err: errWork, Final: true})
	require.NoError(t, err)
	queue.StopAdmission()
	waitExpired(t, queue, 1)
	assert.GreaterOrEqual(t, time.Since(died), period)

	want := StoreCounts{Receipts: 1, Producers: 1}
	assert.Equal(t, want, queue.Snapshot().Store.Counts)
	assert.Equal(t, RetryCounts{}, queue.Snapshot().Store.Retries)
	checkOutcomes(t, OutcomeStats{Failures: 1, Dead: 1, Expired: 1}, queue.Snapshot().Outcomes)
	_, err = queue.LookupRecord(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrNotFound)
	_, err = queue.RetryNow(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrConflict)
	require.NoError(t, queue.Close(t.Context()))

	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	result, err := queue.SubmitBatch(t.Context(), []Entry{entry})
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	entry.Payload = []byte("other")
	_, err = queue.SubmitBatch(t.Context(), []Entry{entry})
	assert.ErrorIs(t, err, ErrConflict)
	assert.Equal(t, want, queue.Snapshot().Store.Counts, "a repeated submission changes nothing")
	statuses, err := queue.Lookup(t.Context(), []ID{{}})
	require.NoError(t, err)
	assert.Equal(t, StatusExpired, statuses[0].Kind)
	require.NoError(t, queue.Close(t.Context()))
}

func TestDeadRetentionAppliesOnReopen(t *testing.T) {
	config := largeConfig(t, Synchronized)
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	require.NoError(t, queue.Close(t.Context()))
	editStore(t, directory, makeDead)
	for _, test := range []struct {
		age, retention time.Duration
		expired        uint64
	}{
		{6 * day, 0, 0},
		{8 * day, -1, 0},
		{8 * day, 9 * day, 0},
		{8 * day, math.MaxInt64, 0},
		{8 * day, 7 * day, 1},
	} {
		setDeadAge(t, directory, ID{}, test.age)
		younger := ID{Sequence: 1}
		setDeadAge(t, directory, younger, 6*day)
		config.Retry.DeadRetention = test.retention
		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		passMaintenanceTurn(t, queue)
		assert.Equal(t, test.expired, queue.Snapshot().Outcomes.Expired, "%+v", test)
		statuses, err := queue.Lookup(t.Context(), []ID{younger})
		require.NoError(t, err)
		assert.Equal(t, StatusDead, statuses[0].Kind)
		require.NoError(t, queue.Close(t.Context()))
	}
}

func TestExpiryBatches(t *testing.T) {
	config := largeConfig(t, Synchronized)
	largest := config.Policy.MaxPayload
	batches := &config.Runtime.Batches
	batches.SubmitItems, batches.SubmitEncoded = 1, 88+largest+config.Policy.MaxCodec
	config.Runtime.Group.Encoded = batches.SubmitEncoded
	for _, test := range []struct {
		name           string
		payload        Bytes
		total, commits uint64
	}{
		{"records", 0, 257, 2},
		// Three of the largest payloads reach Group.Encoded.
		{"payload", largest, 7, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue, directory := openTestQueue(t, config)
			for sequence := range test.total {
				_, err := queue.SubmitBatch(t.Context(), []Entry{{
					ID: ID{Sequence: sequence}, Payload: make([]byte, test.payload),
				}})
				require.NoError(t, err)
			}
			require.NoError(t, queue.Close(t.Context()))
			editStore(t, directory, makeDead)
			setDeadAge(t, directory, ID{}, 8*day)

			queue, err := Open(t.Context(), directory, config)
			require.NoError(t, err)
			waitExpired(t, queue, test.total)
			assert.Equal(t, test.commits, queue.Snapshot().Outcomes.Commits)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

type outcomeRecorder struct {
	queue *Queue
	seen  *OutcomeStats
}

func (r outcomeRecorder) BeforeExecute() { *r.seen = r.queue.Snapshot().Outcomes }

func hookQueueCommits(t *testing.T, queue *Queue, hook func()) {
	t.Helper()
	var setupErr error
	_, err := queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
		setupErr = hookCommits(queue.opened, func() int {
			hook()
			return 0
		})
	}))
	require.NoError(t, errors.Join(err, setupErr))
}

// outlastRetention lets a record that just died pass a DeadRetention of 1 millisecond.
func outlastRetention() { time.Sleep(2 * time.Millisecond) }

func TestCloseLeavesExpiredRecords(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Retry.DeadRetention = time.Millisecond
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 1)
	request := FailRequest{Token: receiveOne(t, queue).Token, Err: errWork, Final: true}
	commits := 0
	hookQueueCommits(t, queue, func() {
		commits++
		if commits == 1 {
			return // The command that installs the hook commits first.
		}
		outlastRetention()
		queue.mu.Lock()
		defer queue.mu.Unlock()
		queue.cutoffLocked() // Close starts with this.
	})
	_, err := queue.Fail(t.Context(), request)
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	assert.Equal(t, RetryCounts{Dead: 1}, queue.Snapshot().Store.Retries)
}

func TestExpiryAndCleanupShareATurnBetweenCommands(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Retry.DeadRetention = time.Millisecond
	config.Runtime.maintenance.maxCommandTurns = 2
	queue, _ := openTestQueue(t, config)
	hookQueueCommits(t, queue, outlastRetention)
	submitSequences(t, queue, 1)
	token := receiveOne(t, queue).Token
	other := Entry{ID: ID{Producer: [16]byte{1}}}
	_, err := queue.SubmitBatch(t.Context(), []Entry{other})
	require.NoError(t, err)
	_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
	require.NoError(t, err)

	// The coordinator finds all of these commands waiting, so it is never idle between them.
	entered, resume := make(chan struct{}), make(chan struct{})
	var seen OutcomeStats
	var last *command
	for _, waiting := range []command{
		{observer: executionGate{entered: entered, release: resume}},
		{kind: failCommand, token: token, failure: &failure{text: []byte{}, final: true}},
		{kind: retireCommand, retirement: other.ID},
		{observer: outcomeRecorder{queue: queue, seen: &seen}},
	} {
		last, err = queue.reserve(t.Context(), &queue.ordinary, fixedCharge, false)
		require.NoError(t, err)
		last.kind, last.token, last.failure = waiting.kind, waiting.token, waiting.failure
		last.retirement, last.observer = waiting.retirement, waiting.observer
		require.NoError(t, queue.handoff(t.Context(), last))
	}
	<-entered
	close(resume)
	_, _, err = queue.await(t.Context(), &queue.ordinary, last)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), seen.Expired)
	assert.Equal(t, uint64(1), seen.CleanupTurns)
}

func TestCommandsRunBetweenExpiryBatches(t *testing.T) {
	const total = 513 // Two full batches and one more record.
	config := largeConfig(t, Synchronized)
	config.PauseRetention = true
	config.Runtime.maintenance.maxCommandTurns = 1
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, total)
	require.NoError(t, queue.Close(t.Context()))
	editStore(t, directory, makeDead)
	setDeadAge(t, directory, ID{}, 8*day)

	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	entered, resume := make(chan struct{}), make(chan struct{})
	var first, second OutcomeStats
	var last *command
	for _, observer := range []commandObserver{
		executionGate{entered: entered, release: resume},
		outcomeRecorder{queue: queue, seen: &first},
		outcomeRecorder{queue: queue, seen: &second},
	} {
		last, err = queue.reserve(t.Context(), &queue.ordinary, fixedCharge, false)
		require.NoError(t, err)
		last.observer = observer
		require.NoError(t, queue.handoff(t.Context(), last))
	}
	<-entered
	// The coordinator is paused, so the whole backlog becomes due with commands waiting.
	queue.config.PauseRetention = false
	close(resume)
	_, _, err = queue.await(t.Context(), &queue.ordinary, last)
	require.NoError(t, err)
	assert.Equal(t, []uint64{256, 512}, []uint64{first.Expired, second.Expired})
	require.NoError(t, queue.Close(t.Context()))
}

func TestMaintenanceKeepsExpiredRecords(t *testing.T) {
	directory, config := failedRecordFixture(t, makeDead)
	setDeadAge(t, directory, ID{}, 8*day)
	// Open always leaves a larger WAL than this.
	config.Runtime.SQLite.CheckpointTrigger, config.Runtime.SQLite.WALRefusal = 1, 2
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	passMaintenanceTurn(t, queue)
	assert.Equal(t, StateMaintenanceRequired, queue.Snapshot().State)
	assert.Equal(t, RetryCounts{Dead: 1}, queue.Snapshot().Store.Retries)
	require.ErrorIs(t, queue.Close(t.Context()), ErrMaintenanceRequired)
}

func TestRetryNowBeforeExpiryStrandsNothing(t *testing.T) {
	queue := groupFixture(t, largeConfig(t, Synchronized))
	runGroup(t, queue, submitCommand(Entry{}, Entry{ID: ID{Sequence: 1}}))
	var reports [2]*failure
	for index := range reports {
		id := ID{Sequence: uint64(index)}
		token := encodeToken(queue.opened.metadata.uuid, 1, id, uint64(index+1))
		queue.claims[0] = claim{used: true, acquired: true, delivery: Delivery{
			ID: id, Token: token, Attempt: 1, MaxAttempts: 2,
		}}
		startClaims(t, queue)
		reports[index] = &failure{text: []byte{}, final: true}
		runGroup(t, queue, &command{kind: failCommand, token: token, failure: reports[index]})
		time.Sleep(2 * time.Millisecond) // The store keeps whole milliseconds.
	}
	runGroup(t, queue, &command{kind: retryNowCommand})
	require.Equal(t, reports[0].deadAt, queue.oldestDead)

	// The coordinator calls this when the retried record would have expired.
	commits, changed := queue.Snapshot().Outcomes.Commits, queue.changed
	require.NoError(t, queue.expireDeadRecords(t.Context()))
	assert.NotEqual(t, changed, queue.changed, "a drain that waited for the expiry looks again")
	assert.Equal(t, commits, queue.Snapshot().Outcomes.Commits)
	// An earlier time would repeat this at once, and a later or zero one would keep the record.
	assert.Equal(t, reports[1].deadAt, queue.oldestDead)
}
