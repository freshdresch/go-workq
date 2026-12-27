//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errWork = errors.New("work failed")

type policyFunc func(FailedAttempt) time.Duration

func (f policyFunc) RetryDelay(attempt FailedAttempt) time.Duration { return f(attempt) }

func retryAfter(delay time.Duration) RetryPolicy {
	return policyFunc(func(FailedAttempt) time.Duration { return delay })
}

func retryConfig(t *testing.T, maximum Count, delay time.Duration) Config {
	t.Helper()
	config := v2Config(t, Synchronized)
	config.Retry = RetryConfig{MaxAttempts: maximum, Policy: retryAfter(delay)}
	// Only a due record can then wake an idle coordinator in time.
	config.Runtime.SQLite.CheckpointInterval = time.Hour
	return config
}

func failOne(t *testing.T, queue *Queue, request FailRequest) FailResult {
	t.Helper()
	request.Token, request.Err = receiveOne(t, queue).Token, errWork
	result, err := queue.Fail(t.Context(), request)
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	return result
}

func TestFailedRecordReturnsWhenDueAndDies(t *testing.T) {
	const delay = 50 * time.Millisecond
	queue, _ := openTestQueue(t, retryConfig(t, 2, delay))
	submitSequences(t, queue, 1)
	before := time.Now()
	first := failOne(t, queue, FailRequest{})
	assert.Equal(t, Count(1), first.Attempt)
	assert.False(t, first.Dead)
	assert.WithinRange(t, first.RetryAt, before.Add(delay), time.Now().Add(delay+time.Millisecond))

	retried := receiveOne(t, queue)
	assert.False(t, time.Now().Before(first.RetryAt))
	assert.Equal(t, Count(2), retried.Attempt)
	request := FailRequest{Token: retried.Token, Err: errWork}
	last, err := queue.Fail(t.Context(), request)
	require.NoError(t, err)
	assert.Equal(t, FailResult{Decision: Applied, Attempt: 2, Dead: true}, last)
	again, err := queue.Fail(t.Context(), request)
	assert.ErrorIs(t, err, ErrStaleToken)
	assert.Equal(t, FailResult{Decision: NotApplied}, again)

	_, err = queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: 1}}})
	require.NoError(t, err)
	final := failOne(t, queue, FailRequest{Final: true})
	assert.Equal(t, FailResult{Decision: Applied, Attempt: 1, Dead: true}, final)
	assert.Equal(t, RetryCounts{Dead: 2}, queue.Snapshot().Store.Retries)
}

func TestOnlyDueRecordsBecomeReady(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Retry.Policy = policyFunc(func(attempt FailedAttempt) time.Duration {
		return []time.Duration{50 * time.Millisecond, time.Hour}[attempt.ID.Sequence]
	})
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	near := failOne(t, queue, FailRequest{})
	failOne(t, queue, FailRequest{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	deliveries, err := queue.Receive(ctx, 1)
	require.NoError(t, err)
	assert.False(t, time.Now().Before(near.RetryAt))
	assert.Zero(t, deliveries[0].ID.Sequence)
	assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)

	queue.StopDelivery()
	near, err = queue.Fail(ctx, FailRequest{Token: deliveries[0].Token, Err: errWork})
	require.NoError(t, err)
	time.Sleep(time.Until(near.RetryAt))
	// The second ordered Lookup follows a whole turn of the coordinator after the due time.
	for range 2 {
		_, err := queue.Lookup(ctx, nil)
		require.NoError(t, err)
	}
	assert.Equal(t, RetryCounts{Scheduled: 2}, queue.Snapshot().Store.Retries)
}

func TestFailCanceledAfterHandoffStillApplies(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	submitSequences(t, queue, 1)
	token := receiveOne(t, queue).Token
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
	go func() {
		waitForHandoff(t, queue, target)
		cancel()
	}()
	result, err := queue.Fail(ctx, FailRequest{Token: token, Err: errWork})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, FailResult{Decision: Unknown}, result)

	close(resume)
	require.NoError(t, <-gate)
	_, err = queue.Lookup(t.Context(), nil)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
}

func TestFailRefusals(t *testing.T) {
	queue, _ := openTestQueue(t, testConfig(t))
	_, err := queue.Fail(t.Context(), FailRequest{Err: errWork})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.LookupRecord(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.ListRecords(t.Context(), RecordQuery{List: ListDead})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.ReadPayload(t.Context(), ID{}, 1)
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.Explain(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.RetryNow(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.Drop(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrUnsupported)
	_, err = queue.Snooze(t.Context(), SnoozeRequest{})
	assert.ErrorIs(t, err, ErrUnsupported)
	queue, _ = openTestQueue(t, v2Config(t, Synchronized))
	_, err = queue.Fail(t.Context(), FailRequest{})
	assert.ErrorIs(t, err, ErrInvalidInput)
	_, err = queue.Snooze(t.Context(), SnoozeRequest{Delay: -1})
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestFailAndAckInOneGroup(t *testing.T) {
	for _, test := range []struct {
		name    string
		kinds   [2]commandKind
		retries RetryCounts
	}{
		{"fail first", [2]commandKind{failCommand, ackCommand}, RetryCounts{Scheduled: 1}},
		{"ack first", [2]commandKind{ackCommand, failCommand}, RetryCounts{}},
		{"fail twice", [2]commandKind{failCommand, failCommand}, RetryCounts{Scheduled: 1}},
		{"snooze first", [2]commandKind{snoozeCommand, failCommand}, RetryCounts{}},
		{"snooze second", [2]commandKind{failCommand, snoozeCommand}, RetryCounts{Scheduled: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue := groupFixture(t, v2Config(t, Synchronized))
			runGroup(t, queue, submitCommand(Entry{}))
			token := encodeToken(queue.opened.metadata.uuid, 1, ID{}, 1)
			delivery := Delivery{Token: token, Attempt: 1, MaxAttempts: 2}
			queue.claims[0] = claim{used: true, acquired: true, delivery: delivery}
			startClaims(t, queue)

			var commands []*command
			for _, kind := range test.kinds {
				commands = append(commands, &command{
					kind: kind, token: token, tokens: []Token{token}, failure: &failure{text: []byte{}},
					snooze: &snooze{delay: time.Hour},
				})
			}
			group := runGroup(t, queue, commands...)
			assert.NoError(t, group.commands[0].err)
			assert.ErrorIs(t, group.commands[1].err, ErrStaleToken)
			assert.Equal(t, NotApplied, group.commands[1].result.Decision)
			assert.False(t, queue.claims[0].used)

			storage := queue.opened.storage
			metadata, err := storage.readMetadata(t.Context())
			require.NoError(t, err)
			counts, _, err := storage.validateLogicalState(t.Context(), metadata)
			require.NoError(t, err)
			assert.Equal(t, test.retries, counts.retries)
			assert.Equal(t, test.retries, queue.Snapshot().Store.Retries)
		})
	}
}

func TestFailureSurvivesReopen(t *testing.T) {
	for _, test := range []struct {
		name       string
		retained   Bytes
		text, want string
	}{
		{"empty", 1 << 20, "", ""},
		{"valid UTF-8", 1 << 20, "a" + strings.Repeat("é", 600), "a" + strings.Repeat("é", 449)},
		{"other text", 1 << 20, strings.Repeat("\xff", 1000), strings.Repeat("\xff", maxErrorBytes)},
		{"small budget", 496, strings.Repeat("a", 58), strings.Repeat("a", 56)},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := retryConfig(t, 0, time.Hour)
			config.Runtime.Batches.AckItems = 1
			config.Runtime.Progress.Retained = test.retained
			queue, directory := openTestQueue(t, config)
			submitSequences(t, queue, 1)
			result, err := queue.Fail(t.Context(), FailRequest{
				Token: receiveOne(t, queue).Token, Err: errors.New(test.text),
			})
			require.NoError(t, err)
			require.NoError(t, queue.Close(t.Context()))

			queue, err = Open(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, RetryCounts{Scheduled: 1}, queue.Snapshot().Store.Retries)
			record, err := queue.LookupRecord(t.Context(), ID{})
			require.NoError(t, err)
			assert.Equal(t, test.want, record.LastError)
			require.NoError(t, queue.Close(t.Context()))
			opened, err := openOffline(t.Context(), directory)
			require.NoError(t, err)
			defer func() { assert.NoError(t, opened.close()) }()
			var failed, due, text []byte
			require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
				"SELECT failed_attempts,state_at,error FROM receipts JOIN failures USING(id)").
				Scan(&failed, &due, &text))
			assert.Equal(t, []byte{0, 0, 0, 1}, failed)
			want := storedMillis(result.RetryAt)
			assert.Equal(t, want[:], due)
			assert.Equal(t, test.want, string(text))
		})
	}
}

func TestRetryPolicyRules(t *testing.T) {
	delays := []time.Duration{0, -1}
	var asked []FailedAttempt
	config := retryConfig(t, 2, 0)
	var queue *Queue
	config.Retry.Policy = policyFunc(func(attempt FailedAttempt) time.Duration {
		queue.Snapshot() // This call hangs if Fail holds the mutex.
		asked = append(asked, attempt)
		return delays[len(asked)-1]
	})
	queue, _ = openTestQueue(t, config)
	submitSequences(t, queue, 3)

	_, err := queue.Fail(t.Context(), FailRequest{Err: errWork})
	assert.ErrorIs(t, err, ErrStaleToken)
	failOne(t, queue, FailRequest{Final: true})
	assert.Empty(t, asked)

	// The record that fails is behind the cursor, so the other one is not in its way.
	held := receiveOne(t, queue)
	other := receiveOne(t, queue)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = queue.Fail(canceled, FailRequest{Token: held.Token, Err: errWork})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, asked)
	before := time.Now()
	result, err := queue.Fail(t.Context(), FailRequest{Token: held.Token, Err: errWork})
	require.NoError(t, err)
	assert.WithinRange(t, result.RetryAt, before, time.Now().Add(time.Millisecond))
	assert.True(t, failOne(t, queue, FailRequest{}).Dead)
	before = time.Now()
	result, err = queue.Fail(t.Context(), FailRequest{Token: other.Token, Err: errWork})
	require.NoError(t, err)
	assert.WithinRange(t, result.RetryAt,
		before.Add(900*time.Millisecond), time.Now().Add(1101*time.Millisecond))
	assert.Equal(t, []FailedAttempt{
		{ID: held.ID, Attempt: 1, MaxAttempts: 2, Err: errWork},
		{ID: other.ID, Attempt: 1, MaxAttempts: 2, Err: errWork},
	}, asked)
}

func TestDrainWaitsForScheduledRecords(t *testing.T) {
	config := retryConfig(t, 2, 0)
	config.Retry.Policy = policyFunc(func(attempt FailedAttempt) time.Duration {
		return time.Duration(attempt.ID.Sequence+1) * 20 * time.Millisecond
	})
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	queue.StopAdmission()
	for range 2 {
		failOne(t, queue, FailRequest{})
	}
	first, last := receiveOne(t, queue), receiveOne(t, queue)
	drained := make(chan error, 1)
	go func() {
		_, err := queue.Receive(t.Context(), 1)
		drained <- err
	}()
	for _, retried := range []Delivery{first, last} {
		assert.Empty(t, drained)
		_, err := queue.Fail(t.Context(), FailRequest{Token: retried.Token, Err: errWork})
		require.NoError(t, err)
	}
	assert.ErrorIs(t, <-drained, ErrDrained)
}

func TestFullDatabaseKeepsEveryAttempt(t *testing.T) {
	const total = 256
	config := retryConfig(t, 0, time.Hour)
	config.Policy.DatabaseLimit = 1 << 30
	directory := filepath.Join(t.TempDir(), "queue")
	resize := func(limit Bytes) {
		request := resizeRequest(t, directory)
		request.Next.DatabaseLimit = limit
		_, err := Resize(t.Context(), directory, request)
		require.NoError(t, err)
		config.Policy = request.Next
	}
	fill := func() {
		_, err := Maintain(t.Context(), directory)
		require.NoError(t, err)
		inspection, err := Inspect(t.Context(), directory, nil)
		require.NoError(t, err)
		resize(inspection.Store.DatabaseBytes)
	}
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	submitSequences(t, queue, total)
	require.NoError(t, queue.Close(t.Context()))
	fill()

	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	tokens := receiveCrashTokens(t, queue, total/8)
	for len(tokens) < total {
		tokens = append(tokens, receiveCrashTokens(t, queue, total/8)...)
	}
	stored := 0
	long := errors.New(strings.Repeat("x", maxErrorBytes))
	for _, token := range tokens {
		var result FailResult
		result, err = queue.Fail(t.Context(), FailRequest{Token: token, Err: long})
		if err != nil {
			assert.Equal(t, FailResult{Decision: NotApplied}, result)
			break
		}
		stored++
	}
	require.ErrorIs(t, err, ErrStorage)
	require.ErrorIs(t, queue.Wait(), ErrStorage)

	_, err = Open(t.Context(), directory, config)
	require.ErrorIs(t, err, ErrStorage, "recovery has no room")
	resize(1 << 30)
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, RetryCounts{Scheduled: total}, queue.Snapshot().Store.Retries)
	require.NoError(t, queue.Close(t.Context()))

	editStore(t, directory, "UPDATE receipts SET state_at=x'0000000000000001'")
	fill()
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	require.ErrorIs(t, queue.Wait(), ErrStorage, "due records have no room")
	resize(1 << 30)
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, Count(2), receiveOne(t, queue).Attempt)
	queue.Abort(nil)
	require.ErrorIs(t, queue.Wait(), ErrStopped)

	opened, err := openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	var once, replaced int
	require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
		`SELECT count(*),(SELECT count(*) FROM failures WHERE error=?)
 FROM receipts WHERE failed_attempts=x'00000001'`, []byte(textNotStored)).Scan(&once, &replaced))
	assert.Equal(t, total, once)
	assert.Equal(t, stored, replaced)
}

// attemptOperations maps each transaction to attemptRow before and after its commit.
var attemptOperations = map[string]struct{ before, after string }{
	"start":   {"state=0 failed=0 started=0 errors=0", "state=0 failed=0 started=1 errors=0"},
	"release": {"state=0 failed=0 started=1 errors=0", "state=0 failed=0 started=0 errors=0"},
	"fail":    {"state=0 failed=0 started=1 errors=0", "state=2 failed=1 started=0 errors=1"},
	"snooze":  {"state=0 failed=0 started=1 errors=0", "state=2 failed=0 started=0 errors=0"},
	"due":     {"state=2 failed=1 started=0 errors=1", "state=0 failed=1 started=0 errors=1"},
	"retry":   {"state=2 failed=1 started=0 errors=1", "state=0 failed=1 started=0 errors=1"},
	"drop":    {"state=2 failed=1 started=0 errors=1", "state=4 failed=0 started=0 errors=0"},
	"discard": {"state=0 failed=0 started=0 errors=0", "state=4 failed=0 started=0 errors=0"},
	"expire":  {"state=3 failed=1 started=0 errors=1", "state=5 failed=0 started=0 errors=0"},
	"recover": {"state=0 failed=0 started=1 errors=0", "state=2 failed=1 started=0 errors=0"},

	"cancel":           {"state=0 failed=0 started=1 errors=0", canceledRow},
	"canceled/fail":    {canceledRow, "state=4 failed=0 started=0 errors=0"},
	"canceled/snooze":  {canceledRow, "state=4 failed=0 started=0 errors=0"},
	"canceled/release": {canceledRow, "state=4 failed=0 started=0 errors=0"},
	"canceled/ack":     {canceledRow, "state=1 failed=0 started=0 errors=0"},
	"canceled/recover": {canceledRow, "state=4 failed=0 started=0 errors=0"},
}

const canceledRow = "state=0 failed=0 started=2 errors=0"

func attemptRow(t *testing.T, directory string) string {
	t.Helper()
	opened, err := openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	var row string
	require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
		`SELECT 'state='||state||' failed='||CAST(hex(failed_attempts) AS INTEGER)||
 ' started='||coalesce(started,0)||' errors='||(SELECT count(*) FROM failures)
 FROM receipts`).Scan(&row))
	return row
}

func attemptConfig(t *testing.T, operation string, durability Durability) Config {
	t.Helper()
	config := retryConfig(t, 0, time.Hour)
	config.Durability = durability
	if operation == "due" {
		config.Retry.Policy = retryAfter(time.Millisecond)
	}
	if operation == "expire" {
		config.Retry.DeadRetention = time.Millisecond
	}
	return config
}

func seedAttempt(t *testing.T, directory, operation string, durability Durability) {
	t.Helper()
	queue, err := Open(t.Context(), directory, attemptConfig(t, operation, durability))
	require.NoError(t, err)
	submitSequences(t, queue, 1)
	if strings.HasSuffix(operation, "recover") {
		receiveOne(t, queue)
	}
	if operation == "canceled/recover" {
		_, err := queue.Cancel(t.Context(), ID{})
		require.NoError(t, err)
	}
	require.NoError(t, queue.Close(t.Context()))
}

// runAttempt runs hook inside the COMMIT of the named transaction and returns its error. The
// store stays open until finish.
func runAttempt(
	t *testing.T,
	directory, operation string,
	hook func() int,
) (finish func(), err error) {
	t.Helper()
	if strings.HasSuffix(operation, "recover") {
		opened, err := openOffline(t.Context(), directory)
		require.NoError(t, err)
		require.NoError(t, hookCommits(opened, hook))
		return func() { assert.NoError(t, opened.close()) },
			opened.recoverAttempts(t.Context(), v2Config(t, Synchronized))
	}
	queue, err := Open(t.Context(), directory, attemptConfig(t, operation, Synchronized))
	require.NoError(t, err)
	return func() {
		queue.Abort(nil)
		// Abort or an injected fault supplies the terminal cause.
		_ = queue.Wait()
	}, applyAttempt(t, queue, operation, hook)
}

func applyAttempt(t *testing.T, queue *Queue, operation string, hook func() int) error {
	t.Helper()
	// The command that installs the hook commits first, and each step below commits once.
	target := map[string]int{
		"start": 2, "release": 3, "snooze": 3, "fail": 3, "due": 4, "retry": 4, "drop": 4,
		"expire": 4, "discard": 2, "cancel": 3, "canceled/fail": 4, "canceled/snooze": 4,
		"canceled/release": 4, "canceled/ack": 4,
	}[operation]
	var setupErr error
	_, err := queue.submitBatchObserved(t.Context(), nil, beforeExecute(func() {
		commits := 0
		setupErr = hookCommits(queue.opened, func() int {
			commits++
			if commits == target {
				return hook()
			}
			return 0
		})
	}))
	require.NoError(t, errors.Join(err, setupErr))

	if operation == "discard" {
		_, err := queue.Drop(t.Context(), ID{})
		return err
	}
	deliveries, err := queue.Receive(t.Context(), 1)
	if operation == "start" || err != nil {
		return err
	}
	token := deliveries[0].Token
	ending, canceled := strings.CutPrefix(operation, "canceled/")
	if canceled || operation == "cancel" {
		if _, err := queue.Cancel(t.Context(), ID{}); err != nil || !canceled {
			return err
		}
		operation = ending
	}
	if operation == "ack" {
		_, err := queue.AckBatch(t.Context(), []Token{token})
		return err
	}
	if operation == "release" {
		_, err := queue.Release(t.Context(), token)
		return err
	}
	if operation == "snooze" {
		_, err := queue.Snooze(t.Context(), SnoozeRequest{Token: token, Delay: time.Hour})
		return err
	}
	result, err := queue.Fail(t.Context(), FailRequest{
		Token: token, Err: errWork, Final: operation == "expire",
	})
	if err != nil {
		assert.Equal(t, FailResult{Decision: Unknown}, result, "only COMMIT can fail here")
	}
	if operation == "fail" || err != nil {
		return err
	}
	if operation == "retry" || operation == "drop" {
		change := queue.RetryNow
		if operation == "drop" {
			change = queue.Drop
		}
		result, err := change(t.Context(), ID{})
		if err != nil {
			assert.Equal(t, Unknown, result.Decision)
		}
		return err
	}
	require.Eventually(t, func() bool {
		// Expiry adds no timer, so a command must wake the coordinator.
		_, _ = queue.Lookup(t.Context(), nil)
		snapshot := queue.Snapshot()
		return snapshot.Store.Retries == RetryCounts{} || snapshot.State != StateActive
	}, 10*time.Second, time.Millisecond)
	queue.mu.Lock()
	defer queue.mu.Unlock()
	return queue.terminal
}
