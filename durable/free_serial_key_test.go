//go:build linux || darwin

package durable

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func freeing(sequence uint64, key string) Entry {
	entry := keyed(sequence, key)
	entry.FreeSerialKeyWhenDead = true
	return entry
}

// checkCounts closes the queue and compares its counts with those of a validation.
func checkCounts(t *testing.T, queue *Queue, directory string) {
	t.Helper()
	require.NoError(t, queue.Close(t.Context()))
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	got := queue.Snapshot().Store
	want := inspection.Store
	assert.Equal(t, want.Counts, got.Counts)
	assert.Equal(t, want.Retries, got.Retries)
	assert.Equal(t, []Count{want.Scheduled, want.Blocked, want.StoppedKeys},
		[]Count{got.Scheduled, got.Blocked, got.StoppedKeys})
}

type deathCase struct {
	death, next, end string
	freesKey         bool
}

func TestDeadRecordFreesOrStopsItsKey(t *testing.T) {
	for _, test := range []deathCase{
		{"final", "ready", "drop", true},
		{"last attempt", "scheduled", "expire", true},
		{"interrupted", "ready", "expire", true},
		{"final", "ready", "expire", false},
		{"interrupted", "absent", "drop", false},
	} {
		t.Run(fmt.Sprintf("%+v", test), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testDeath(t, test) })
		})
	}
}

func testDeath(t *testing.T, test deathCase) {
	death, next, freesKey := test.death, test.next, test.freesKey
	config := retryConfig(t, 1, time.Hour)
	if death == "final" {
		config.Retry.MaxAttempts = 0
	}
	config.Retry.DeadRetention = day
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	first, second := keyed(0, "a"), keyed(1, "a")
	first.FreeSerialKeyWhenDead = freesKey
	want := RecordReady
	if next == "scheduled" {
		second.RunAt = time.Now().Add(3 * day)
		want = RecordScheduled
	}
	submitEntries(t, queue, first)
	if next != "absent" {
		submitEntries(t, queue, second, keyed(2, "a"))
	}
	if death == "interrupted" {
		receiveSequence(t, queue, 0)
		require.NoError(t, queue.Close(t.Context()))
		queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
	} else {
		require.True(t, failOne(t, queue, FailRequest{Final: death == "final"}).Dead)
	}

	stopped := Count(1)
	if freesKey {
		stopped = 0
	} else {
		want = RecordBlocked
	}
	assert.Equal(t, stopped, queue.Snapshot().Store.StoppedKeys)
	record, err := queue.LookupRecord(t.Context(), first.ID)
	require.NoError(t, err)
	assert.Equal(t, []bool{freesKey, !freesKey}, []bool{record.FreeSerialKeyWhenDead, record.StopsKey})
	assert.Equal(t, !freesKey && next != "absent", record.Blocking)
	if next != "absent" {
		assert.Equal(t, want, recordState(t, queue, 1))
	}
	checkCounts(t, queue, directory)
	request := resizeRequest(t, directory)
	request.Next.MaxPendingItems++
	require.NoError(t, errorOf(Resize(t.Context(), directory, request)))
	config.Policy = request.Next
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, stopped, queue.Snapshot().Store.StoppedKeys)

	// The end of a record that has freed its key does not disturb the one that runs.
	runs := freesKey && next == "ready"
	if runs {
		receiveSequence(t, queue, 1)
	}
	if test.end == "drop" {
		dropSequence(t, queue, 0)
	} else {
		time.Sleep(day)
		passMaintenanceTurn(t, queue)
		require.Equal(t, uint64(1), queue.Snapshot().Outcomes.Expired)
	}
	assert.Zero(t, queue.Snapshot().Store.StoppedKeys)
	if next != "absent" {
		assert.Equal(t, RecordBlocked, recordState(t, queue, 2))
		assert.Equal(t, next == "scheduled", recordState(t, queue, 1) == RecordScheduled)
	}
	queue.StopDelivery()
	checkCounts(t, queue, directory)
}

func TestRetryGoesToTheEndOfTheLine(t *testing.T) {
	for _, head := range []string{"none", "loaded", "held", "scheduled", "dead", "freed"} {
		t.Run(head, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testRetryBehind(t, head) })
		})
	}
}

func testRetryBehind(t *testing.T, head string) {
	config := retryConfig(t, 0, time.Hour)
	queue := openInBubble(t, config)
	first := freeing(0, "a")
	first.SkipIfWaiting, first.Payload = true, []byte("work")
	submitEntries(t, queue, first)
	failOne(t, queue, FailRequest{Final: true})
	var held Delivery
	behind := head != "none" && head != "freed"
	if head != "none" {
		second := keyed(1, "a")
		second.FreeSerialKeyWhenDead = head == "freed"
		submitEntries(t, queue, second)
	}
	switch head {
	case "held":
		held = receiveSequence(t, queue, 1)
	case "scheduled":
		failOne(t, queue, FailRequest{})
	case "dead", "freed":
		failOne(t, queue, FailRequest{Final: true})
	}
	if behind {
		submitEntries(t, queue, keyed(2, "a"))
	}

	time.Sleep(time.Minute)
	for range 2 {
		require.NoError(t, errorOf(queue.RetryNow(t.Context(), first.ID)))
	}
	record, err := queue.LookupRecord(t.Context(), first.ID)
	require.NoError(t, err)
	assert.Equal(t, []any{Count(1), errWork.Error()}, []any{record.FailedAttempts, record.LastError})
	again := first
	again.ID.Sequence = 3
	assert.Empty(t, submitFlagged(t, queue, again), "a retried record absorbs nothing")
	want := []uint64{0, 3}
	if behind {
		want = []uint64{2, 0, 3}
		require.Equal(t, RecordBlocked, record.State)
		if head != "held" {
			queue = reopen(t, queue, config, 0)
		}
	} else {
		assert.Equal(t, RecordReady, record.State)
		assert.Equal(t, time.Now(), record.ReadyAt)
	}

	queue.StopAdmission()
	switch head {
	case "loaded", "scheduled":
		ackOne(t, queue, receiveSequence(t, queue, 1))
	case "held":
		ackOne(t, queue, held)
	case "dead":
		_, err := queue.Receive(t.Context(), 1)
		require.ErrorIs(t, err, ErrDrained)
		dropSequence(t, queue, 1)
	}
	for _, sequence := range want {
		delivery := receiveSequence(t, queue, sequence)
		require.Equal(t, Count(1), queue.Snapshot().Delivery.Held+queue.Snapshot().Delivery.Loaded)
		if sequence == 0 {
			assert.Equal(t, Count(2), delivery.Attempt)
			_, err := queue.Fail(t.Context(), FailRequest{Token: delivery.Token, Err: errWork, Final: true})
			require.NoError(t, err, "it frees its key again")
			continue
		}
		ackOne(t, queue, delivery)
	}
	_, err = queue.Receive(t.Context(), 1)
	assert.ErrorIs(t, err, ErrDrained)
	checkCounts(t, queue, queue.opened.owner.path)
}

func TestRetryOfAScheduledRecordKeepsItsPlace(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	submitEntries(t, queue, freeing(0, "a"), keyed(1, "a"))
	failOne(t, queue, FailRequest{})
	require.NoError(t, errorOf(queue.RetryNow(t.Context(), ID{})))
	require.Equal(t, RecordReady, recordState(t, queue, 0))
	ackOne(t, queue, receiveSequence(t, queue, 0))
	receiveSequence(t, queue, 1)
}

func TestChoiceToFreeTheKeyBelongsToTheFirstSubmission(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	submitEntries(t, queue, freeing(0, "a"), keyed(1, "a"), freeing(2, ""))
	submitEntries(t, queue, keyed(0, "a"), freeing(1, "a"))
	for sequence, want := range []bool{true, false, false} {
		record, err := queue.LookupRecord(t.Context(), ID{Sequence: uint64(sequence)})
		require.NoError(t, err)
		assert.Equal(t, want, record.FreeSerialKeyWhenDead, "record %d", sequence)
	}
}

func TestEqualWorkOfAKeyMakesTheSameChoice(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	entry := func(sequence uint64, key string, freesKey bool) Entry {
		equal := flagged(sequence, "work")
		equal.SerialKey, equal.FreeSerialKeyWhenDead = key, freesKey
		return equal
	}
	assert.Equal(t, []SkippedEntry{skipped(2, 1)}, submitFlagged(t, queue,
		entry(0, "a", true), entry(1, "a", false), entry(2, "a", false)))
	assert.Empty(t, submitFlagged(t, queue, entry(3, "a", true)))
	assert.Equal(t, []SkippedEntry{skipped(4, 3)}, submitFlagged(t, queue, entry(4, "a", true)))
	assert.Equal(t, []SkippedEntry{skipped(6, 5)},
		submitFlagged(t, queue, entry(5, "", true), entry(6, "", false)))
	assert.Equal(t, []SkippedEntry{skipped(7, 5)}, submitFlagged(t, queue, entry(7, "", true)))
}

func TestRetriesAndSubmissionsShareACommit(t *testing.T) {
	queue := groupFixture(t, retryConfig(t, 0, 0))
	runGroup(t, queue, submitCommand(freeing(0, "a"), freeing(1, "b")))
	_, err := queue.opened.storage.conn.ExecContext(t.Context(),
		"UPDATE receipts SET state=3,failed_attempts=x'00000001',failed_at=state_at")
	require.NoError(t, err)
	queue.opened.metadata.retries.Dead = 2

	group := runGroup(t, queue,
		&command{kind: retryNowCommand, id: ID{Sequence: 0}},
		submitCommand(freeing(2, "a")),
		&command{kind: retryNowCommand, id: ID{Sequence: 1}},
	)
	for _, command := range group.commands {
		require.NoError(t, command.err)
	}
	metadata := queue.opened.metadata
	assert.Equal(t, uint64(5), metadata.lastOrder)
	counts, _, err := queue.opened.storage.validateLogicalState(t.Context(), metadata)
	require.NoError(t, err)
	assert.Equal(t, Count(1), counts.blocked, "record 2 comes after the retried one")
	assert.Equal(t, metadata.blocked, counts.blocked)
}

func TestRetryNeedsANumberOfTheOrder(t *testing.T) {
	queue := groupFixture(t, retryConfig(t, 0, 0))
	submission := submitCommand(freeing(0, "a"))
	runGroup(t, queue, submission)
	_, err := queue.opened.storage.conn.ExecContext(t.Context(),
		"UPDATE receipts SET state=3,failed_attempts=x'00000001',failed_at=state_at")
	require.NoError(t, err)
	queue.opened.metadata.retries.Dead = 1
	queue.opened.metadata.lastOrder = math.MaxUint64
	group := runGroup(t, queue, &command{kind: retryNowCommand, id: ID{}})
	assert.ErrorIs(t, group.commands[0].err, ErrExhausted)
	assert.Equal(t, RetryCounts{Dead: 1}, queue.opened.metadata.retries)
}

func TestFullDatabaseRetriesRecordsThatFreedTheirKeys(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Durability = ProcessCrash
	config.Policy.DatabaseLimit = 1 << 20
	queue, _ := openTestQueue(t, config)
	total := fillDatabase(t, queue, 0, 300).ID.Sequence
	require.Greater(t, total, uint64(600))

	long := errors.New(strings.Repeat("x", maxErrorBytes))
	for sequence := range total {
		delivery := receiveSequence(t, queue, sequence)
		_, err := queue.Fail(t.Context(), FailRequest{Token: delivery.Token, Err: long, Final: true})
		require.NoError(t, err)
	}
	require.Equal(t, Count(total), queue.Snapshot().Store.Retries.Dead)
	least := uint64(math.MaxUint64)
	for _, sequence := range rand.Perm(int(total)) {
		require.NoError(t, errorOf(queue.RetryNow(t.Context(), ID{Sequence: uint64(sequence)})))
		store := queue.Snapshot().Store
		limit := uint64(config.Policy.DatabaseLimit / pageSize)
		least = min(least, limit-store.PageCount+store.FreePages)
	}
	t.Logf("%d records left %d of %d reserved pages", total, least, reservePages(total, 1))
	for range total {
		ackOne(t, queue, receiveOne(t, queue))
	}
	assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems)
}

func TestRetriedRecordDoesNotWaitForItsRunAtAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, time.Hour)
		queue, directory := openTestQueue(t, config)
		planned := freeing(0, "a")
		planned.RunAt = ceilMillis(time.Now().Add(day))
		submitEntries(t, queue, planned)
		require.NoError(t, errorOf(queue.RetryNow(t.Context(), planned.ID)))
		failOne(t, queue, FailRequest{Final: true})
		submitEntries(t, queue, keyed(1, "a"))
		require.NoError(t, errorOf(queue.RetryNow(t.Context(), planned.ID)))
		require.Equal(t, RecordBlocked, recordState(t, queue, 0))
		checkCounts(t, queue, directory)

		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		freed := time.Now()
		ackOne(t, queue, receiveSequence(t, queue, 1))
		delivery := receiveSequence(t, queue, 0)
		assert.Zero(t, time.Since(freed))
		assert.Equal(t, planned.RunAt, delivery.RunAt)
		releaseHeld(t, queue, delivery.Token)
		checkCounts(t, queue, directory)
	})
}
