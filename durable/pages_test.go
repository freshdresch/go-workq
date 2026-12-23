//go:build linux

package durable

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fillDatabase submits records from sequence 0 and returns the first one that did not fit.
func fillDatabase(t *testing.T, queue *Queue, payload int) Entry {
	t.Helper()
	entry := Entry{Payload: make([]byte, payload)}
	for {
		result, err := queue.SubmitBatch(t.Context(), []Entry{entry})
		if err != nil {
			require.ErrorIs(t, err, ErrCapacity)
			assert.Equal(t, NotApplied, result.Decision)
			return entry
		}
		entry.ID.Sequence++
	}
}

func TestFullDatabaseFinishesItsWork(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Policy.DatabaseLimit = 1 << 20
	queue, directory := openTestQueue(t, config)
	known, unknown := [16]byte{1}, [16]byte{2}
	_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Producer: known}}})
	require.NoError(t, err)
	_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
	require.NoError(t, err)

	refused := fillDatabase(t, queue, 1000)
	total := refused.ID.Sequence
	_, err = queue.SubmitBatch(t.Context(), []Entry{{Payload: refused.Payload}})
	require.NoError(t, err, "identical retry")

	const interrupted = 8
	receiveCrashTokens(t, queue, interrupted)
	require.NoError(t, queue.Close(t.Context()))
	config.Retry.DeadRetention = -1
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	require.Equal(t, RetryCounts{Scheduled: interrupted}, queue.Snapshot().Store.Retries)
	for sequence := range uint64(interrupted) {
		_, err = queue.RetryNow(t.Context(), ID{Sequence: sequence})
		require.NoError(t, err)
	}

	// The records then take turns: dropped from dead, expired, and retried.
	long := errors.New(strings.Repeat("x", maxErrorBytes))
	var texts []string
	for range total {
		delivery := receiveOne(t, queue)
		_, err := queue.Fail(t.Context(), FailRequest{
			Token: delivery.Token, Err: long, Final: delivery.ID.Sequence%3 != 2,
		})
		require.NoError(t, err)
		record, err := queue.LookupAttempts(t.Context(), delivery.ID)
		require.NoError(t, err)
		texts = append(texts, record.LastError)
	}
	assert.Equal(t, long.Error(), texts[0])
	assert.Equal(t, "error text not stored: database full", texts[len(texts)-1])
	_, err = queue.RetireThrough(t.Context(), unknown, 0)
	require.ErrorIs(t, err, ErrCapacity)
	_, err = queue.RetireThrough(t.Context(), known, 0)
	require.NoError(t, err)

	for sequence := range total {
		id := ID{Sequence: sequence}
		if sequence%3 == 2 {
			_, err = queue.RetryNow(t.Context(), id)
			require.NoError(t, err)
			_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
		} else if sequence%3 == 0 {
			_, err = queue.Drop(t.Context(), id)
		}
		require.NoError(t, err)
	}
	dead := queue.Snapshot().Store.Retries.Dead
	require.NotZero(t, dead)
	require.NoError(t, queue.Close(t.Context()))

	config.Retry.DeadRetention = time.Millisecond
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	waitExpired(t, queue, uint64(dead))
	_, err = queue.SubmitBatch(t.Context(), []Entry{refused})
	require.NoError(t, err)
	assert.Equal(t, Count(1), queue.Snapshot().Store.Counts.PendingItems)
	require.NoError(t, queue.Close(t.Context()))
	info, err := os.Stat(filepath.Join(directory, "queue.sqlite3"))
	require.NoError(t, err)
	assert.LessOrEqual(t, info.Size(), int64(config.Policy.DatabaseLimit))
}

func TestSubmissionThatDoesNotFitLeavesItsGroup(t *testing.T) {
	config := testConfig(t)
	config.Policy.DatabaseLimit = 64 * pageSize
	queue := groupFixture(t, config)
	old := []Entry{{ID: ID{Sequence: 1}}, {ID: ID{Sequence: 2}}}
	runGroup(t, queue, submitCommand(old...))
	acks := make([]*command, len(old))
	for index, entry := range old {
		token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, entry.ID, 1)
		queue.claims[index] = claim{
			used: true, acquired: true, delivery: Delivery{ID: entry.ID, Token: token},
		}
		acks[index] = &command{kind: ackCommand, tokens: []Token{token}}
	}
	// Without payloads, only the check after the inserts can refuse these. They need more pages
	// than the limit has.
	large := make([]Entry, 2000)
	for index := range large {
		large[index].ID = ID{Producer: [16]byte{1}, Sequence: uint64(index)}
	}

	group := runGroup(t, queue, acks[0], submitCommand(large...), acks[1])
	assert.NoError(t, group.commands[0].err)
	assert.ErrorIs(t, group.commands[1].err, ErrCapacity)
	assert.Equal(t, NotApplied, group.commands[1].result.Decision)
	assert.NoError(t, group.commands[2].err)
	statuses, err := queue.opened.storage.lookup(t.Context(), []ID{old[0].ID, old[1].ID, large[0].ID})
	require.NoError(t, err)
	assert.Equal(t, Acknowledged, statuses[0].Kind)
	assert.Equal(t, Acknowledged, statuses[1].Kind)
	assert.Equal(t, Absent, statuses[2].Kind)

	assert.Equal(t, StoreCounts{Receipts: 2, Producers: 1}, queue.opened.metadata.counts)
	stored, err := queue.opened.storage.readMetadata(t.Context())
	require.NoError(t, err)
	assert.Equal(t, queue.opened.metadata, stored)
	settings, err := queue.opened.storage.readSettings(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(64), settings.MaxPageCount)
}
