//go:build linux || darwin

package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fillDatabase submits records from sequence 0 and returns the first one that did not fit. Unless
// keys is zero, that many serial keys take turns. Every second record has a planned time.
func fillDatabase(t *testing.T, queue *Queue, payload int, keys uint64) Entry {
	t.Helper()
	entry := Entry{Payload: make([]byte, payload)}
	for {
		entry.RunAt = plannedForSome(entry.ID.Sequence)
		if keys > 0 {
			entry.SerialKey = fmt.Sprint(entry.ID.Sequence % keys)
			// Unlike the others, this priority takes a byte in each record.
			entry.Priority = PriorityLow
			entry.FreeSerialKeyWhenDead = true
		}
		result, err := queue.SubmitBatch(t.Context(), []Entry{entry})
		if err != nil {
			require.ErrorIs(t, err, ErrCapacity)
			assert.Equal(t, NotApplied, result.Decision)
			return entry
		}
		entry.ID.Sequence++
	}
}

// plannedForSome returns a time that has passed, so that no record waits.
func plannedForSome(sequence uint64) time.Time {
	if sequence%2 == 0 {
		return time.Time{}
	}
	return time.Unix(1, 0)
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

	refused := fillDatabase(t, queue, 1000, 0)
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
		record, err := queue.LookupRecord(t.Context(), delivery.ID)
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
		switch sequence % 3 {
		case 0:
			_, err = queue.Drop(t.Context(), id)
		case 2:
			_, err = queue.RetryNow(t.Context(), id)
			require.NoError(t, err)
			_, err = queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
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

// Falling IDs and shortening delays leave the pages of the B-trees half empty, and then retrying a
// share of the records takes entries out of those pages and puts them into new ones.
func TestFullDatabaseKeepsReserveWhenRecordsFailInFallingOrder(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Durability = ProcessCrash
	config.Runtime.Group.MaxDelay = 0
	config.Policy.DatabaseLimit = 4 << 20
	delay := 1000 * time.Hour
	config.Retry.Policy = policyFunc(func(FailedAttempt) time.Duration {
		delay -= time.Minute
		return delay
	})
	queue, _ := openTestQueue(t, config)
	last := uint64(1 << 20)
	for ; ; last-- {
		entry := Entry{ID: ID{Sequence: last - 1}, RunAt: plannedForSome(last)}
		_, err := queue.SubmitBatch(t.Context(), []Entry{entry})
		if err != nil {
			require.ErrorIs(t, err, ErrCapacity)
			break
		}
	}

	limit := uint64(config.Policy.DatabaseLimit / pageSize)
	lowest := limit
	long := errors.New(strings.Repeat("x", maxErrorBytes))
	fail := func(final bool) {
		request := FailRequest{Token: receiveOne(t, queue).Token, Err: long, Final: final}
		_, err := queue.Fail(t.Context(), request)
		require.NoError(t, err)
		store := queue.Snapshot().Store
		lowest = min(lowest, limit+store.FreePages-store.PageCount)
	}
	pending := uint64(queue.Snapshot().Store.Counts.PendingItems)
	for range pending {
		fail(false)
	}
	for sequence := last + pending - 1; sequence >= last; sequence-- {
		if sequence%10 >= 3 {
			continue
		}
		_, err := queue.RetryNow(t.Context(), ID{Sequence: sequence})
		require.NoError(t, err)
		fail(true)
	}
	assert.Greater(t, lowest, reservePages(pending, 1)/3, "%d records", pending)
}

func TestFullDatabaseFinishesRecordsOfKeys(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Durability = ProcessCrash
	config.Policy.DatabaseLimit = 1 << 20
	queue, _ := openTestQueue(t, config)
	const keys = 300
	total := fillDatabase(t, queue, 0, keys).ID.Sequence
	require.Greater(t, total, uint64(2*keys))

	// Each record fails, which adds rows, and then ends, which promotes the next one of its key.
	long := errors.New(strings.Repeat("x", maxErrorBytes))
	for sequence := range total {
		delivery := receiveSequence(t, queue, sequence)
		_, err := queue.Fail(t.Context(), FailRequest{Token: delivery.Token, Err: long})
		require.NoError(t, err)
		if sequence%keys != keys-1 && sequence != total-1 {
			continue
		}
		for head := sequence - sequence%keys; head <= sequence; head++ {
			dropSequence(t, queue, head)
		}
	}
	assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems)
}

func TestSubmissionThatDoesNotFitLeavesItsGroup(t *testing.T) {
	config := testConfig(t)
	config.Policy.DatabaseLimit = 128 * pageSize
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
	startClaims(t, queue)
	// Below a page each, these pass the early check, but their rows need more pages than the limit.
	large := make([]Entry, 200)
	for index := range large {
		large[index] = Entry{
			ID: ID{Producer: [16]byte{1}, Sequence: uint64(index)}, Payload: make([]byte, 4000),
		}
	}
	lastOrder := queue.opened.metadata.lastOrder

	group := runGroup(t, queue, acks[0], submitCommand(large...), acks[1])
	assert.NoError(t, group.commands[0].err)
	assert.ErrorIs(t, group.commands[1].err, ErrCapacity)
	assert.Equal(t, NotApplied, group.commands[1].result.Decision)
	assert.NoError(t, group.commands[2].err)
	ids := []ID{old[0].ID, old[1].ID, large[0].ID}
	statuses, err := queue.opened.storage.lookup(t.Context(), ids)
	require.NoError(t, err)
	assert.Equal(t, StatusAcknowledged, statuses[0].Kind)
	assert.Equal(t, StatusAcknowledged, statuses[1].Kind)
	assert.Equal(t, StatusAbsent, statuses[2].Kind)

	assert.Equal(t, StoreCounts{Receipts: 2, Producers: 1}, queue.opened.metadata.counts)
	assert.Equal(t, lastOrder, queue.opened.metadata.lastOrder)
	stored, err := queue.opened.storage.readMetadata(t.Context())
	require.NoError(t, err)
	assert.Equal(t, queue.opened.metadata, stored)
	settings, err := queue.opened.storage.readSettings(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(128), settings.MaxPageCount)
}

func TestPageRequirements(t *testing.T) {
	submission := submitCommand(Entry{Payload: make([]byte, 400_000-88)})
	retirement := &command{kind: retireCommand}
	for _, test := range []struct {
		pending, producers Count
		limitPages         uint64
		command            *command
		floor, skip        uint64
	}{
		// skip = floor for one more record and producer + 100 pages of data + 64
		{0, 0, 1 << 18, submission, 32, 34 + 100 + 64},
		{15, 0, 1 << 18, submission, 38, 38 + 100 + 64},
		// skip = floor + 1 page of data + 8
		{4096, 256, 1 << 18, retirement, 1508, 1508 + 1 + 8},
		{4096, 256, 1024, retirement, 548, 548 + 1 + 8},
	} {
		limit := Bytes(test.limitPages) * pageSize
		pending, producers := uint64(test.pending), uint64(test.producers)
		assert.Equal(t, test.floor, newRecordFloor(pending, producers, limit), "%+v", test)

		group := commandGroup{commands: []groupedCommand{{slot: test.command}}, count: 1}
		metadata := storeMetadata{
			policy: Policy{DatabaseLimit: limit},
			counts: StoreCounts{PendingItems: test.pending, Producers: test.producers},
		}
		enough := pageUse{total: test.limitPages - test.skip}
		assert.False(t, group.nearLimit(enough, metadata), "%+v", test)
		assert.True(t, group.nearLimit(pageUse{total: enough.total + 1}, metadata), "%+v", test)
	}

	entries := []Entry{
		{Codec: "c", Payload: make([]byte, 2*pageSize-2)},
		{Payload: make([]byte, pageSize)},
		{Payload: make([]byte, pageSize)},
	}
	roles := []entryRole{entryFresh, entryRepeated, entrySkipped}
	assert.Equal(t, uint64(1), filledPages(entries, roles))
}

func TestErrorTextNeedsRoomAboveTheReserve(t *testing.T) {
	storage := groupFixture(t, largeConfig(t, ProcessCrash)).opened.storage
	use, err := storage.readPages(t.Context())
	require.NoError(t, err)
	for available, want := range map[uint64]string{32 + 8: "failed", 32 + 7: textNotStored} {
		limit := Bytes(use.total-use.free+available) * pageSize
		metadata := storeMetadata{policy: Policy{DatabaseLimit: limit}}
		text, err := storage.textToStore(t.Context(), []byte("failed"), metadata)
		require.NoError(t, err)
		assert.Equal(t, want, string(text), "%d pages available", available)
	}
}

func TestFullDatabaseRetiresManyProducers(t *testing.T) {
	const producers = 4500
	config := largeConfig(t, ProcessCrash)
	config.Policy.MaxProducers = 2 * producers
	config.Policy.DatabaseLimit = 9 << 18
	queue := groupFixture(t, config)
	entries := make([]Entry, producers)
	retirements := make([]*command, producers)
	for index := range producers {
		// Falling keys leave the pages of the index partly empty.
		var producer [16]byte
		binary.BigEndian.PutUint32(producer[:], uint32(producers-index))
		entries[index].ID.Producer = producer
		retirements[index] = &command{kind: retireCommand, retirement: entries[index].ID}
	}
	for batch := range slices.Chunk(entries, len(queue.claims)) {
		require.NoError(t, runGroup(t, queue, submitCommand(batch...)).commands[0].err)
		ack := &command{kind: ackCommand}
		for index, entry := range batch {
			token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, entry.ID, 1)
			queue.claims[index] = claim{
				used: true, acquired: true, delivery: Delivery{ID: entry.ID, Token: token, Attempt: 1},
			}
			ack.tokens = append(ack.tokens, token)
		}
		startClaims(t, queue)
		require.NoError(t, runGroup(t, queue, ack).commands[0].err)
	}
	filler := Entry{ID: ID{Producer: entries[0].ID.Producer}}
	for _, size := range []int{64 << 10, 4000} {
		filler.Payload = make([]byte, size)
		var err error
		for err == nil {
			filler.ID.Sequence++
			err = runGroup(t, queue, submitCommand(filler)).commands[0].err
		}
		require.ErrorIs(t, err, ErrCapacity)
	}

	// No cleanup runs between these groups, as when many callers keep the queue busy.
	for commands := range slices.Chunk(retirements, 64) {
		for _, retired := range runGroup(t, queue, commands...).commands {
			require.NoError(t, retired.err)
		}
	}
	assert.Equal(t, Count(producers), queue.opened.metadata.counts.CleanupMarkers)
}

func TestRefusedCodecLeavesTheSessionActive(t *testing.T) {
	config := largeConfig(t, ProcessCrash)
	config.Policy.MaxCodec = 16 << 20
	config.Policy.DatabaseLimit = 4 << 20
	var err error
	config.Runtime, err = DefaultRuntime(config.Policy)
	require.NoError(t, err)
	// SQLite writes changes that exceed the cache to the WAL before the submission is undone.
	config.Runtime.SQLite.Cache = 1 << 20
	config.Runtime.SQLite.CheckpointTrigger = 2 << 20
	config.Runtime.SQLite.WALRefusal = 8 << 20
	queue, _ := openTestQueue(t, config)

	large := Entry{Codec: strings.Repeat("c", 16<<20)}
	_, err = queue.SubmitBatch(t.Context(), []Entry{large})
	require.ErrorIs(t, err, ErrCapacity)
	_, err = queue.SubmitBatch(t.Context(), []Entry{{}})
	assert.NoError(t, err)
}
