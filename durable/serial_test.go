//go:build linux || darwin

package durable

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func keyed(sequence uint64, key string) Entry {
	return Entry{ID: ID{Sequence: sequence}, SerialKey: key}
}

func submitEntries(t *testing.T, queue *Queue, entries ...Entry) {
	t.Helper()
	_, err := queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
}

func receiveSequence(t *testing.T, queue *Queue, want uint64) Delivery {
	t.Helper()
	delivery := receiveOne(t, queue)
	require.Equal(t, want, delivery.ID.Sequence)
	return delivery
}

func ackOne(t *testing.T, queue *Queue, delivery Delivery) {
	t.Helper()
	_, err := queue.AckBatch(t.Context(), []Token{delivery.Token})
	require.NoError(t, err)
}

func recordState(t *testing.T, queue *Queue, sequence uint64) RecordState {
	t.Helper()
	record, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
	require.NoError(t, err)
	return record.State
}

func TestKeyRunsOneRecordAtATimeInAcceptanceOrder(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	queue, directory := openTestQueue(t, config)
	// Sequences against the acceptance order, and producers that differ, show what decides.
	submitEntries(t, queue, keyed(9, "a"), keyed(8, "b"), keyed(7, "a"), keyed(6, ""), keyed(5, ""))
	submitEntries(t, queue, Entry{ID: ID{Producer: [16]byte{1}, Sequence: 4}, SerialKey: "a"})
	held, err := queue.Receive(t.Context(), 32)
	require.NoError(t, err)
	var sequences []uint64
	for _, delivery := range held {
		sequences = append(sequences, delivery.ID.Sequence)
	}
	assert.Equal(t, []uint64{9, 8, 6, 5}, sequences)

	head, err := queue.LookupRecord(t.Context(), ID{Sequence: 9})
	require.NoError(t, err)
	assert.True(t, head.Blocking && head.Held)
	alone, err := queue.LookupRecord(t.Context(), ID{Sequence: 8})
	require.NoError(t, err)
	assert.False(t, alone.Blocking)
	blocked, err := queue.LookupRecord(t.Context(), ID{Sequence: 7})
	require.NoError(t, err)
	assert.Equal(t, Record{
		ID: ID{Sequence: 7}, State: RecordBlocked, MaxAttempts: 25, AcceptedAt: blocked.AcceptedAt,
	}, blocked, "the record behind it does not make it a head")
	statuses, err := queue.Lookup(t.Context(), []ID{{Sequence: 7}})
	require.NoError(t, err)
	assert.Equal(t, StatusPending, statuses[0].Kind)
	assert.Equal(t, Count(2), queue.Snapshot().Store.Blocked)
	assert.Zero(t, queue.Snapshot().BacklogSince)

	result, err := queue.RetryNow(t.Context(), ID{Sequence: 7})
	assert.ErrorIs(t, err, ErrConflict)
	assert.Equal(t, NotApplied, result.Decision)
	assert.Equal(t, RecordBlocked, recordState(t, queue, 7))
	_, err = queue.RetireThrough(t.Context(), [16]byte{1}, 4)
	assert.ErrorIs(t, err, ErrConflict, "a blocked record is pending")
	for _, delivery := range held[1:] {
		ackOne(t, queue, delivery)
	}
	require.NoError(t, queue.Close(t.Context()))

	request := resizeRequest(t, directory)
	request.Next.MaxPendingItems++
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)
	config.Policy = request.Next
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, Count(2), queue.Snapshot().Store.Blocked)
	submitEntries(t, queue, keyed(3, "a"))
	dropSequence(t, queue, 7)
	assert.Equal(t, Count(2), queue.Snapshot().Store.Blocked, "a blocked record promotes nothing")
	_, err = queue.RetryNow(t.Context(), ID{Sequence: 9})
	require.NoError(t, err)
	for _, id := range []ID{{Sequence: 9}, {Producer: [16]byte{1}, Sequence: 4}, {Sequence: 3}} {
		delivery := receiveOne(t, queue)
		require.Equal(t, id, delivery.ID)
		_, err = queue.Lookup(t.Context(), nil)
		require.NoError(t, err)
		assert.Equal(t, Count(1), claimsOf(queue), "nothing else is ready")
		ackOne(t, queue, delivery)
	}
	assert.Zero(t, queue.Snapshot().Store.Blocked)
	require.NoError(t, queue.Close(t.Context()))
}

func TestSerialKeyOfRepeatedSubmission(t *testing.T) {
	queue, directory := openTestQueue(t, v2Config(t, Synchronized))
	submitEntries(t, queue, keyed(0, "a"), keyed(1, ""), keyed(2, "a"))
	submitEntries(t, queue, keyed(2, "a"), keyed(1, ""), keyed(0, "a"))
	for _, changed := range []Entry{keyed(0, "b"), keyed(0, ""), keyed(1, "a"), keyed(2, "b")} {
		result, err := queue.SubmitBatch(t.Context(), []Entry{keyed(3, "c"), changed})
		assert.ErrorIs(t, err, ErrConflict, "%+v", changed)
		assert.Equal(t, NotApplied, result.Decision)
	}
	assert.Equal(t, Count(1), queue.Snapshot().Store.Blocked)

	ackOne(t, queue, receiveSequence(t, queue, 0))
	submitEntries(t, queue, keyed(0, "b"))
	submitEntries(t, queue, keyed(4, "b"))
	assert.Equal(t, RecordReady, recordState(t, queue, 4), "a finished record keeps no key")
	require.NoError(t, queue.Close(t.Context()))

	opened, err := openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	var stored []byte
	require.NoError(t, opened.storage.conn.QueryRowContext(t.Context(),
		"SELECT serial_key FROM receipts WHERE state<>1 AND accept_order=x'0000000000000003'").
		Scan(&stored))
	hash := sha256.Sum256([]byte("a"))
	assert.Equal(t, hash[:16], stored)

	v1, _ := openTestQueue(t, testConfig(t))
	_, err = v1.SubmitBatch(t.Context(), []Entry{keyed(0, "a")})
	assert.ErrorIs(t, err, ErrInvalidInput)
}

// TestHeadHoldsBackItsKey also shows for which heads a drain waits.
func TestHeadHoldsBackItsKey(t *testing.T) {
	for _, test := range []struct {
		name string
		stop func(*testing.T, *Queue)
		// waits is how long a drain waits for the head. A negative one ends the drain.
		waits time.Duration
	}{
		{"failed", func(t *testing.T, queue *Queue) { failOne(t, queue, FailRequest{}) }, time.Hour},
		{"snoozed", func(t *testing.T, queue *Queue) { snoozeOne(t, queue, time.Minute) }, -1},
		{"dead", func(t *testing.T, queue *Queue) { failOne(t, queue, FailRequest{Final: true}) }, -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
				submitEntries(t, queue, keyed(0, "a"), keyed(1, "a"))
				queue.StopAdmission()
				test.stop(t, queue)
				assert.Equal(t, RecordBlocked, recordState(t, queue, 1))

				started := time.Now()
				if test.waits < 0 {
					_, err := queue.Receive(t.Context(), 2)
					require.ErrorIs(t, err, ErrDrained)
					_, err = queue.RetryNow(t.Context(), ID{})
					require.NoError(t, err)
				}
				head := receiveSequence(t, queue, 0)
				assert.Equal(t, max(test.waits, 0), time.Since(started).Truncate(time.Second))

				received := make(chan Delivery, 1)
				go func() { received <- receiveOne(t, queue) }()
				synctest.Wait()
				assert.Empty(t, received, "a held head blocks, and the drain waits")
				ackOne(t, queue, head)
				ackOne(t, queue, <-received)
				_, err := queue.Receive(t.Context(), 1)
				assert.ErrorIs(t, err, ErrDrained)
				require.NoError(t, queue.Close(t.Context()))
			})
		})
	}
}

// endHead ends record 0 in the named way.
func endHead(t *testing.T, queue *Queue, end string) {
	t.Helper()
	switch end {
	case "ack":
		ackOne(t, queue, receiveSequence(t, queue, 0))
		return
	case "drop dead", "expire":
		failOne(t, queue, FailRequest{Final: true})
	case "drop scheduled":
		failOne(t, queue, FailRequest{})
	}
	if end == "expire" {
		time.Sleep(day)
		passMaintenanceTurn(t, queue)
		require.Equal(t, uint64(1), queue.Snapshot().Outcomes.Expired)
		return
	}
	dropSequence(t, queue, 0)
}

func TestEveryEndPromotesTheNextRecord(t *testing.T) {
	for _, end := range []string{"ack", "drop dead", "drop scheduled", "drop loaded", "expire"} {
		for _, drain := range []bool{false, true} {
			if drain && end != "drop dead" && end != "expire" {
				continue
			}
			t.Run(fmt.Sprintf("%s/drain=%t", end, drain), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					config := retryConfig(t, 0, 2*day)
					config.Retry.DeadRetention = day
					queue, directory := openTestQueue(t, config)
					due := time.Now().Add(time.Millisecond)
					far := time.Now().Add(3 * day)
					overdue, later := keyed(1, "a"), keyed(2, "a")
					overdue.RunAt, later.RunAt = due, far
					submitEntries(t, queue, keyed(0, "a"), overdue, later, keyed(3, "a"))
					assert.Zero(t, queue.Snapshot().Store.Delayed, "blocked records do not count")
					if drain {
						queue.StopAdmission()
					}
					time.Sleep(time.Second)
					endHead(t, queue, end)

					promoted := ceilMillis(time.Now())
					record, err := queue.LookupRecord(t.Context(), overdue.ID)
					require.NoError(t, err)
					assert.True(t, record.Blocking)
					assert.Equal(t, promoted, record.ReadyAt, "not the time behind the head")
					ackOne(t, queue, receiveSequence(t, queue, 1))
					record, err = queue.LookupRecord(t.Context(), later.ID)
					require.NoError(t, err)
					assert.Equal(t, RecordScheduled, record.State)
					assert.Equal(t, far, record.DueAt)
					want := StoreInfo{Delayed: 1, Blocked: 1}
					got := queue.Snapshot().Store
					assert.Equal(t, want, StoreInfo{Delayed: got.Delayed, Blocked: got.Blocked})

					if drain {
						_, err = queue.Receive(t.Context(), 1)
						assert.ErrorIs(t, err, ErrDrained, "the scheduled head never failed")
					} else {
						ackOne(t, queue, receiveSequence(t, queue, 2))
						assert.Equal(t, far, time.Now())
						ackOne(t, queue, receiveSequence(t, queue, 3))
					}
					// Inspect counts the records again and refuses a wrong order.
					require.NoError(t, queue.Close(t.Context()))
					inspection, err := Inspect(t.Context(), directory, nil)
					require.NoError(t, err)
					got = queue.Snapshot().Store
					assert.Equal(t, inspection.Store.Counts, got.Counts)
					assert.Equal(t, inspection.Store.Delayed, got.Delayed)
					assert.Equal(t, inspection.Store.Blocked, got.Blocked)
				})
			})
		}
	}
}

func TestDrainWaitsForOverdueExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := retryConfig(t, 0, 0)
		config.Retry.DeadRetention = day
		// No tick then helps the expiry along.
		config.Runtime.SQLite.CheckpointInterval = 365 * day
		queue, directory := openTestQueue(t, config)
		submitEntries(t, queue, keyed(0, "a"), keyed(1, "a"), keyed(2, "a"))
		failOne(t, queue, FailRequest{Final: true})
		require.NoError(t, queue.Close(t.Context()))
		time.Sleep(day)

		for _, paused := range []bool{true, false} {
			config.PauseRetention = paused
			var err error
			queue, err = Open(t.Context(), directory, config)
			require.NoError(t, err)
			queue.StopAdmission()
			if paused {
				_, err = queue.Receive(t.Context(), 1)
				require.ErrorIs(t, err, ErrDrained)
				require.NoError(t, queue.Close(t.Context()))
			}
		}
		next := receiveSequence(t, queue, 1)
		_, err := queue.Fail(t.Context(), FailRequest{Token: next.Token, Err: errWork, Final: true})
		require.NoError(t, err)
		_, err = queue.Receive(t.Context(), 1)
		require.ErrorIs(t, err, ErrDrained, "the next expiry is not due yet")
		time.Sleep(day)
		due := time.Now()
		receiveSequence(t, queue, 2)
		assert.WithinDuration(t, due, time.Now(), time.Second)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestClockThatMovedBackSchedulesNothing(t *testing.T) {
	queue, directory := openTestQueue(t, retryConfig(t, 0, 0))
	later := keyed(2, "a")
	later.RunAt = time.Now().Add(time.Hour)
	submitEntries(t, queue, keyed(0, "a"), keyed(1, "a"), later)
	require.NoError(t, queue.Close(t.Context()))
	// The records look as if they had been accepted before the clock moved back by a year.
	editStore(t, directory, fmt.Sprintf(
		"UPDATE receipts SET accepted_at=x'%x',state_at=x'%x' WHERE accept_order<x'%x'",
		storedMillis(time.Now().Add(365*day)), storedMillis(time.Now().Add(365*day)), encodeUint64(3),
	))

	queue, err := Open(t.Context(), directory, retryConfig(t, 0, 0))
	require.NoError(t, err)
	ackOne(t, queue, receiveSequence(t, queue, 0))
	ackOne(t, queue, receiveSequence(t, queue, 1))
	assert.Equal(t, RecordScheduled, recordState(t, queue, 2))
	require.NoError(t, queue.Close(t.Context()))
}

func TestPromotionsWithinOneGroup(t *testing.T) {
	queue := groupFixture(t, v2Config(t, Synchronized))
	run := func(commands ...*command) []error {
		t.Helper()
		var refusals []error
		for _, command := range runGroup(t, queue, commands...).commands {
			refusals = append(refusals, command.err)
		}
		return refusals
	}
	drop := func(sequence uint64) *command {
		return &command{kind: dropCommand, id: ID{Sequence: sequence}}
	}
	run(submitCommand(keyed(0, "a"), keyed(1, "a"), keyed(2, "a")), submitCommand(keyed(3, "a")))
	assert.Equal(t, Count(3), queue.opened.metadata.blocked)
	run(submitCommand(keyed(4, "b")), submitCommand(keyed(5, "b"), keyed(6, "b")))
	for index, sequence := range []uint64{0, 4} {
		id := ID{Sequence: sequence}
		token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, id, 1)
		queue.claims[index] = claim{
			used: true, acquired: true, delivery: Delivery{ID: id, Token: token, Attempt: 1},
		}
	}
	startClaims(t, queue)
	tokens := []Token{queue.claims[0].delivery.Token, queue.claims[1].delivery.Token}
	// The cursor has passed every record, as after a large backlog.
	queue.unlimited.lanes[normalLane].main = scanPosition{order: encodeUint64(100)}

	refusals := run(&command{kind: ackCommand, tokens: append([]Token{{}}, tokens...)}, drop(5))
	assert.ErrorIs(t, refusals[0], ErrStaleToken)
	assert.NoError(t, refusals[1])
	assert.Empty(t, queue.unlimited.lanes[normalLane].listed, "a refused Ack promotes nothing")
	assert.Equal(t, Count(4), queue.opened.metadata.blocked)

	assert.Equal(t, make([]error, 4), run(
		&command{kind: ackCommand, tokens: tokens}, drop(1), submitCommand(keyed(7, "a")), drop(2),
	))
	var listed []uint64
	for _, position := range queue.unlimited.lanes[normalLane].listed {
		listed = append(listed, position.id.Sequence)
	}
	assert.Equal(t, []uint64{6, 3}, listed, "records 1 and 2 came and went within the group")
	assert.Zero(t, queue.unlimited.lanes[normalLane].released)
	assert.Equal(t, Count(1), queue.opened.metadata.blocked)

	run(drop(3), drop(7), submitCommand(keyed(8, "a")))
	assert.Equal(t, Count(2), queue.deliverable, "records 6 and 8 are ready")
	counts, _, err := queue.opened.storage.validateLogicalState(t.Context(), queue.opened.metadata)
	require.NoError(t, err)
	assert.Zero(t, counts.blocked)
}

func TestPromotedRecordGoesBeforeTheBacklog(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 1, 1
	queue, _ := openTestQueue(t, config)
	entries := []Entry{keyed(0, "a"), keyed(1, "b")}
	for sequence := uint64(2); sequence < 14; sequence++ {
		entries = append(entries, keyed(sequence, "a"))
	}
	entries = append(entries, keyed(14, "b"))
	for sequence := uint64(15); sequence < 40; sequence++ {
		entries = append(entries, keyed(sequence, ""))
	}
	submitEntries(t, queue, entries...)

	// Record 0 is released behind the cursor, so its key waits for one load in ten.
	releaseHeld(t, queue, receiveSequence(t, queue, 0).Token)
	ackOne(t, queue, receiveSequence(t, queue, 1))
	var order []uint64
	releasedOnce := false
	for range 38 {
		delivery := receiveOne(t, queue)
		order = append(order, delivery.ID.Sequence)
		if delivery.ID.Sequence == 2 && !releasedOnce {
			releasedOnce = true
			releaseHeld(t, queue, delivery.Token)
			continue
		}
		ackOne(t, queue, delivery)
	}
	want := []uint64{14, 15, 16, 17, 18, 19, 20, 0, 2}
	// Record 2 is released too, so it waits for nine loads. Its own first load was one of them.
	want = append(want, 21, 22, 23, 24, 25, 26, 27, 28, 2)
	for sequence := uint64(3); sequence < 14; sequence++ {
		want = append(want, sequence)
	}
	for sequence := uint64(29); len(want) < 38; sequence++ {
		want = append(want, sequence)
	}
	assert.Equal(t, want, order)
	_, err := queue.Lookup(t.Context(), nil)
	require.NoError(t, err)
	assert.Zero(t, queue.Snapshot().Store.Blocked)
}

func TestFullListLosesNoPromotedRecord(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 1, 1
	queue, _ := openTestQueue(t, config)
	const keys = 6
	var entries []Entry
	for sequence := range uint64(2 * keys) {
		entries = append(entries, keyed(sequence, fmt.Sprint(sequence%keys)))
	}
	submitEntries(t, queue, append(entries, keyed(100, ""), keyed(101, ""))...)
	for range keys {
		failOne(t, queue, FailRequest{Final: true})
	}
	held := receiveSequence(t, queue, 100)
	for sequence := range uint64(keys) {
		dropSequence(t, queue, sequence)
	}
	assert.NotZero(t, queue.Snapshot().BacklogSince, "record 101 is beyond the cursor")
	// Record 6 is listed, and the others did not fit.
	dropSequence(t, queue, 6)

	queue.StopAdmission()
	ackOne(t, queue, held)
	var rest []uint64
	for {
		deliveries, err := queue.Receive(t.Context(), 1)
		if errors.Is(err, ErrDrained) {
			break
		}
		require.NoError(t, err)
		rest = append(rest, deliveries[0].ID.Sequence)
		ackOne(t, queue, deliveries[0])
	}
	assert.Equal(t, []uint64{101, 7, 8, 9, 10, 11}, rest)
}

func TestDeliveryScanSharesTurnsBetweenSides(t *testing.T) {
	position := func(order uint64) scanPosition {
		return scanPosition{order: encodeUint64(order), id: ID{Sequence: order}}
	}
	scan := deliveryScan{main: position(9), released: 1}
	scan.addPromoted(position(12), 4)
	assert.Empty(t, scan.listed, "the cursor still reaches it")

	// Main was chosen and waits for memory. Its record then goes, while others joined the list.
	scan.chooseSide()
	require.Equal(t, mainSide, scan.side)
	scan.addPromoted(position(4), 4)
	scan.addPromoted(position(3), 4)
	scan.chooseSide()
	assert.Equal(t, mainSide, scan.side, "nothing overtakes the waiting record")
	assert.False(t, scan.finishRange(), "listed records are left")
	scan.chooseSide()
	require.Equal(t, listSide, scan.side)
	scan.finishLoad(position(4))
	assert.Equal(t, []scanPosition{position(3)}, scan.listed)

	scan.loads = loadsPerRetry
	scan.chooseSide()
	assert.Equal(t, retrySide, scan.side, "released records keep their turn")
	scan.side = listSide
	gone := encodeUint64(3)
	scan.removeReady(gone[:])
	assert.Equal(t, 1, scan.released)
	assert.False(t, scan.finishRange())
	assert.Equal(t, noSide, scan.side)
}

func TestReleasedSearchSkipsListedRecords(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 1, 1
	queue, _ := openTestQueue(t, config)
	var entries []Entry
	for sequence := range uint64(12) {
		entries = append(entries, keyed(sequence, "a"))
	}
	submitEntries(t, queue, append(entries, keyed(12, ""), keyed(13, ""))...)
	failOne(t, queue, FailRequest{Final: true})
	releaseHeld(t, queue, receiveSequence(t, queue, 12).Token)
	dropSequence(t, queue, 0)

	var got []uint64
	for range 13 {
		delivery := receiveOne(t, queue)
		got = append(got, delivery.ID.Sequence)
		ackOne(t, queue, delivery)
	}
	assert.Equal(t, []uint64{13, 1, 2, 3, 4, 5, 6, 12, 7, 8, 9, 10, 11}, got)
}

func TestValidationRefusesBrokenKeyOrder(t *testing.T) {
	config := v2Config(t, Synchronized)
	queue, directory := openTestQueue(t, config)
	finished := keyed(0, "b")
	submitEntries(t, queue, finished, keyed(1, "a"), keyed(2, "a"), keyed(3, "c"))
	ackOne(t, queue, receiveSequence(t, queue, 0))
	require.NoError(t, queue.Close(t.Context()))
	files := readFiles(t, directory)
	const retried = "failed_attempts=x'00000001',failed_at=x'0000000000000001',leaves_key=1"
	const dead = "UPDATE receipts SET state=3,failed_attempts=x'00000001'," +
		"failed_at=x'0000000000000001'"
	for _, statement := range []string{
		"UPDATE receipts SET " + retried + ",absorbs_equal=1 WHERE state=6",
		"UPDATE receipts SET " + retried + ",state_at=x'7fffffffffffffff' WHERE state=6",
		"UPDATE receipts SET leaves_key=2 WHERE state=6",
		"UPDATE receipts SET accepted_at=zeroblob(8) WHERE accept_order=x'0000000000000002'",
		"UPDATE receipts SET leaves_key=x'01' WHERE state=6",
		"UPDATE receipts SET leaves_key=1 WHERE state=1",
		"UPDATE receipts SET serial_key=NULL,leaves_key=1 WHERE accept_order=x'0000000000000004'",
		dead + ",leaves_key=1 WHERE accept_order=x'0000000000000002'",
		dead + " WHERE state=6",
		"UPDATE receipts SET serial_key=NULL WHERE state=6",
		"UPDATE receipts SET failed_attempts=x'00000001',failed_at=x'0000000000000001' WHERE state=6",
		"UPDATE receipts SET started=1 WHERE state=6",
		"UPDATE receipts SET started=2 WHERE state=6",
		"UPDATE receipts SET state_at=x'0000000000000001' WHERE state=6",
		"UPDATE receipts SET state=0 WHERE state=6",
		"UPDATE receipts SET state=6 WHERE accept_order=x'0000000000000002'",
		"UPDATE receipts SET state=6 WHERE accept_order=x'0000000000000004'",
		"UPDATE receipts SET serial_key=zeroblob(16) WHERE state=6",
		"UPDATE receipts SET serial_key=zeroblob(16) WHERE state=1",
		"UPDATE receipts SET serial_key=zeroblob(16) WHERE serial_key=(" +
			"SELECT serial_key FROM receipts WHERE state=6)",
		"UPDATE receipts SET serial_key=zeroblob(15) WHERE accept_order=x'0000000000000004'",
		"UPDATE receipts SET serial_key='1234567890123456' WHERE accept_order=x'0000000000000004'",
	} {
		t.Run(statement, func(t *testing.T) {
			damaged := t.TempDir()
			writeFiles(t, damaged, files)
			editStore(t, damaged, "PRAGMA ignore_check_constraints=ON; "+statement)
			_, err := Open(t.Context(), damaged, config)
			assert.ErrorIs(t, err, ErrStorage)
		})
	}
	editStore(t, directory, "UPDATE receipts SET "+retried+" WHERE state=6")
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
}
