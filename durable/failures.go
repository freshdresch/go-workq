package durable

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// recordCharge covers one Record with the longest error text.
const recordCharge Bytes = 2048

const interruptedText = "attempt interrupted"

const recordColumns = `SELECT r.id,r.state,r.failed_attempts,r.max_attempts,r.failed_at,
 r.state_at,r.accepted_at,r.priority,f.error,
 (SELECT CAST(name AS TEXT) FROM limits l WHERE l.number=r.limit_number),
 (SELECT codec FROM payloads p WHERE p.id=r.id),
 r.state<>6 AND (r.state<>3 OR r.leaves_key=0) AND EXISTS(SELECT 1 FROM receipts b
 WHERE b.serial_key=r.serial_key AND b.accept_order>r.accept_order AND ` + inLineOfKey + `),
 r.leaves_key,r.state=3 AND r.leaves_key=0 AND r.serial_key IS NOT NULL,r.started=2
 FROM receipts r LEFT JOIN failures f ON f.id=r.id`

const lookupRecordQuery = recordColumns + ` WHERE r.id=? AND r.state IN (0,2,3,6) LIMIT 1`

const readPayloadQuery = `SELECT codec,substr(payload,1,?),length(payload)
 FROM payloads WHERE id=? LIMIT 1`

// recordsCharge covers count records. The last codec covers the filter of a list and the copy that
// SQLite returns. The policy and the limit of a page keep the sum far from an overflow.
func (q *Queue) recordsCharge(count int) (Bytes, error) {
	codec, err := allocationCharge(q.config.Policy.MaxCodec)
	if err != nil {
		return 0, err
	}
	return commandBase + Bytes(count)*(recordCharge+codec) + codec, nil
}

// readStore runs read on the coordinator, after every earlier command. After an error, read can
// still be running, so the caller must not touch what it writes.
func (q *Queue) readStore(
	ctx context.Context,
	charge Bytes,
	read func(context.Context) error,
) error {
	if budget := q.config.Runtime.Ordinary.Retained; charge > budget {
		return fmt.Errorf(
			"a read of %d bytes exceeds Ordinary.Retained of %d: %w", charge, budget, ErrInvalidInput,
		)
	}
	slot, err := q.reserve(ctx, &q.ordinary, charge, false)
	if err != nil {
		return err
	}
	slot.kind, slot.read = readCommand, read
	_, err = q.run(ctx, &q.ordinary, slot)
	return err
}

// LookupRecord returns a pending record, and [ErrNotFound] for any other ID. To find out why the
// record does not run, call [Queue.Explain]. It runs after every earlier command, like
// [Queue.Lookup]. It returns [ErrStopped] once the session ends, [ErrInvalidInput] if
// RuntimeConfig.Ordinary.Retained cannot hold a record with the largest codec, and
// [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) LookupRecord(ctx context.Context, id ID) (Record, error) {
	if q.config.Policy.Format != FormatV2 {
		return Record{}, ErrUnsupported
	}
	charge, err := q.recordsCharge(1)
	if err != nil {
		return Record{}, err
	}
	var records []Record
	err = q.readStore(ctx, charge, func(ctx context.Context) error {
		var err error
		records, err = q.readRecords(ctx, []ID{id})
		return err
	})
	if err != nil {
		return Record{}, err
	}
	return records[0], nil
}

// ReadPayload returns the first limit bytes of the payload of a pending record, also while a caller
// holds it. It returns [ErrNotFound] for any other ID, because a finished record has no payload.
//
// limit bounds what the caller gets and what the call reserves in RuntimeConfig.Ordinary. SQLite
// still loads the whole payload into memory of its own, so a large payload holds up the other
// commands even with a small limit.
//
// It returns [ErrInvalidInput] if the reservation exceeds the whole budget, [ErrStopped] once the
// session ends, and [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) ReadPayload(ctx context.Context, id ID, limit Bytes) (Payload, error) {
	if q.config.Policy.Format != FormatV2 {
		return Payload{}, ErrUnsupported
	}
	limit = min(limit, q.config.Policy.MaxPayload)
	charge, err := payloadCharge(limit, q.config.Policy.MaxCodec)
	if err != nil {
		return Payload{}, err
	}
	var payload Payload
	err = q.readStore(ctx, charge, func(ctx context.Context) error {
		var err error
		payload, err = q.opened.storage.readPayload(ctx, id, limit)
		return err
	})
	if err != nil {
		return Payload{}, err
	}
	return payload, nil
}

// payloadCharge covers the copies that SQLite returns and those for the caller.
func payloadCharge(payload, codec Bytes) (Bytes, error) {
	source, err := deliveryScratchCharge(payload, codec)
	if err != nil {
		return 0, err
	}
	result, err := deliveryCharge(payload, codec)
	if err != nil {
		return 0, err
	}
	return checkedAdd(source, result)
}

func notPending(id ID) error {
	return fmt.Errorf("record %s is not pending: %w", id.text(), ErrNotFound)
}

func (s *store) readPayload(ctx context.Context, id ID, limit Bytes) (_ Payload, err error) {
	encoded := encodeID(id)
	rows, err := s.conn.QueryContext(ctx, readPayloadQuery, int64(limit), encoded[:])
	if err != nil {
		return Payload{}, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Payload{}, classifySQLError(err)
		}
		return Payload{}, notPending(id)
	}
	var codec, data sql.RawBytes
	var size int64
	if err := rows.Scan(&codec, &data, &size); err != nil {
		return Payload{}, classifySQLError(err)
	}
	return Payload{Codec: string(codec), Data: bytes.Clone(data), Size: Bytes(size)}, nil
}

// RetryNow makes a scheduled or dead record ready and keeps its failed attempts and last error. A
// record with no attempts left runs once more and keeps its maximum. At the largest count of failed
// attempts, RetryNow returns [ErrCapacity]. A dead record with Entry.LeaveKeyWhenDead gets a new
// place in the order of acceptance, so it goes to the end of the line of its key and behind the
// ready records of its priority. It is blocked while other records of the key wait or run, and it
// then does not expire. This can return [ErrExhausted]. A ready or held record, and a blocked one
// that was retried like this, is Applied without a change. Any other blocked record returns
// [ErrConflict], and so does a canceled, acknowledged, dropped, or expired one. A retired one
// returns [ErrRetired], and an absent one [ErrNotFound]. RetryNow works after StopAdmission.
// Cancellation after handoff can return Unknown. Check that with [Queue.LookupRecord], because
// repeating RetryNow can grant another attempt. It returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) RetryNow(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, retryNowCommand, id, nil)
}

// Drop gives up on a pending record that no caller holds. To also stop one that a caller holds, use
// [Queue.Cancel]. Drop deletes the payload and the error, and keeps the receipt, so submitting the
// same entry again changes nothing. After Applied, no Receive returns the record. If the record
// blocked another one, that one takes its place. A dead record that has left its key blocks none.
// If submissions were skipped because of the record, Drop withdraws them too. A dropped or expired
// record is Applied without a change. A record that a caller holds or that was acknowledged returns
// [ErrConflict], a retired one [ErrRetired], and an absent one [ErrNotFound]. Cancellation after
// handoff can return Unknown, and Drop is safe to repeat. It returns [ErrUnsupported] on
// sqlite-wal-v1.
func (q *Queue) Drop(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, dropCommand, id, nil)
}

// cancelRequest is the part of a command that only Cancel uses. The coordinator owns it from the
// handoff until the command finishes.
type cancelRequest struct {
	// held means that a caller holds the record.
	held bool
	// closing is the channel of the delivery, unless an earlier Cancel closes it.
	closing chan struct{}
}

// Cancel gives up on a pending record, also while a caller holds it. To leave a running handler
// alone, use [Queue.Drop]. If nobody holds the record, both do the same. Otherwise, Cancel stores
// the request, closes the channel from [Delivery.Canceled], and returns with CancelResult.Held set.
// The holder can still acknowledge the record. Any other end of the attempt drops it, whatever
// attempts remain, and so does the next Open if the session ends first. Until then, the record
// keeps its Entry.SerialKey and its place in Limit.MaxRunning. After Applied, no new attempt of the
// record starts.
//
// Cancel does not wait for the holder. [Queue.LookupRecord] shows whether the record still runs,
// and [Queue.Lookup] what became of it. A dropped or expired record is Applied without a change. An
// acknowledged one returns [ErrConflict], a retired one [ErrRetired], and an absent one
// [ErrNotFound]. Cancellation of ctx after handoff can return Unknown, and Cancel is safe to
// repeat. A handler can cancel its own record with its own context. Cancel returns [ErrUnsupported]
// on sqlite-wal-v1.
func (q *Queue) Cancel(ctx context.Context, id ID) (CancelResult, error) {
	requested := &cancelRequest{}
	result, err := q.changeRecord(ctx, dropCommand, id, requested)
	if err != nil {
		return CancelResult{Decision: result.Decision}, err
	}
	return CancelResult{Decision: result.Decision, Held: requested.held}, nil
}

func (q *Queue) changeRecord(
	ctx context.Context,
	kind commandKind,
	id ID,
	cancel *cancelRequest,
) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	if q.config.Policy.Format != FormatV2 {
		return refused, ErrUnsupported
	}
	slot, err := q.reserve(ctx, &q.ordinary, fixedCharge, false)
	if err != nil {
		return refused, err
	}
	slot.kind, slot.id, slot.cancel = kind, id, cancel
	return q.run(ctx, &q.ordinary, slot)
}

// readRecords returns the records with ids in their order, or ErrNotFound if one is not pending. It
// runs on the coordinator, so nothing changes between the store and the claims.
func (q *Queue) readRecords(ctx context.Context, ids []ID) ([]Record, error) {
	records := make([]Record, 0, len(ids))
	for _, id := range ids {
		record, err := q.opened.storage.readRecord(ctx, id, q.config.Retry.maximum())
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	q.markHeldLocked(records)
	return records, nil
}

// markHeldLocked uses the claims, because the store learns only later that Receive took a record.
func (q *Queue) markHeldLocked(records []Record) {
	places := make(map[ID]int, len(records))
	for place := range records {
		places[records[place].ID] = place
	}
	for index := range q.claims {
		slot := &q.claims[index]
		if !slot.acquired {
			continue
		}
		if place, ok := places[slot.delivery.ID]; ok {
			records[place].Held, records[place].HeldSince = true, slot.heldSince
		}
	}
}

func (s *store) readRecord(
	ctx context.Context,
	id ID,
	sessionMaximum Count,
) (_ Record, err error) {
	encoded := encodeID(id)
	rows, err := s.conn.QueryContext(ctx, lookupRecordQuery, encoded[:])
	if err != nil {
		return Record{}, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Record{}, classifySQLError(err)
		}
		return Record{}, notPending(id)
	}
	record, err := scanRecord(rows, sessionMaximum)
	return record, classifySQLError(err)
}

func scanRecord(rows *sql.Rows, sessionMaximum Count) (Record, error) {
	var id, failed, maximum, failedAt, stateAt, acceptedAt []byte
	var codec sql.RawBytes
	var state int
	var blocking, leaves, stops, canceled bool
	var priority Priority
	var text, limit sql.NullString
	err := rows.Scan(
		&id,
		&state,
		&failed,
		&maximum,
		&failedAt,
		&stateAt,
		&acceptedAt,
		&priority,
		&text,
		&limit,
		&codec,
		&blocking,
		&leaves,
		&stops,
		&canceled,
	)
	if err != nil {
		return Record{}, err
	}
	// Validation already checked the state and these lengths.
	record := Record{
		State:            RecordReady,
		Codec:            string(codec),
		Priority:         priority,
		LimitName:        limit.String,
		Blocking:         blocking,
		LeaveKeyWhenDead: leaves,
		StopsKey:         stops,
		Canceled:         canceled,
		FailedAttempts:   Count(binary.BigEndian.Uint32(failed)),
		MaxAttempts:      cmp.Or(Count(binary.BigEndian.Uint32(maximum)), sessionMaximum),
		LastError:        text.String,
	}
	since, err := decodeTime(stateAt)
	if err != nil {
		return Record{}, err
	}
	switch state {
	case receiptReady:
		record.ReadyAt = since
	case receiptScheduled:
		record.State, record.DueAt = RecordScheduled, since
	case receiptDead:
		record.State, record.DeadAt = RecordDead, since
	case receiptBlocked:
		record.State = RecordBlocked
	}
	if record.FailedAttempts > 0 && !text.Valid {
		record.LastError = interruptedText
	}
	record.ID, err = decodeID(id)
	if err != nil {
		return Record{}, err
	}
	record.AcceptedAt, err = decodeTime(acceptedAt)
	if err != nil {
		return Record{}, err
	}
	record.FailedAt, err = decodeTime(failedAt)
	if err != nil {
		return Record{}, err
	}
	return record, nil
}

// receiptState returns the stored state of an ID that is neither absent nor retired.
func (s *store) receiptState(ctx context.Context, id ID) (int, error) {
	status, err := s.lookupID(ctx, FormatV2, id)
	if err != nil {
		return 0, errors.Join(ErrStorage, err)
	}
	switch status.Kind {
	case StatusRetired:
		return 0, retired(id)
	case StatusAbsent:
		return 0, fmt.Errorf("record %s: %w", id.text(), ErrNotFound)
	}

	encoded := encodeID(id)
	var state int
	err = s.conn.QueryRowContext(ctx, "SELECT state FROM receipts WHERE id=?", encoded[:]).
		Scan(&state)
	if err != nil {
		return 0, errors.Join(ErrStorage, err)
	}
	return state, nil
}

func stateConflict(id ID, state string) error {
	return fmt.Errorf("record %s is %s: %w", id.text(), state, ErrConflict)
}

// A blocked record keeps the time of its acceptance, because a due time would make it scheduled.
const (
	retryReadyQuery = `UPDATE receipts SET state=0,state_at=?4,accept_order=?1
 WHERE id=?2 AND state=?3`
	retryBlockedQuery = `UPDATE receipts SET state=6,state_at=accepted_at,accept_order=?1
 WHERE id=?2 AND state=?3`
)

func (q *Queue) applyRetryNow(
	ctx context.Context,
	slot *command,
	metadata storeMetadata,
) (storeMetadata, error) {
	storage := q.opened.storage
	state, err := storage.receiptState(ctx, slot.id)
	if err != nil {
		return storeMetadata{}, err
	}
	switch state {
	case receiptAcknowledged:
		return storeMetadata{}, stateConflict(slot.id, "acknowledged")
	case receiptDropped:
		return storeMetadata{}, stateConflict(slot.id, "dropped")
	case receiptExpired:
		return storeMetadata{}, stateConflict(slot.id, "expired")
	}
	record, err := storage.readWaiting(ctx, slot.id, state)
	if err != nil {
		return storeMetadata{}, err
	}
	if state == receiptReady {
		if record.started == startCanceled {
			return storeMetadata{}, stateConflict(slot.id, "canceled")
		}
		return metadata, nil
	}
	if state == receiptBlocked {
		if record.failed {
			// Only an earlier RetryNow can have made it blocked, so its retry is already granted.
			return metadata, nil
		}
		return storeMetadata{}, stateConflict(slot.id, "blocked by an earlier one with its serial key")
	}
	if record.attempts == math.MaxUint32 {
		return storeMetadata{}, fmt.Errorf(
			"record %s has %d failed attempts: %w", slot.id.text(), record.attempts, ErrCapacity,
		)
	}

	retried := receiptReady
	if state == receiptDead && record.leaves {
		// Later records may have run, or one may run now, so its old place is gone.
		metadata.lastOrder, err = nextIdentity(metadata.lastOrder)
		if err != nil {
			return storeMetadata{}, err
		}
		order := encodeUint64(metadata.lastOrder)
		record.order = order[:]
		used, err := storage.keyInUse(ctx, record.key)
		if err != nil {
			return storeMetadata{}, errors.Join(ErrStorage, err)
		}
		if used {
			retried = receiptBlocked
		}
	}
	readyAt := storedMillis(time.Now())
	query, arguments := retryReadyQuery, []any{record.order, record.id, state, readyAt[:]}
	if retried == receiptBlocked {
		query, arguments = retryBlockedQuery, arguments[:3]
	}
	err = storage.changeOne(ctx, query, arguments...)
	if err != nil {
		return storeMetadata{}, err
	}
	metadata = metadata.without(record)
	if retried == receiptBlocked {
		metadata.blocked++
		return metadata, nil
	}
	slot.order, slot.priority, slot.limit = record.order, record.priority, record.limit
	return metadata.withReady(record.limit), nil
}

func (q *Queue) applyDrop(
	ctx context.Context,
	slot *command,
	metadata storeMetadata,
) (storeMetadata, error) {
	storage := q.opened.storage
	state, err := storage.receiptState(ctx, slot.id)
	if err != nil {
		return storeMetadata{}, err
	}
	switch state {
	case receiptDropped, receiptExpired:
		return metadata, nil
	case receiptAcknowledged:
		return storeMetadata{}, stateConflict(slot.id, "acknowledged")
	}

	record, err := storage.readWaiting(ctx, slot.id, state)
	if err != nil {
		return storeMetadata{}, err
	}
	slot.priority, slot.limit = record.priority, record.limit
	if state == receiptReady {
		held := q.withdrawReady(slot, record)
		if held && slot.cancel == nil {
			return storeMetadata{}, stateConflict(slot.id, "held by a caller")
		}
		if held {
			return metadata, q.requestCancel(ctx, slot, record)
		}
	}
	return storage.endRecord(ctx, record, receiptDropped, metadata, &slot.promoted)
}

// withdrawReady keeps receivers from a ready record, or reports that a caller holds it. It does so
// before the commit, because a receiver could otherwise acquire the record meanwhile.
func (q *Queue) withdrawReady(slot *command, record waitingRecord) (held bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	index := q.claimLocked(slot.id)
	if index < 0 {
		slot.order = record.order
		return false
	}
	if !q.claims[index].acquired {
		q.removeLoadedLocked(index)
		q.clearClaimLocked(index)
		return false
	}
	// An earlier command of this group can have ended the attempt, and its claim ends after the
	// commit.
	ended := record.started == startNone && q.claims[index].start < slot.sequence
	if ended {
		slot.order = record.order
	}
	return !ended
}

// requestCancel leaves the record to its holder.
func (q *Queue) requestCancel(ctx context.Context, slot *command, record waitingRecord) error {
	slot.cancel.held = true
	if record.started == startCanceled {
		return nil
	}
	return q.opened.storage.changeOne(
		ctx,
		"UPDATE receipts SET started=2 WHERE id=? AND state=0 AND started IN (0,1)",
		record.id,
	)
}

// markCanceledLocked runs after the commit. A later command of the same group can end the claim.
func (q *Queue) markCanceledLocked(slot *command) {
	if slot.cancel == nil || !slot.cancel.held {
		return
	}
	held := &q.claims[q.claimLocked(slot.id)]
	if !held.canceled {
		held.canceled, slot.cancel.closing = true, held.delivery.canceled
	}
}

// dropCanceled ends the canceled record of an attempt that did not succeed.
func (q *Queue) dropCanceled(
	ctx context.Context,
	slot *command,
	attempt currentAttempt,
	metadata storeMetadata,
) (storeMetadata, error) {
	record := waitingRecord{
		keyChoice: attempt.keyChoice, id: slot.token.bytes[24:48], state: receiptReady,
		failed: attempt.Attempt > 1, limit: attempt.limit,
	}
	return q.opened.storage.endRecord(ctx, record, receiptDropped, metadata, &slot.promoted)
}

// waitingRecord is a pending record that retries, drops, expires, or ends with its attempt.
type waitingRecord struct {
	keyChoice
	id     []byte
	state  int
	failed bool
	limit  limitNumber
	// Only readWaiting sets the rest.
	order    []byte
	attempts uint32
	priority Priority
	started  int
}

// readWaiting requires a pending record in state.
func (s *store) readWaiting(ctx context.Context, id ID, state int) (waitingRecord, error) {
	encoded := encodeID(id)
	record := waitingRecord{id: encoded[:], state: state}
	var failed, key []byte
	err := s.conn.QueryRowContext(
		ctx,
		`SELECT accept_order,failed_attempts,serial_key,leaves_key,priority,limit_number,started
 FROM receipts WHERE id=?`,
		record.id,
	).Scan(
		&record.order,
		&failed,
		&key,
		&record.leaves,
		&record.priority,
		&record.limit,
		&record.started,
	)
	if err != nil {
		return waitingRecord{}, errors.Join(ErrStorage, err)
	}
	record.attempts = binary.BigEndian.Uint32(failed)
	record.failed = record.attempts > 0
	record.key, err = decodeSerialKey(key)
	return record, err
}

// endRecord drops or expires a record and keeps its receipt. If the record blocked others, it
// promotes the next one and adds that to promoted.
func (s *store) endRecord(
	ctx context.Context,
	record waitingRecord,
	end int,
	metadata storeMetadata,
	promoted *promotions,
) (storeMetadata, error) {
	counts, err := s.countsWithout(ctx, record.id, metadata.counts)
	if err != nil {
		return storeMetadata{}, err
	}
	finishedAt := storedMillis(ceilMillis(time.Now()))
	err = s.changeOne(
		ctx,
		`UPDATE receipts SET state=?,failed_attempts=NULL,max_attempts=NULL,failed_at=NULL,
 state_at=?,started=NULL,`+withoutChoices+`
 WHERE id=? AND state=?`,
		end,
		finishedAt[:],
		record.id,
		record.state,
	)
	if err != nil {
		return storeMetadata{}, err
	}
	if err := s.deleteWork(ctx, record.id, record.failed); err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	metadata.counts = counts
	metadata = metadata.without(record).withoutPending(record.limit)
	return promoted.promoteNext(ctx, s, record.key, metadata)
}

// limitCounts counts all pending records of a limit, and of these the ready ones and the scheduled
// ones that failed before. Only for a limit that the session does not have does anything read
// retrying. It is still kept for each limit, so that all records follow the same rules and the
// counts equal those of a validation.
type limitCounts struct{ pending, ready, retrying Count }

// withPending counts a new record. The counts of its state come on top.
func (m storeMetadata) withPending(limit limitNumber) storeMetadata {
	if limit != 0 {
		m.limited[limit].pending++
	}
	return m
}

// withoutPending removes a record that ended.
func (m storeMetadata) withoutPending(limit limitNumber) storeMetadata {
	if limit != 0 {
		m.limited[limit].pending--
	}
	return m
}

// withReady counts a record that became ready. Only those with a limit have a count.
func (m storeMetadata) withReady(limit limitNumber) storeMetadata {
	if limit != 0 {
		m.limited[limit].ready++
	}
	return m
}

// withRetry counts a scheduled record that failed before.
func (m storeMetadata) withRetry(limit limitNumber) storeMetadata {
	m.retries.Scheduled++
	if limit != 0 {
		m.limited[limit].retrying++
	}
	return m
}

// withDead counts a record that became dead.
func (m storeMetadata) withDead(choice keyChoice) storeMetadata {
	m.retries.Dead++
	m.stoppedKeys += choice.stopped()
	return m
}

// without removes a waiting record from the counts of its state.
func (m storeMetadata) without(record waitingRecord) storeMetadata {
	if record.state == receiptDead {
		m.retries.Dead--
		m.stoppedKeys -= record.stopped()
		return m
	}
	return m.withoutWaiting(record.state, record.failed, record.limit)
}

// withoutWaiting removes a record that is not dead from the counts of its state.
func (m storeMetadata) withoutWaiting(state int, failed bool, limit limitNumber) storeMetadata {
	switch {
	case state == receiptReady && limit != 0:
		m.limited[limit].ready--
	case state == receiptReady:
	case state == receiptBlocked:
		m.blocked--
	case failed:
		m.retries.Scheduled--
		if limit != 0 {
			m.limited[limit].retrying--
		}
	default:
		m.delayed--
	}
	return m
}
