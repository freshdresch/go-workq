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
 r.state<>6 AND EXISTS(SELECT 1 FROM receipts b
 WHERE b.serial_key=r.serial_key AND b.accept_order>r.accept_order)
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
// still run, so the caller must not touch what it writes.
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

// RetryNow makes a scheduled or dead record ready and keeps its failed attempts and last error.
// A record with no attempts left runs once more and keeps its maximum. At the largest count of
// failed attempts, RetryNow returns [ErrCapacity]. A ready or held record is Applied without a
// change. A blocked, acknowledged, dropped, or expired record returns [ErrConflict], a retired one
// [ErrRetired], and an absent one [ErrNotFound]. RetryNow works after StopAdmission. Cancellation
// after handoff can return Unknown. Check that with [Queue.LookupRecord], because repeating
// RetryNow can grant another attempt. It returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) RetryNow(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, retryNowCommand, id)
}

// Drop gives up on a pending record that no caller holds. It deletes the payload and the error, and
// keeps the receipt, so submitting the same entry again changes nothing. After Applied, no Receive
// returns the record. If the record blocked another one, that one takes its place. If submissions
// were skipped because of the record, Drop withdraws them too. A dropped or expired record is
// Applied without a change. A record that a caller holds or that was acknowledged returns
// [ErrConflict], a retired one [ErrRetired], and an absent one [ErrNotFound]. Cancellation after
// handoff can return Unknown, and Drop is safe to repeat. If RetryNow follows a Fail or Snooze of
// the same record before that has returned, Drop can return ErrConflict although nobody holds the
// record. Repeat it then. Drop returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) Drop(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, dropCommand, id)
}

func (q *Queue) changeRecord(ctx context.Context, kind commandKind, id ID) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	if q.config.Policy.Format != FormatV2 {
		return refused, ErrUnsupported
	}
	slot, err := q.reserve(ctx, &q.ordinary, fixedCharge, false)
	if err != nil {
		return refused, err
	}
	slot.kind, slot.id = kind, id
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
	var blocking bool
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
	)
	if err != nil {
		return Record{}, err
	}
	// Validation already checked the state and these lengths.
	record := Record{
		State:          RecordReady,
		Codec:          string(codec),
		Priority:       priority,
		LimitName:      limit.String,
		Blocking:       blocking,
		FailedAttempts: Count(binary.BigEndian.Uint32(failed)),
		MaxAttempts:    cmp.Or(Count(binary.BigEndian.Uint32(maximum)), sessionMaximum),
		LastError:      text.String,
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
	case receiptReady:
		return metadata, nil
	case receiptAcknowledged:
		return storeMetadata{}, stateConflict(slot.id, "acknowledged")
	case receiptDropped:
		return storeMetadata{}, stateConflict(slot.id, "dropped")
	case receiptExpired:
		return storeMetadata{}, stateConflict(slot.id, "expired")
	case receiptBlocked:
		return storeMetadata{}, stateConflict(slot.id, "blocked by an earlier one with its serial key")
	}

	id := encodeID(slot.id)
	var order, failed []byte
	var priority Priority
	var limit limitNumber
	err = storage.conn.QueryRowContext(ctx,
		"SELECT accept_order,failed_attempts,priority,limit_number FROM receipts WHERE id=?", id[:]).
		Scan(&order, &failed, &priority, &limit)
	if err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	attempts := binary.BigEndian.Uint32(failed)
	if attempts == math.MaxUint32 {
		return storeMetadata{}, fmt.Errorf(
			"record %s has %d failed attempts: %w", slot.id.text(), attempts, ErrCapacity,
		)
	}
	readyAt := storedMillis(time.Now())
	err = storage.changeOne(
		ctx,
		"UPDATE receipts SET state=0,state_at=? WHERE id=? AND state=?",
		readyAt[:],
		id[:],
		state,
	)
	if err != nil {
		return storeMetadata{}, err
	}
	slot.order, slot.priority, slot.limit = order, priority, limit
	return metadata.withoutWaiting(state, attempts > 0, limit).withReady(limit), nil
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

	id := encodeID(slot.id)
	record := waitingRecord{id: id[:], state: state}
	var order, encodedKey []byte
	err = storage.conn.QueryRowContext(
		ctx,
		`SELECT accept_order,failed_attempts>zeroblob(4),serial_key,priority,limit_number
 FROM receipts WHERE id=?`,
		id[:],
	).Scan(&order, &record.failed, &encodedKey, &slot.priority, &record.limit)
	if err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	slot.limit = record.limit
	record.key, err = decodeSerialKey(encodedKey)
	if err != nil {
		return storeMetadata{}, err
	}
	if state == receiptReady {
		if err := q.withdrawReady(slot, order); err != nil {
			return storeMetadata{}, err
		}
	}
	return storage.endRecord(ctx, record, receiptDropped, metadata, &slot.promoted)
}

// withdrawReady keeps receivers from a ready record, or returns ErrConflict if one acquired it.
// It does so before the commit, because a receiver could otherwise acquire the record meanwhile.
func (q *Queue) withdrawReady(slot *command, order []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	index := q.claimLocked(slot.id)
	if index < 0 {
		slot.order = order
		return nil
	}
	if q.claims[index].acquired {
		return stateConflict(slot.id, "held by a caller")
	}
	q.removeLoadedLocked(index)
	q.clearClaimLocked(index)
	return nil
}

// waitingRecord is a pending record that no caller holds.
type waitingRecord struct {
	id     []byte
	state  int
	failed bool
	key    serialKey
	limit  limitNumber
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
 state_at=?,started=NULL,serial_key=NULL,priority=0,absorbs_equal=0,limit_number=0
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
	metadata = metadata.withoutWaiting(record.state, record.failed, record.limit)
	return promoted.promoteNext(ctx, s, record.key, metadata)
}

// limitCounts counts the ready records of a limit and the scheduled ones that failed before. Only
// for a limit that the session does not have does anything read retrying. It is still kept for each
// limit, so that all records follow the same rules and the counts equal those of a validation.
type limitCounts struct{ ready, retrying Count }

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

// withoutWaiting removes a record from the counts of its kind.
func (m storeMetadata) withoutWaiting(state int, failed bool, limit limitNumber) storeMetadata {
	switch {
	case state == receiptReady && limit != 0:
		m.limited[limit].ready--
	case state == receiptReady:
	case state == receiptBlocked:
		m.blocked--
	case state == receiptDead:
		m.retries.Dead--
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
