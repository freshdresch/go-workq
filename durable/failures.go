package durable

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// attemptRecordCharge covers one AttemptRecord with the longest error text.
const attemptRecordCharge Bytes = 2048

const interruptedText = "attempt interrupted"

const attemptRecordColumns = `SELECT r.id,r.state,r.failed_attempts,r.max_attempts,r.failed_at,
 r.state_at,r.accepted_at,f.error FROM receipts r LEFT JOIN failures f ON f.id=r.id`

const lookupAttemptsQuery = attemptRecordColumns + ` WHERE r.id=? AND r.state IN (0,2,3) LIMIT 1`

// The query repeats the condition of failure_order, or SQLite does not use that index.
const listFailuresQuery = attemptRecordColumns +
	` WHERE r.state=? AND r.state IN (2,3) AND r.failed_attempts>zeroblob(4) AND r.id>?
 ORDER BY r.id LIMIT ?`

// failureRead is the part of a command that only LookupAttempts and ListFailures use. The
// coordinator owns it from the handoff until the command finishes.
type failureRead struct {
	query     string
	arguments []any
	records   []AttemptRecord
}

// LookupAttempts returns the attempts of a record that is ready, scheduled, or dead, and
// [ErrNotFound] for any other. It runs after every earlier command, like [Queue.Lookup]. It
// returns [ErrInvalidInput] if RuntimeConfig.Ordinary.Retained is below 2,304 bytes, and
// [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) LookupAttempts(ctx context.Context, id ID) (AttemptRecord, error) {
	encoded := encodeID(id)
	records, err := q.readFailures(ctx, lookupAttemptsQuery, 1, encoded[:])
	if err != nil {
		return AttemptRecord{}, err
	}
	if len(records) == 0 {
		return AttemptRecord{}, ErrNotFound
	}
	return records[0], nil
}

// ListFailures returns one page of scheduled or dead records in ID order. It leaves out scheduled
// records that never failed. To get the next page, set query.After to the last ID. A limit whose
// results do not fit in RuntimeConfig.Ordinary returns [ErrInvalidInput]. It returns
// [ErrUnsupported] on sqlite-wal-v1. A separate tool that opens the store to call this should set
// Config.PauseRetention, so that no dead record expires.
func (q *Queue) ListFailures(ctx context.Context, query FailureQuery) ([]AttemptRecord, error) {
	state := receiptScheduled
	if query.State == RecordDead {
		state = receiptDead
	}
	listable := query.State == RecordScheduled || query.State == RecordDead
	if !listable || query.Limit <= 0 {
		return nil, ErrInvalidInput
	}
	// The empty BLOB precedes every ID.
	after := []byte{}
	if query.After != nil {
		encoded := encodeID(*query.After)
		after = encoded[:]
	}
	return q.readFailures(ctx, listFailuresQuery, query.Limit, state, after, query.Limit)
}

func (q *Queue) readFailures(
	ctx context.Context,
	query string,
	limit int,
	arguments ...any,
) ([]AttemptRecord, error) {
	if q.config.Policy.Profile != profileSQLiteWALV2 {
		return nil, ErrUnsupported
	}
	charge, err := checkedMultiply(Bytes(limit), attemptRecordCharge)
	if err != nil {
		return nil, err
	}
	charge, err = checkedAdd(commandBase, charge)
	if err != nil {
		return nil, err
	}
	slot, err := q.reserve(ctx, &q.ordinary, charge, false)
	if err != nil {
		return nil, err
	}
	read := &failureRead{query: query, arguments: arguments}
	slot.kind, slot.read = readFailuresCommand, read
	if _, err := q.run(ctx, &q.ordinary, slot); err != nil {
		return nil, err
	}
	return read.records, nil
}

// RetryNow makes a scheduled or dead record ready and keeps its failed attempts and last error.
// A record with no attempts left runs once more and keeps its maximum. At the largest count of
// failed attempts, RetryNow returns [ErrCapacity]. A ready or claimed record is Applied without a
// change. An acknowledged, dropped, or expired record returns [ErrConflict], a retired one
// [ErrRetired], and an absent one [ErrNotFound]. RetryNow works after StopAdmission. Cancellation
// after handoff can return Unknown. Check that with [Queue.LookupAttempts], because repeating
// RetryNow can grant another attempt. It returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) RetryNow(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, retryNowCommand, id)
}

// Drop gives up on a pending record that no caller holds. It deletes the payload and the error,
// and keeps the receipt, so submitting the same entry again changes nothing. After Applied, no
// Receive returns the record. A dropped or expired record is Applied without a change. A record
// that a caller holds or that was acknowledged returns [ErrConflict], a retired one [ErrRetired],
// and an absent one [ErrNotFound]. Cancellation after handoff can return Unknown, and Drop is
// safe to repeat. If RetryNow follows a Fail or Snooze of the same record before that has returned,
// Drop can return ErrConflict although nobody holds the record. Repeat it then. Drop returns
// [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) Drop(ctx context.Context, id ID) (CommitResult, error) {
	return q.changeRecord(ctx, dropCommand, id)
}

func (q *Queue) changeRecord(ctx context.Context, kind commandKind, id ID) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	if q.config.Policy.Profile != profileSQLiteWALV2 {
		return refused, ErrUnsupported
	}
	slot, err := q.reserve(ctx, &q.ordinary, fixedCharge, false)
	if err != nil {
		return refused, err
	}
	slot.kind, slot.id = kind, id
	return q.run(ctx, &q.ordinary, slot)
}

func (s *store) readAttempts(
	ctx context.Context,
	read *failureRead,
	sessionMaximum Count,
) (records []AttemptRecord, err error) {
	rows, err := s.conn.QueryContext(ctx, read.query, read.arguments...)
	if err != nil {
		return nil, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	for rows.Next() {
		record, err := scanAttempts(rows, sessionMaximum)
		if err != nil {
			return nil, classifySQLError(err)
		}
		records = append(records, record)
	}
	return records, classifySQLError(rows.Err())
}

func scanAttempts(rows *sql.Rows, sessionMaximum Count) (AttemptRecord, error) {
	var id, failed, maximum, failedAt, stateAt, acceptedAt []byte
	var state int
	var text sql.NullString
	err := rows.Scan(&id, &state, &failed, &maximum, &failedAt, &stateAt, &acceptedAt, &text)
	if err != nil {
		return AttemptRecord{}, err
	}
	// Validation already checked the state and these lengths.
	record := AttemptRecord{
		State:          RecordReady,
		FailedAttempts: Count(binary.BigEndian.Uint32(failed)),
		MaxAttempts:    cmp.Or(Count(binary.BigEndian.Uint32(maximum)), sessionMaximum),
		LastError:      text.String,
	}
	since, err := decodeTime(stateAt)
	if err != nil {
		return AttemptRecord{}, err
	}
	switch state {
	case receiptReady:
		record.ReadyAt = since
	case receiptScheduled:
		record.State, record.DueAt = RecordScheduled, since
	case receiptDead:
		record.State, record.DeadAt = RecordDead, since
	}
	if record.FailedAttempts > 0 && !text.Valid {
		record.LastError = interruptedText
	}
	record.ID, err = decodeID(id)
	if err != nil {
		return AttemptRecord{}, err
	}
	record.AcceptedAt, err = decodeTime(acceptedAt)
	if err != nil {
		return AttemptRecord{}, err
	}
	record.FailedAt, err = decodeTime(failedAt)
	if err != nil {
		return AttemptRecord{}, err
	}
	return record, nil
}

// receiptState returns the stored state of an ID that is neither absent nor retired.
func (s *store) receiptState(ctx context.Context, id ID) (int, error) {
	status, err := s.lookupID(ctx, profileSQLiteWALV2, id)
	if err != nil {
		return 0, errors.Join(ErrStorage, err)
	}
	switch status.Kind {
	case Retired:
		return 0, retired(id)
	case Absent:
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
	}

	id := encodeID(slot.id)
	var order, failed []byte
	err = storage.conn.QueryRowContext(ctx,
		"SELECT accept_order,failed_attempts FROM receipts WHERE id=?", id[:]).
		Scan(&order, &failed)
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
	slot.order = order
	return metadata.withoutWaiting(state, attempts > 0), nil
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
	var order []byte
	err = storage.conn.QueryRowContext(ctx,
		"SELECT accept_order,failed_attempts>zeroblob(4) FROM receipts WHERE id=?", id[:]).
		Scan(&order, &record.failed)
	if err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	if state == receiptReady {
		if err := q.withdrawReady(slot, order); err != nil {
			return storeMetadata{}, err
		}
	}
	return storage.endRecord(ctx, record, receiptDropped, metadata)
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
	return q.withdrawClaimLocked(index)
}

// waitingRecord is a pending record that no caller holds.
type waitingRecord struct {
	id     []byte
	state  int
	failed bool
}

// endRecord drops or expires a record and keeps its receipt.
func (s *store) endRecord(
	ctx context.Context,
	record waitingRecord,
	end int,
	metadata storeMetadata,
) (storeMetadata, error) {
	counts, err := s.countsWithout(ctx, record.id, metadata.counts)
	if err != nil {
		return storeMetadata{}, err
	}
	finishedAt := storedMillis(ceilMillis(time.Now()))
	err = s.changeOne(
		ctx,
		`UPDATE receipts SET state=?,failed_attempts=NULL,max_attempts=NULL,failed_at=NULL,
 state_at=?,started=NULL WHERE id=? AND state=?`,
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
	return metadata.withoutWaiting(record.state, record.failed), nil
}

// withoutWaiting removes a record from the count of its kind. Ready records have none.
func (m storeMetadata) withoutWaiting(state int, failed bool) storeMetadata {
	switch {
	case state == receiptReady:
	case state == receiptDead:
		m.retries.Dead--
	case failed:
		m.retries.Scheduled--
	default:
		m.delayed--
	}
	return m
}
