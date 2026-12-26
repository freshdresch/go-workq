package durable

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"time"
)

const recoveryBatch = 256

// Stored counts are big-endian, so SQLite compares them in numeric order.
const usedUpCondition = `failed_attempts>=
 CASE max_attempts WHEN zeroblob(4) THEN ?3 ELSE max_attempts END`

const recoverReadyQuery = `SELECT accept_order,id,state,failed_attempts,max_attempts,started
 FROM receipts WHERE state=0 AND (accept_order,id)>(?1,?2) AND (started=1 OR ` +
	usedUpCondition + `) ORDER BY accept_order,id LIMIT ?4`

// The query repeats the condition of failure_order, or SQLite does not use that index.
const recoverScheduledQuery = `SELECT accept_order,id,state,failed_attempts,max_attempts,started
 FROM receipts WHERE state=2 AND state IN (2,3) AND failed_attempts>zeroblob(4)
 AND id>?2 AND ` + usedUpCondition + ` ORDER BY id LIMIT ?4`

// recoveredRecord is a record with an unresolved attempt or with none left.
type recoveredRecord struct {
	order, id       []byte
	state           int
	failed, maximum Count
	started         bool
}

// recoverAttempts settles what earlier sessions left. Each batch is complete on its own, so
// an interrupted recovery counts nothing twice.
func (s *validatedStore) recoverAttempts(
	ctx context.Context,
	config Config,
	readyAttempts bool,
) error {
	walks := []struct {
		query  string
		needed bool
	}{
		{recoverReadyQuery, readyAttempts},
		{recoverScheduledQuery, s.metadata.retries.Scheduled > 0},
	}
	maximum := config.Retry.maximum()
	checkpointBlocked := false
	for _, walk := range walks {
		// Empty BLOBs precede every key.
		after := recoveredRecord{order: []byte{}, id: []byte{}}
		for walk.needed {
			records, err := s.storage.findRecoverable(ctx, walk.query, after, maximum)
			if err != nil {
				return err
			}
			if len(records) == 0 {
				break
			}
			if err := s.settleBatch(context.WithoutCancel(ctx), records); err != nil {
				return err
			}
			if err := cancellation(ctx); err != nil {
				return err
			}
			if !checkpointBlocked {
				checkpointBlocked, err = s.checkpointRecovery(ctx, config)
				if err != nil {
					return err
				}
			}
			after = records[len(records)-1]
		}
	}
	return nil
}

func (s *validatedStore) checkpointRecovery(
	ctx context.Context,
	config Config,
) (blocked bool, err error) {
	wal, err := s.offlineWALBytes()
	if err != nil {
		return false, errors.Join(ErrStorage, err)
	}
	if wal < config.Runtime.SQLite.CheckpointTrigger {
		return false, nil
	}
	err = s.offlineCheckpoint(context.WithoutCancel(ctx))
	if errors.Is(err, ErrStorage) {
		return false, err
	}
	return err != nil, nil
}

func (s *store) findRecoverable(
	ctx context.Context,
	query string,
	after recoveredRecord,
	sessionMaximum Count,
) (_ []recoveredRecord, err error) {
	encoded := binary.BigEndian.AppendUint32(nil, uint32(sessionMaximum))
	rows, err := s.conn.QueryContext(ctx, query, after.order, after.id, encoded, recoveryBatch)
	if err != nil {
		return nil, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	var records []recoveredRecord
	for rows.Next() {
		var record recoveredRecord
		var failed, maximum []byte
		if err := rows.Scan(
			&record.order,
			&record.id,
			&record.state,
			&failed,
			&maximum,
			&record.started,
		); err != nil {
			return nil, classifySQLError(err)
		}
		// Validation already checked these lengths.
		record.failed = Count(binary.BigEndian.Uint32(failed))
		record.maximum = cmp.Or(Count(binary.BigEndian.Uint32(maximum)), sessionMaximum)
		records = append(records, record)
	}
	return records, classifySQLError(rows.Err())
}

func (s *validatedStore) settleBatch(ctx context.Context, records []recoveredRecord) error {
	if err := s.storage.begin(ctx, Synchronized); err != nil {
		return err
	}
	retries := s.metadata.retries
	var interrupted, dead uint64
	for _, record := range records {
		state, err := s.storage.settleRecord(ctx, record)
		if err != nil {
			return errors.Join(err, s.storage.rollbackBeforeCommit(ctx))
		}
		if record.started {
			interrupted++
		}
		if record.state == receiptScheduled {
			retries.Scheduled--
		}
		if state == receiptScheduled {
			retries.Scheduled++
		} else {
			retries.Dead++
			dead++
		}
	}
	if _, err := s.storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	s.metadata.retries = retries
	s.interrupted += interrupted
	s.dead += dead
	return nil
}

func (s *store) settleRecord(ctx context.Context, record recoveredRecord) (state int, err error) {
	now := time.Now()
	if !record.started {
		deadAt := storedMillis(ceilMillis(now))
		return receiptDead, s.changeOne(
			ctx,
			"UPDATE receipts SET state=3,state_at=? WHERE id=? AND state=?",
			deadAt[:],
			record.id,
			record.state,
		)
	}

	failed := record.failed + 1
	var dueAt time.Time
	state = receiptDead
	if failed < record.maximum {
		state = receiptScheduled
		dueAt = ceilMillis(now.Add(defaultRetryDelay(failed)))
	}
	if err := s.failAttempt(ctx, record.id, failed, now, dueAt); err != nil {
		return 0, err
	}
	// A failed attempt without an error row was interrupted.
	if _, err := s.conn.ExecContext(ctx, "DELETE FROM failures WHERE id=?", record.id); err != nil {
		return 0, errors.Join(ErrStorage, err)
	}
	return state, nil
}
