package durable

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"time"
)

const recoveryBatch = 256

const recoverQuery = `SELECT limit_number,priority,accept_order,id,failed_attempts,max_attempts,
 serial_key,frees_serial_key,started=2 FROM receipts
 WHERE state=0 AND started IN (1,2) AND (limit_number,priority,accept_order,id)>(?,?,?,?)
 ORDER BY limit_number,priority,accept_order,id LIMIT ?`

type interruptedRecord struct {
	keyChoice
	limit           limitNumber
	priority        Priority
	order, id       []byte
	failed, maximum Count
	canceled        bool
}

// recoverAttempts counts the attempts that earlier sessions left unresolved, and drops the records
// among them that were canceled. Each batch is complete on its own, so an interrupted recovery
// counts nothing twice.
func (s *validatedStore) recoverAttempts(ctx context.Context, config Config) error {
	checkpointBlocked := false
	// Empty BLOBs precede every key.
	after := interruptedRecord{priority: PriorityLow, order: []byte{}, id: []byte{}}
	for {
		records, err := s.storage.findInterrupted(ctx, after, config.Retry.maximum())
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}

		if err := s.settleBatch(context.WithoutCancel(ctx), records); err != nil {
			return err
		}
		if err := cancellation(ctx); err != nil {
			return err
		}
		if !checkpointBlocked {
			checkpointBlocked, err = s.checkpointLargeWAL(ctx, config)
			if err != nil {
				return err
			}
		}
		if len(records) < recoveryBatch {
			return nil
		}
		after = records[len(records)-1]
	}
}

func (s *validatedStore) checkpointLargeWAL(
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

func (s *store) findInterrupted(
	ctx context.Context,
	after interruptedRecord,
	sessionMaximum Count,
) (_ []interruptedRecord, err error) {
	rows, err := s.conn.QueryContext(
		ctx,
		recoverQuery,
		after.limit,
		after.priority,
		after.order,
		after.id,
		recoveryBatch,
	)
	if err != nil {
		return nil, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	var records []interruptedRecord
	for rows.Next() {
		var record interruptedRecord
		var failed, maximum, key []byte
		err := rows.Scan(
			&record.limit,
			&record.priority,
			&record.order,
			&record.id,
			&failed,
			&maximum,
			&key,
			&record.freesKey,
			&record.canceled,
		)
		if err != nil {
			return nil, classifySQLError(err)
		}
		// Validation already checked these lengths.
		record.failed = Count(binary.BigEndian.Uint32(failed))
		record.maximum = cmp.Or(Count(binary.BigEndian.Uint32(maximum)), sessionMaximum)
		record.key, err = decodeSerialKey(key)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, classifySQLError(rows.Err())
}

func (s *validatedStore) settleBatch(ctx context.Context, records []interruptedRecord) error {
	if err := s.storage.begin(ctx, Synchronized); err != nil {
		return err
	}
	metadata := s.metadata
	// Open searches all ready and scheduled records later, so nothing needs these.
	var promoted promotions
	var canceled uint64
	for _, record := range records {
		if record.canceled {
			ending := waitingRecord{
				keyChoice: record.keyChoice, id: record.id, state: receiptReady,
				failed: record.failed > 0, limit: record.limit,
			}
			var err error
			metadata, err = s.storage.endRecord(ctx, ending, receiptDropped, metadata, &promoted)
			if err != nil {
				return errors.Join(err, s.storage.rollbackBeforeCommit(ctx))
			}
			canceled++
			continue
		}
		dead, err := s.storage.settleRecord(ctx, record)
		if err != nil {
			return errors.Join(err, s.storage.rollbackBeforeCommit(ctx))
		}
		metadata = metadata.withoutWaiting(receiptReady, record.failed > 0, record.limit)
		if dead {
			metadata = metadata.withDead(record.keyChoice)
			metadata, err = promoted.promoteNext(ctx, s.storage, record.key, metadata)
			if err != nil {
				return errors.Join(err, s.storage.rollbackBeforeCommit(ctx))
			}
		} else {
			metadata = metadata.withRetry(record.limit)
		}
	}
	if canceled > 0 {
		if err := s.storage.writeSubmitMetadata(ctx, metadata); err != nil {
			return errors.Join(ErrStorage, err, s.storage.rollbackBeforeCommit(ctx))
		}
	}
	if _, err := s.storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	dead := uint64(metadata.retries.Dead - s.metadata.retries.Dead)
	s.recovered.Retried += uint64(len(records)) - dead - canceled
	s.recovered.Dead += dead
	s.recovered.Canceled += canceled
	s.metadata = metadata
	return nil
}

func (s *store) settleRecord(
	ctx context.Context,
	record interruptedRecord,
) (dead bool, err error) {
	now := time.Now()
	failed := record.failed + 1
	dead = failed >= record.maximum
	var dueAt time.Time
	if !dead {
		dueAt = ceilMillis(now.Add(defaultRetryDelay(failed)))
	}
	if err := s.failAttempt(ctx, record.id, failed, record.maximum, now, dueAt); err != nil {
		return false, err
	}
	// A failed attempt without an error row was interrupted.
	if _, err := s.conn.ExecContext(ctx, "DELETE FROM failures WHERE id=?", record.id); err != nil {
		return false, errors.Join(ErrStorage, err)
	}
	return dead, nil
}
