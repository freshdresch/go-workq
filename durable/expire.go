package durable

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const expiryBatch = 256

const findExpiredQuery = `SELECT id,serial_key,frees_serial_key,limit_number FROM receipts
 WHERE state=3 AND state IN (2,3) AND state_at<=? ORDER BY state_at,id LIMIT ?`

func (q *Queue) refreshOldestDead(ctx context.Context) error {
	var oldest time.Time
	if q.opened.metadata.retries.Dead > 0 {
		var err error
		oldest, err = q.opened.storage.earliestStateAt(ctx, receiptDead)
		if err != nil {
			return err
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	q.oldestDead = oldest
	// The old time may have held back the end of a drain.
	q.signalLocked()
	return nil
}

// expectDeadLocked ignores a zero time, which a scheduled record has.
func (q *Queue) expectDeadLocked(deadAt time.Time) {
	if deadAt.IsZero() {
		return
	}
	if q.oldestDead.IsZero() || deadAt.Before(q.oldestDead) {
		q.oldestDead = deadAt
	}
}

// nextExpiry returns when the longest-dead record expires, or zero if none does. It uses the period
// in the snapshot, because only the coordinator can read opened.metadata.
func (q *Queue) nextExpiry() time.Time { return q.expiryOf(q.oldestDead) }

// expiryOf returns zero for a zero time and in a session that expires nothing.
func (q *Queue) expiryOf(deadAt time.Time) time.Time {
	retention := q.snapshot.Store.DeadRetention
	if q.config.PauseRetention || retention < 0 || deadAt.IsZero() {
		return time.Time{}
	}
	return deadAt.Add(retention)
}

func (q *Queue) expiryDue(now time.Time) bool {
	next := q.nextExpiry()
	return !next.IsZero() && !now.Before(next)
}

// expireDeadRecords expires one batch of dead records.
func (q *Queue) expireDeadRecords(ctx context.Context) error {
	// The last batch, RetryNow, or Drop may have taken the record that made this turn due.
	if err := q.refreshOldestDead(ctx); err != nil {
		return err
	}
	now := time.Now()
	if !q.expiryDue(now) {
		return nil
	}

	var promoted promotions
	return q.commitMaintenance(
		ctx,
		q.config.Durability,
		func() (storeMetadata, error) {
			cutoff := now.Add(-q.opened.metadata.effectiveRetention().dead)
			return q.expireThrough(ctx, cutoff, &promoted)
		},
		func(previous storeMetadata) {
			expired := previous.retries.Dead - q.opened.metadata.retries.Dead
			q.addCounterLocked(&q.snapshot.Outcomes.Expired, uint64(expired))
			q.publishPromotionsLocked(promoted)
		},
	)
}

// expireThrough expires the records that died at or before cutoff, oldest first, within one batch.
// It adds the records that took their places to promoted.
func (q *Queue) expireThrough(
	ctx context.Context,
	cutoff time.Time,
	promoted *promotions,
) (storeMetadata, error) {
	storage := q.opened.storage
	records, err := storage.findExpired(ctx, cutoff)
	if err != nil {
		return storeMetadata{}, err
	}
	metadata := q.opened.metadata
	before := metadata.counts.PendingPayload
	for _, dead := range records {
		metadata, err = storage.endRecord(ctx, dead, receiptExpired, metadata, promoted)
		if err != nil {
			return storeMetadata{}, err
		}
		if before-metadata.counts.PendingPayload >= q.config.Runtime.Group.Encoded {
			break
		}
	}
	return metadata, nil
}

func (s *store) findExpired(
	ctx context.Context,
	cutoff time.Time,
) (records []waitingRecord, err error) {
	latest := storedMillis(cutoff)
	rows, err := s.conn.QueryContext(ctx, findExpiredQuery, latest[:], expiryBatch)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		record := waitingRecord{state: receiptDead, failed: true}
		var encodedKey []byte
		if err := rows.Scan(&record.id, &encodedKey, &record.freesKey, &record.limit); err != nil {
			return nil, err
		}
		record.key, err = decodeSerialKey(encodedKey)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func scanIDs(rows *sql.Rows) (ids [][]byte, err error) {
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
