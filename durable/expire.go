package durable

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	defaultDeadRetention = 7 * 24 * time.Hour
	expiryBatch          = 256
)

const findExpiredQuery = `SELECT id FROM receipts
 WHERE state=3 AND state IN (2,3) AND state_at<=? ORDER BY state_at,id LIMIT ?`

// deadRetention is negative when dead records never expire.
func (c RetryConfig) deadRetention() time.Duration {
	return cmp.Or(c.DeadRetention, defaultDeadRetention)
}

func (q *Queue) refreshOldestDead(ctx context.Context) (err error) {
	q.oldestDead = time.Time{}
	if q.opened.metadata.retries.Dead == 0 {
		return nil
	}
	q.oldestDead, err = q.opened.storage.earliestStateAt(ctx, receiptDead)
	return err
}

// expectDead ignores a zero time, which a scheduled record has.
func (q *Queue) expectDead(deadAt time.Time) {
	if deadAt.IsZero() {
		return
	}
	if q.oldestDead.IsZero() || deadAt.Before(q.oldestDead) {
		q.oldestDead = deadAt
	}
}

func (q *Queue) expiryDue(now time.Time) bool {
	retention := q.config.Retry.deadRetention()
	if retention < 0 || q.oldestDead.IsZero() {
		return false
	}
	return !now.Before(q.oldestDead.Add(retention))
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

	return q.commitMaintenance(
		ctx,
		func() (storeMetadata, error) {
			return q.expireThrough(ctx, now.Add(-q.config.Retry.deadRetention()))
		},
		func(previous storeMetadata) {
			expired := previous.retries.Dead - q.opened.metadata.retries.Dead
			q.addCounterLocked(&q.snapshot.Outcomes.Expired, uint64(expired))
		},
	)
}

// expireThrough expires the records that died at or before cutoff, oldest first, within one batch.
func (q *Queue) expireThrough(ctx context.Context, cutoff time.Time) (storeMetadata, error) {
	storage := q.opened.storage
	ids, err := storage.findExpired(ctx, cutoff)
	if err != nil {
		return storeMetadata{}, err
	}
	metadata := q.opened.metadata
	before := metadata.counts.PendingPayload
	for _, id := range ids {
		dead := waitingRecord{id: id, state: receiptDead, failed: true}
		metadata, err = storage.endRecord(ctx, dead, receiptExpired, metadata)
		if err != nil {
			return storeMetadata{}, err
		}
		if before-metadata.counts.PendingPayload >= q.config.Runtime.Group.Encoded {
			break
		}
	}
	return metadata, nil
}

func (s *store) findExpired(ctx context.Context, cutoff time.Time) ([][]byte, error) {
	latest := storedMillis(cutoff)
	rows, err := s.conn.QueryContext(ctx, findExpiredQuery, latest[:], expiryBatch)
	if err != nil {
		return nil, err
	}
	return scanIDs(rows)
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
