package durable

import (
	"cmp"
	"context"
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

	if err := q.beforeWrite(ctx); err != nil {
		return err
	}
	defer q.sampleOrFault(ctx)
	storage := q.opened.storage
	if err := storage.begin(ctx, q.config.Durability); err != nil {
		return err
	}
	metadata, err := q.expireThrough(ctx, now.Add(-q.config.Retry.deadRetention()))
	if err == nil {
		err = storage.writeSubmitMetadata(ctx, metadata)
	}
	if err != nil {
		_, failure := q.rollbackSubmit(ctx, errors.Join(ErrStorage, err))
		return failure
	}
	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}

	expired := q.opened.metadata.retries.Dead - metadata.retries.Dead
	q.opened.metadata = metadata
	q.mu.Lock()
	q.snapshot.Store.Counts = metadata.counts
	q.snapshot.Store.Retries = metadata.retries
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	q.addCounterLocked(&q.snapshot.Outcomes.Expired, uint64(expired))
	q.addLatencyLocked(&q.snapshot.CommitLatency, time.Since(commitStarted))
	q.mu.Unlock()
	return nil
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
		metadata, err = storage.endRecord(ctx, id, receiptDead, receiptExpired, metadata)
		if err != nil {
			return storeMetadata{}, err
		}
		if before-metadata.counts.PendingPayload >= q.config.Runtime.Group.Encoded {
			break
		}
	}
	return metadata, nil
}

func (s *store) findExpired(ctx context.Context, cutoff time.Time) (ids [][]byte, err error) {
	latest := storedMillis(cutoff)
	rows, err := s.conn.QueryContext(ctx, findExpiredQuery, latest[:], expiryBatch)
	if err != nil {
		return nil, err
	}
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
