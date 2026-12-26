package durable

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const backlogQuery = `SELECT state_at FROM receipts
 WHERE state=0 AND (accept_order,id)>(?,?) ORDER BY accept_order,id LIMIT 1`

// updateBacklogLocked sets BacklogSince after a dispatch. It clears it at once, but reads the
// store without the mutex and at most once for each CheckpointInterval.
func (q *Queue) updateBacklogLocked(ctx context.Context) {
	if !q.backlogStale || q.deliveryStopped {
		return
	}
	if !q.unloadedLocked() {
		q.backlogStale, q.snapshot.BacklogSince = false, time.Time{}
		return
	}
	now := time.Now()
	if now.Before(q.nextBacklogRead) {
		return
	}

	q.backlogStale = false
	q.nextBacklogRead = now.Add(q.config.Runtime.SQLite.CheckpointInterval)
	q.mu.Unlock()
	since, err := q.opened.storage.backlogSince(ctx, q.scan.main)
	detail := describeCause(err)
	q.mu.Lock()
	if err != nil {
		q.faultLocked(err, detail)
		return
	}
	q.snapshot.BacklogSince = since
}

// unloadedLocked reports whether ready records wait beyond the main cursor. Every ready record
// before it is claimed, listed, or counted as released.
func (q *Queue) unloadedLocked() bool {
	metadata := q.opened.metadata
	if metadata.policy.Format != FormatV2 {
		return false
	}
	ready := metadata.deliverableItems() - metadata.retries.Scheduled
	loaded := int(q.snapshot.Delivery.Claims) + len(q.scan.listed) + q.scan.released
	return int(ready) > loaded
}

func (s *store) backlogSince(ctx context.Context, after scanPosition) (time.Time, error) {
	id := encodeID(after.id)
	var stored []byte
	err := s.conn.QueryRowContext(ctx, backlogQuery, after.order[:], id[:]).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, errors.Join(ErrStorage, err)
	}
	return decodeTime(stored)
}
