package durable

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const backlogQuery = `SELECT state_at FROM receipts
 WHERE state=0 AND priority=? AND (accept_order,id)>(?,?) ORDER BY accept_order,id LIMIT 1`

// updateBacklogLocked sets the backlog times after a dispatch. It clears them at once, but reads
// the store without the mutex and at most once for each CheckpointInterval.
func (q *Queue) updateBacklogLocked(ctx context.Context) {
	if !q.backlogStale || q.deliveryStopped {
		return
	}
	if q.config.Policy.Format != FormatV2 || !q.unlistedLocked() {
		q.backlogStale = false
		q.publishBacklogLocked([laneCount]time.Time{})
		return
	}
	now := time.Now()
	if now.Before(q.nextBacklogRead) {
		return
	}

	q.backlogStale = false
	q.nextBacklogRead = now.Add(q.config.Runtime.SQLite.CheckpointInterval)
	q.mu.Unlock()
	since, err := q.readBacklog(ctx)
	detail := describeCause(err)
	q.mu.Lock()
	if err != nil {
		q.faultLocked(err, detail)
		return
	}
	q.publishBacklogLocked(since)
}

func (q *Queue) publishBacklogLocked(since [laneCount]time.Time) {
	var oldest time.Time
	for _, at := range since {
		if oldest.IsZero() || (!at.IsZero() && at.Before(oldest)) {
			oldest = at
		}
	}
	q.snapshot.BacklogSince = oldest
	q.snapshot.BacklogByPriority = PriorityBacklog{
		High: since[highLane], Normal: since[normalLane], Low: since[lowLane],
	}
}

// readBacklog reads only active lanes, because nothing waits beyond the cursor of another one.
func (q *Queue) readBacklog(ctx context.Context) (since [laneCount]time.Time, err error) {
	for each := range q.lanes {
		scan := &q.lanes[each]
		if !scan.active {
			continue
		}
		since[each], err = q.opened.storage.backlogSince(ctx, lane(each).priority(), scan.main)
		if err != nil {
			return [laneCount]time.Time{}, err
		}
	}
	return since, nil
}

func (s *store) backlogSince(
	ctx context.Context,
	priority Priority,
	after scanPosition,
) (time.Time, error) {
	id := encodeID(after.id)
	var stored []byte
	err := s.conn.QueryRowContext(ctx, backlogQuery, priority, after.order[:], id[:]).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, errors.Join(ErrStorage, err)
	}
	return decodeTime(stored)
}
