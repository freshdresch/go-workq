package durable

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const backlogQuery = `SELECT state_at FROM receipts
 WHERE state=0 AND limit_number=? AND priority=? AND (accept_order,id)>(?,?)
 ORDER BY accept_order,id LIMIT 1`

// groupBacklog has a time for each lane of one group, or zero without a backlog.
type groupBacklog [laneCount]time.Time

func (b groupBacklog) oldest() time.Time {
	var oldest time.Time
	for _, at := range b {
		if oldest.IsZero() || (!at.IsZero() && at.Before(oldest)) {
			oldest = at
		}
	}
	return oldest
}

// updateBacklogLocked sets the backlog times after a dispatch. If no record waits in a group, it
// clears those of the group at once. Otherwise, it reads the store without the mutex and at most
// once for each CheckpointInterval.
func (q *Queue) updateBacklogLocked(ctx context.Context) {
	if !q.backlogStale || q.deliveryStopped {
		return
	}
	waits := false
	for group := range q.groups() {
		if q.config.Policy.Format != FormatV2 || !q.unlistedLocked(group) {
			q.publishBacklogLocked(group, groupBacklog{})
			continue
		}
		waits = true
	}
	if !waits {
		q.backlogStale = false
		return
	}
	now := time.Now()
	if now.Before(q.nextBacklogRead) {
		return
	}

	q.backlogStale = false
	q.nextBacklogRead = now.Add(q.config.Runtime.SQLite.CheckpointInterval)
	for group := range q.groups() {
		if !q.unlistedLocked(group) {
			continue
		}
		q.mu.Unlock()
		since, err := q.readBacklog(ctx, group)
		detail := describeCause(err)
		q.mu.Lock()
		if err != nil {
			q.faultLocked(err, detail)
			return
		}
		q.publishBacklogLocked(group, since)
	}
}

func (q *Queue) publishBacklogLocked(group *deliveryGroup, since groupBacklog) {
	if group.number != 0 {
		group.backlogSince = since.oldest()
		return
	}
	q.snapshot.BacklogSince = since.oldest()
	q.snapshot.BacklogByPriority = PriorityBacklog{
		High: since[highLane], Normal: since[normalLane], Low: since[lowLane],
	}
}

// readBacklog reads only active lanes, because nothing waits beyond the cursor of another one.
func (q *Queue) readBacklog(
	ctx context.Context,
	group *deliveryGroup,
) (since groupBacklog, err error) {
	for each := range group.lanes {
		if !group.lanes[each].active {
			continue
		}
		since[each], err = q.opened.storage.backlogSince(ctx, group, lane(each))
		if err != nil {
			return groupBacklog{}, err
		}
	}
	return since, nil
}

func (s *store) backlogSince(
	ctx context.Context,
	group *deliveryGroup,
	from lane,
) (time.Time, error) {
	after := group.lanes[from].main
	id := encodeID(after.id)
	var stored []byte
	err := s.conn.QueryRowContext(
		ctx,
		backlogQuery,
		group.number,
		from.priority(),
		after.order[:],
		id[:],
	).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, errors.Join(ErrStorage, err)
	}
	return decodeTime(stored)
}
