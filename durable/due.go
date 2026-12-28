package durable

import (
	"context"
	"errors"
	"time"
)

const (
	dueBatch = 256
	// maxDueWait keeps a change of the wall clock from stranding a retry.
	maxDueWait = 5 * time.Second
)

// Queries that need state_order repeat its condition, or SQLite does not use that index.
const earliestStateAtQuery = `SELECT state_at FROM receipts
 WHERE state=? AND state IN (2,3) ORDER BY state_at,id LIMIT 1`

// A record keeps its due time, so state_at shows how long it waited to be delivered.
const moveDueQuery = `UPDATE receipts SET state=0 WHERE id IN (
 SELECT id FROM receipts
 WHERE state=2 AND state IN (2,3) AND state_at<=? ORDER BY state_at,id LIMIT ?)
 RETURNING accept_order,failed_attempts>zeroblob(4),priority,limit_number`

func (q *Queue) refreshNextDue(ctx context.Context) error {
	var next time.Time
	if q.opened.metadata.retries.Scheduled > 0 || q.opened.metadata.scheduled > 0 {
		var err error
		next, err = q.opened.storage.earliestStateAt(ctx, receiptScheduled)
		if err != nil {
			return err
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	q.nextDue = next
	// The old time may have been that of a dropped record, and then a drain can end now.
	q.signalLocked()
	return nil
}

// earliestStateAt requires at least one record in state, which is scheduled or dead.
func (s *store) earliestStateAt(ctx context.Context, state int) (time.Time, error) {
	var stored []byte
	err := s.conn.QueryRowContext(ctx, earliestStateAtQuery, state).Scan(&stored)
	if err != nil {
		return time.Time{}, classifySQLError(err)
	}
	return decodeTime(stored)
}

// expectDueLocked ignores a zero time, which a dead record and a submission without RunAt have.
func (q *Queue) expectDueLocked(due time.Time) {
	if due.IsZero() {
		return
	}
	if q.nextDue.IsZero() || due.Before(q.nextDue) {
		q.nextDue = due
	}
}

// awaitingDueLocked is false after closing, aborting, and maintenance too, because each stops
// delivery.
func (q *Queue) awaitingDueLocked() bool {
	return !q.deliveryStopped && !q.nextDue.IsZero()
}

// maybeDueLocked reports whether a scheduled record may be due. Due times are rounded up to a
// millisecond, so it counts the current one, or a Snooze without a delay would not be due yet.
func (q *Queue) maybeDueLocked() bool {
	return !q.nextDue.IsZero() && !q.nextDue.After(ceilMillis(time.Now()))
}

// dueTimerLocked also wakes a drain for an expiry, which otherwise waits for the ticker.
func (q *Queue) dueTimerLocked() <-chan time.Time {
	if q.deliveryStopped {
		return nil
	}
	next := q.nextDue
	if q.admissionStopped && q.snapshot.Store.Blocked > 0 {
		expiry := q.nextExpiry()
		sooner := next.IsZero() || expiry.Before(next)
		if !expiry.IsZero() && sooner {
			next = expiry
		}
	}
	if next.IsZero() {
		return nil
	}
	return time.After(min(time.Until(next), maxDueWait))
}

// moveDueRecords makes one batch of due records ready and finds the next due time.
func (q *Queue) moveDueRecords(ctx context.Context) error {
	if err := q.beforeWrite(ctx); err != nil {
		return err
	}
	defer q.sampleOrFault(ctx)
	storage := q.opened.storage
	// If a power loss undoes the move, the record is still scheduled and due.
	if err := storage.begin(ctx, ProcessCrash); err != nil {
		return err
	}
	moved, err := storage.makeDueReady(ctx, time.Now())
	if err != nil {
		_, failure := q.rollbackSubmit(ctx, errors.Join(ErrStorage, err))
		return failure
	}
	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}

	for _, record := range moved {
		q.opened.metadata = q.opened.metadata.
			withoutWaiting(receiptScheduled, record.failed, record.limit).
			withReady(record.limit)
		q.wakeLane(record.limit, laneOf(record.priority)).addReady(record.order)
	}
	q.mu.Lock()
	q.cacheCountsLocked()
	q.deliverable = q.deliverableItems()
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	q.addLatencyLocked(&q.snapshot.CommitLatency, time.Since(commitStarted))
	q.deliveryDirty = true
	q.mu.Unlock()
	return q.refreshNextDue(ctx)
}

type movedRecord struct {
	order    []byte
	failed   bool
	priority Priority
	limit    limitNumber
}

func (s *store) makeDueReady(ctx context.Context, now time.Time) (moved []movedRecord, err error) {
	due := storedMillis(now)
	rows, err := s.conn.QueryContext(ctx, moveDueQuery, due[:], dueBatch)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var record movedRecord
		err := rows.Scan(&record.order, &record.failed, &record.priority, &record.limit)
		if err != nil {
			return nil, err
		}
		moved = append(moved, record)
	}
	return moved, rows.Err()
}
