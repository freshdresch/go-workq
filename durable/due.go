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

const moveDueQuery = `UPDATE receipts SET state=0,state_at=zeroblob(8) WHERE id IN (
 SELECT id FROM receipts
 WHERE state=2 AND state IN (2,3) AND state_at<=? ORDER BY state_at,id LIMIT ?)
 RETURNING accept_order`

func (q *Queue) refreshNextDue(ctx context.Context) (err error) {
	q.nextDue = time.Time{}
	if q.opened.metadata.retries.Scheduled == 0 {
		return nil
	}
	q.nextDue, err = q.opened.storage.earliestStateAt(ctx, receiptScheduled)
	return err
}

// earliestStateAt requires at least one record in state, which is scheduled or dead.
func (s *store) earliestStateAt(ctx context.Context, state int) (time.Time, error) {
	var stored []byte
	err := s.conn.QueryRowContext(ctx, earliestStateAtQuery, state).Scan(&stored)
	if err != nil {
		return time.Time{}, errors.Join(ErrStorage, err)
	}
	return decodeTime(stored)
}

// expectDue ignores a zero time, which a dead record has.
func (q *Queue) expectDue(due time.Time) {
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

func (q *Queue) dueTimerLocked() <-chan time.Time {
	if !q.awaitingDueLocked() {
		return nil
	}
	return time.After(min(time.Until(q.nextDue), maxDueWait))
}

// moveDueRecords makes one batch of due records ready and finds the next due time.
func (q *Queue) moveDueRecords(ctx context.Context) error {
	if err := q.beforeWrite(ctx); err != nil {
		return err
	}
	defer q.sampleOrFault(ctx)
	storage := q.opened.storage
	if err := storage.begin(ctx, q.config.Durability); err != nil {
		return err
	}
	orders, err := storage.makeDueReady(ctx, time.Now())
	if err != nil {
		_, failure := q.rollbackSubmit(ctx, errors.Join(ErrStorage, err))
		return failure
	}
	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}

	q.opened.metadata.retries.Scheduled -= Count(len(orders))
	for _, order := range orders {
		q.scan.addReady(order)
	}
	q.mu.Lock()
	q.snapshot.Store.Retries = q.opened.metadata.retries
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	q.addLatencyLocked(&q.snapshot.CommitLatency, time.Since(commitStarted))
	q.deliveryDirty = true
	q.mu.Unlock()
	return q.refreshNextDue(ctx)
}

// makeDueReady returns the acceptance order of each record that it changed.
func (s *store) makeDueReady(ctx context.Context, now time.Time) (orders [][]byte, err error) {
	due := storedMillis(now)
	rows, err := s.conn.QueryContext(ctx, moveDueQuery, due[:], dueBatch)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var order []byte
		if err := rows.Scan(&order); err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	return orders, rows.Err()
}
