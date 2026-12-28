package durable

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

const defaultMaxAttempts Count = 25

// The column started has one of these values while a record is pending.
const (
	startNone = iota
	startStored
	// startCanceled means that the attempt has started or is about to, and that the record is dropped
	// when the attempt ends. Only a ready record can have it.
	startCanceled
)

func (c RetryConfig) maximum() Count {
	return cmp.Or(c.MaxAttempts, defaultMaxAttempts)
}

func (q *Queue) setAttempt(delivery *Delivery, failed, maximum, readyAt, runAt []byte) error {
	if len(failed) != 4 || len(maximum) != 4 {
		return ErrStorage
	}
	var err error
	delivery.ReadyAt, err = decodeTime(readyAt)
	if err != nil {
		return err
	}
	delivery.RunAt, err = decodeRunAt(runAt)
	if err != nil {
		return err
	}
	delivery.Attempt = Count(binary.BigEndian.Uint32(failed)) + 1
	delivery.MaxAttempts = cmp.Or(
		Count(binary.BigEndian.Uint32(maximum)),
		q.config.Retry.maximum(),
	)
	return nil
}

// awaitStart ignores cancellation, because the attempts may already count.
func (q *Queue) awaitStart(start *command, deliveries []Delivery) ([]Delivery, error) {
	if _, _, err := q.await(context.Background(), &q.progress, start); err != nil {
		q.mu.Lock()
		defer q.mu.Unlock()
		// Every refusal or failure of a Start follows a cutoff.
		return nil, errors.Join(ErrStopped, q.terminal)
	}
	return deliveries, nil
}

func (q *Queue) applyStart(ctx context.Context, deliveries []Delivery) error {
	for _, delivery := range deliveries {
		id := encodeID(delivery.ID)
		err := q.opened.storage.changeOne(
			ctx,
			"UPDATE receipts SET started=max(started,1) WHERE id=? AND state=0 AND started IN (0,2)",
			id[:],
		)
		if err != nil {
			return err
		}
	}
	return q.saveRates(ctx)
}

func (q *Queue) releaseStartLocked(deliveries []Delivery) {
	for _, delivery := range deliveries {
		if index := q.currentClaimLocked(delivery.ID, delivery.Token); index >= 0 {
			q.releaseClaimLocked(index)
		}
	}
}

// commitRelease runs no pre-write check, so that Release works in maintenance.
func (q *Queue) commitRelease(ctx context.Context, id ID) (CommitResult, error) {
	storage := q.opened.storage
	if err := storage.begin(ctx, ProcessCrash); err != nil {
		return CommitResult{Decision: NotApplied}, err
	}
	encoded := encodeID(id)
	err := storage.changeOne(
		ctx,
		"UPDATE receipts SET started=0 WHERE id=? AND state=0 AND started=1",
		encoded[:],
	)
	if err != nil {
		return q.rollbackSubmit(ctx, err)
	}

	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return CommitResult{Decision: Unknown}, errors.Join(ErrStorage, err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	q.addLatencyLocked(&q.snapshot.CommitLatency, time.Since(commitStarted))
	return CommitResult{Decision: Applied}, nil
}

// defaultRetryDelay is failed^4 seconds with 10% jitter either way.
func defaultRetryDelay(failed Count) time.Duration {
	jitter := 0.9 + 0.2*rand.Float64()
	nanoseconds := math.Pow(float64(failed), 4) * jitter * float64(time.Second)
	if nanoseconds >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(nanoseconds)
}

// ceilMillis rounds up to the precision of the store, so that nothing is due or expires early.
func ceilMillis(at time.Time) time.Time {
	return time.UnixMilli(max(at.Add(time.Millisecond-1).UnixMilli(), 1))
}

// storedMillis stores a clock before 1970 as 1, because zero means no time.
func storedMillis(at time.Time) [8]byte {
	return encodeUint64(uint64(max(at.UnixMilli(), 1)))
}

// storable refuses the last second that milliseconds can hold, so rounding up never wraps.
func storable(at time.Time) bool {
	const limit = math.MaxInt64 / 1000
	return at.Unix() > -limit && at.Unix() < limit
}

// decodeTime returns the zero time for a stored zero.
func decodeTime(stored []byte) (time.Time, error) {
	millis, err := decodeUint64(stored)
	if err != nil || millis == 0 {
		return time.Time{}, err
	}
	return time.UnixMilli(int64(millis)), nil
}

// encodeRunAt returns nil, which binds SQL NULL, for an entry without a planned time.
func encodeRunAt(at time.Time) []byte {
	if at.IsZero() {
		return nil
	}
	stored := storedMillis(ceilMillis(at))
	return stored[:]
}

// decodeRunAt returns the zero time for a stored NULL.
func decodeRunAt(stored []byte) (time.Time, error) {
	if stored == nil {
		return time.Time{}, nil
	}
	return decodeTime(stored)
}

// failAttempt counts an attempt that started. A zero dueAt makes the record dead at failedAt. With
// one attempt left, the record absorbs no equal entry anymore, because that one gets more attempts.
func (s *store) failAttempt(
	ctx context.Context,
	id []byte,
	failed, maximum Count,
	failedAt, dueAt time.Time,
) error {
	stored := storedMillis(failedAt)
	state, stateAt := receiptDead, storedMillis(ceilMillis(failedAt))
	if !dueAt.IsZero() {
		state, stateAt = receiptScheduled, storedMillis(dueAt)
	}
	absorbs := state != receiptDead && failed+1 < maximum
	return s.changeOne(
		ctx,
		`UPDATE receipts SET state=?1,failed_attempts=?2,failed_at=?3,state_at=?4,started=0,
 absorbs_equal=absorbs_equal AND ?5
 WHERE id=?6 AND state=0 AND started=1`,
		state,
		binary.BigEndian.AppendUint32(nil, uint32(failed)),
		stored[:],
		stateAt[:],
		absorbs,
		id,
	)
}
