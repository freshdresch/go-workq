package durable

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

const (
	sweepBatch = 256
	// sweepRowsPerReceipt bounds the rows that a turn reads for each receipt it may remove.
	sweepRowsPerReceipt = 16
	// sweepCommit bounds the receipts removed in one transaction, and so its share of the WAL.
	sweepCommit      = 2048
	maxSweepInterval = time.Hour
)

const (
	orderRangeQuery = `SELECT
 (SELECT accept_order FROM receipts ORDER BY accept_order LIMIT 1),
 (SELECT accept_order FROM receipts ORDER BY accept_order DESC LIMIT 1)`
	sweepStartQuery = `SELECT id FROM receipts WHERE accept_order>=?
 ORDER BY accept_order LIMIT 1`
	oldReceiptsQuery = `SELECT id FROM (SELECT id,state,state_at FROM receipts
 WHERE id>?1 AND id<=?2 ORDER BY id LIMIT ?3)
 WHERE state IN (1,4,5) AND state_at<=?4 ORDER BY id LIMIT ?5`
	sweepReachQuery = `SELECT count(*),max(id) FROM (SELECT id FROM receipts
 WHERE id>? AND id<=? ORDER BY id LIMIT ?)`
	deleteProducerQuery = `DELETE FROM producers WHERE producer=? AND has_retirement=0
 AND NOT EXISTS (SELECT 1 FROM receipts WHERE id>=? AND id<=? LIMIT 1)`
)

// receiptSweep is the pass that removes old receipts. Only the coordinator uses it.
type receiptSweep struct {
	running bool
	// start is where the pass began and, after wrapping around, ends.
	start, after []byte
	wrapped      bool
	// order is the last acceptance order at the last turn.
	order uint64
	// ended and next are on the monotonic clock. A zero next is due.
	ended, next time.Time
}

func (q *Queue) removesReceipts() bool {
	return !q.config.PauseRetention && q.opened.metadata.effectiveRetention().receipts > 0
}

func (q *Queue) sweepDue(now time.Time) bool {
	return q.removesReceipts() && !now.Before(q.sweep.next)
}

// hurrySweep brings the next pass forward, but not closer than CheckpointInterval to the last.
func (q *Queue) hurrySweep() {
	earliest := q.sweep.ended.Add(q.config.Runtime.SQLite.CheckpointInterval)
	if !q.sweep.running && earliest.Before(q.sweep.next) {
		q.sweep.next = earliest
	}
}

func (q *Queue) startSweep(ctx context.Context) error {
	start, err := q.opened.storage.randomReceipt(ctx)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	q.sweep = receiptSweep{
		running: true, start: start, after: start, order: q.opened.metadata.lastOrder,
	}
	return nil
}

// randomReceipt returns the empty ID if there is no receipt. It draws an acceptance order, because
// a random ID would nearly always miss the few producers that most stores have.
func (s *store) randomReceipt(ctx context.Context) ([]byte, error) {
	var smallest, largest []byte
	err := s.conn.QueryRowContext(ctx, orderRangeQuery).Scan(&smallest, &largest)
	if err != nil {
		return nil, err
	}
	if smallest == nil {
		return []byte{}, nil
	}
	first, err := decodeUint64(smallest)
	if err != nil {
		return nil, err
	}
	last, err := decodeUint64(largest)
	if err != nil {
		return nil, err
	}

	drawn := encodeUint64(first + rand.Uint64N(last-first+1))
	var id []byte
	err = s.conn.QueryRowContext(ctx, sweepStartQuery, drawn[:]).Scan(&id)
	return id, err
}

func (q *Queue) endSweep() {
	interval := max(
		min(q.opened.metadata.effectiveRetention().receipts/10, maxSweepInterval),
		q.config.Runtime.SQLite.CheckpointInterval,
	)
	now := time.Now()
	q.sweep = receiptSweep{ended: now, next: now.Add(interval)}
}

// sweepReceipts runs one turn of a pass. It may remove one more receipt for each entry accepted,
// skipped, or retried at the end of its line since the last turn, so that removal keeps up with
// submissions. Close and Abort wait for at most one of its transactions.
func (q *Queue) sweepReceipts(ctx context.Context) error {
	if !q.sweep.running {
		if err := q.startSweep(ctx); err != nil {
			return err
		}
	}
	lastOrder := q.opened.metadata.lastOrder
	remaining := sweepBatch + lastOrder - q.sweep.order
	q.sweep.order = lastOrder
	for remaining > 0 && q.sweep.running && q.healthy() {
		limit := min(remaining, sweepCommit)
		remaining -= limit
		if err := q.sweepRange(ctx, int(limit)); err != nil {
			return err
		}
	}
	return nil
}

// sweepRange removes at most limit old receipts and advances the pass.
func (q *Queue) sweepRange(ctx context.Context, limit int) error {
	through := bytes.Repeat([]byte{0xff}, 24)
	if q.sweep.wrapped {
		through = q.sweep.start
	}
	cutoff := time.Now().Add(-q.opened.metadata.effectiveRetention().receipts)
	storage := q.opened.storage
	ids, reached, err := storage.findOldReceipts(ctx, q.sweep.after, through, cutoff, limit)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	if len(ids) > 0 {
		if err := q.removeReceipts(ctx, ids); err != nil {
			return err
		}
	}

	switch {
	case reached != nil:
		q.sweep.after = reached
	case !q.sweep.wrapped:
		q.sweep.wrapped, q.sweep.after = true, []byte{}
	default:
		q.endSweep()
	}
	return nil
}

// findOldReceipts returns the finished receipts in the range that ended at or before cutoff,
// and the last ID it covered, which is nil if it covered the whole range. Waiting for an empty
// range instead would follow a producer that keeps adding records, and the pass would never end.
func (s *store) findOldReceipts(
	ctx context.Context,
	after, through []byte,
	cutoff time.Time,
	limit int,
) (ids [][]byte, reached []byte, err error) {
	latest, rowLimit := storedMillis(cutoff), limit*sweepRowsPerReceipt
	rows, err := s.conn.QueryContext(
		ctx,
		oldReceiptsQuery,
		after,
		through,
		rowLimit,
		latest[:],
		limit,
	)
	if err != nil {
		return nil, nil, err
	}
	ids, err = scanIDs(rows)
	if err != nil {
		return nil, nil, err
	}
	if len(ids) == limit {
		return ids, ids[limit-1], nil
	}
	var read int
	err = s.conn.QueryRowContext(ctx, sweepReachQuery, after, through, rowLimit).
		Scan(&read, &reached)
	if err != nil {
		return nil, nil, err
	}
	if read < rowLimit {
		return ids, nil, nil
	}
	return ids, reached, nil
}

func (q *Queue) removeReceipts(ctx context.Context, ids [][]byte) error {
	// A power loss brings only old receipts back, and the next pass removes them again.
	return q.commitMaintenance(
		ctx,
		ProcessCrash,
		func() (storeMetadata, error) {
			return q.opened.storage.deleteReceipts(ctx, ids, q.opened.metadata)
		},
		func(storeMetadata) {
			q.addCounterLocked(&q.snapshot.Outcomes.ReceiptsRemoved, uint64(len(ids)))
		},
	)
}

// deleteReceipts requires ids in order. It also deletes each producer that has neither a
// receipt nor a retirement floor left.
func (s *store) deleteReceipts(
	ctx context.Context,
	ids [][]byte,
	metadata storeMetadata,
) (storeMetadata, error) {
	for index, id := range ids {
		if err := s.changeOne(ctx, "DELETE FROM receipts WHERE id=?", id); err != nil {
			return storeMetadata{}, err
		}
		metadata.counts.Receipts--

		producer := id[:16]
		moreFollow := index+1 < len(ids) && bytes.Equal(ids[index+1][:16], producer)
		if moreFollow {
			continue
		}
		lower := encodeID(ID{Producer: [16]byte(producer)})
		upper := encodeID(ID{Producer: [16]byte(producer), Sequence: math.MaxUint64})
		result, err := s.conn.ExecContext(ctx, deleteProducerQuery, producer, lower[:], upper[:])
		if err != nil {
			return storeMetadata{}, err
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return storeMetadata{}, err
		}
		metadata.counts.Producers -= Count(deleted)
	}
	return metadata, nil
}
