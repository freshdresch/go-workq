package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// RetireThrough establishes an inclusive replay barrier, including holes and zero.
// Pending work at or below sequence refuses the whole command with ErrConflict, so give records
// with a distant Entry.RunAt a producer of their own.
// A producer with a floor counts toward MaxProducers for the life of the store. Receipt
// capacity returns after cleanup.
// If MaxProducers is reached or the database is full, an unknown producer returns [ErrCapacity],
// and a known one still works.
// Cancellation after handoff can return Unknown.
func (q *Queue) RetireThrough(
	ctx context.Context,
	producer [16]byte,
	sequence uint64,
) (CommitResult, error) {
	return q.retireThroughObserved(ctx, producer, sequence, nil)
}

func (q *Queue) retireThroughObserved(
	ctx context.Context,
	producer [16]byte,
	sequence uint64,
	observer commandObserver,
) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	slot, err := q.reserve(ctx, &q.progress, fixedCharge, false)
	if err != nil {
		return refused, err
	}
	slot.observer = observer
	slot.kind = retireCommand
	slot.retirement = ID{Producer: producer, Sequence: sequence}
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(&q.progress, slot)
		q.mu.Unlock()
		return refused, err
	}
	result, _, err := q.await(ctx, &q.progress, slot)
	return result, err
}

// SQLite uses pending_producer only when the query repeats the index's own condition.
const findPendingQuery = `SELECT 1 FROM receipts
 WHERE state IN (0,2,3,6) AND id>=? AND id<=? LIMIT 1`

func (q *Queue) applyRetirement(
	ctx context.Context,
	retirement ID,
	metadata storeMetadata,
	nearLimit bool,
) (storeMetadata, error) {
	conn := q.opened.storage.conn
	var has, cleanup int
	var floor []byte
	err := conn.QueryRowContext(ctx,
		"SELECT has_retirement,retired_through,cleanup_needed FROM producers WHERE producer=?",
		retirement.Producer[:]).Scan(&has, &floor, &cleanup)
	unknown := errors.Is(err, sql.ErrNoRows)
	if err != nil && !unknown {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	if has != 0 {
		previous, err := decodeUint64(floor)
		if err != nil {
			return storeMetadata{}, errors.Join(ErrStorage, err)
		}
		if retirement.Sequence <= previous {
			return metadata, nil
		}
	}
	if unknown && metadata.counts.Producers >= metadata.policy.MaxProducers {
		return storeMetadata{}, &capacityError{
			limit: "MaxProducers", value: uint64(metadata.policy.MaxProducers), kind: ErrCapacity,
		}
	}
	lower := encodeID(ID{Producer: retirement.Producer})
	upper := encodeID(retirement)
	var pending int
	err = conn.QueryRowContext(ctx, findPendingQuery, lower[:], upper[:]).Scan(&pending)
	if err == nil {
		return storeMetadata{}, fmt.Errorf(
			"pending work at or below %s: %w", retirement.text(), ErrConflict,
		)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	encodedFloor := encodeUint64(retirement.Sequence)
	statement := `UPDATE producers SET has_retirement=1,retired_through=?2,cleanup_needed=1
 WHERE producer=?1`
	if unknown {
		statement = "INSERT INTO producers VALUES(?1,1,?2,1)"
		metadata.counts.Producers++
	}
	write := func() error {
		_, err := conn.ExecContext(ctx, statement, retirement.Producer[:], encodedFloor[:])
		if err != nil {
			return errors.Join(ErrStorage, err)
		}
		return nil
	}
	if nearLimit && unknown {
		err = q.opened.storage.insertNew(ctx, metadata, 0, write)
	} else {
		err = write()
	}
	if err != nil {
		return storeMetadata{}, err
	}
	if has == 0 {
		metadata.counts.RetiredProducers++
	}
	if cleanup == 0 {
		metadata.counts.CleanupMarkers++
	}
	return metadata, nil
}
