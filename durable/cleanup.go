package durable

import (
	"context"
	"database/sql"
	"errors"
)

// cleanupTurn either removes eligible receipts or clears an empty marker. Its
// fixed key buffer is independent of the configured turn quota.
func (q *Queue) cleanupTurn(ctx context.Context) error {
	return q.commitMaintenance(
		ctx,
		q.config.Durability,
		func() (storeMetadata, error) { return q.deleteRetiredReceipts(ctx) },
		func(previous storeMetadata) {
			before, after := previous.counts, q.opened.metadata.counts
			q.snapshot.Cleanup = CleanupStats{
				Deleted:       before.Receipts - after.Receipts,
				MarkerCleared: before.CleanupMarkers > after.CleanupMarkers,
			}
			q.addCounterLocked(&q.snapshot.Outcomes.CleanupTurns, 1)
		},
	)
}

func (q *Queue) deleteRetiredReceipts(ctx context.Context) (storeMetadata, error) {
	metadata := q.opened.metadata
	conn := q.opened.storage.conn
	var producer, floor []byte
	err := conn.QueryRowContext(ctx,
		cleanupProducerQuery,
	).Scan(&producer, &floor)
	if err != nil {
		return storeMetadata{}, err
	}
	if len(producer) != 16 || len(floor) != 8 {
		return storeMetadata{}, ErrStorage
	}
	var lower, upper [24]byte
	copy(lower[:16], producer)
	copy(upper[:16], producer)
	copy(upper[16:], floor)
	limits := q.config.Runtime.Maintenance
	// A finished receipt occupies at most 121 encoded bytes, plus 26 for its marker.
	remaining := min(Bytes(limits.CleanupRows), (limits.CleanupEncoded-26)/121)
	for remaining > 0 {
		limit := int(min(remaining, 256))
		count, err := q.deleteRetiredReceiptChunk(ctx, lower, upper, limit)
		if err != nil {
			return storeMetadata{}, err
		}
		if Count(count) > metadata.counts.Receipts {
			return storeMetadata{}, ErrStorage
		}
		metadata.counts.Receipts -= Count(count)
		remaining -= Bytes(count)
		if count < limit {
			break
		}
	}
	var exists int
	err = conn.QueryRowContext(ctx, hasCleanupQuery, lower[:], upper[:]).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := conn.ExecContext(ctx,
			"UPDATE producers SET cleanup_needed=0 WHERE producer=?", producer); err != nil {
			return storeMetadata{}, err
		}
		if metadata.counts.CleanupMarkers == 0 {
			return storeMetadata{}, ErrStorage
		}
		metadata.counts.CleanupMarkers--
	} else if err != nil {
		return storeMetadata{}, err
	}
	return metadata, nil
}

func (q *Queue) deleteRetiredReceiptChunk(
	ctx context.Context,
	lower, upper [24]byte,
	limit int,
) (int, error) {
	var keys [256][24]byte
	rows, err := q.opened.storage.conn.QueryContext(
		ctx,
		findCleanupQuery,
		lower[:],
		upper[:],
		limit,
	)
	if err != nil {
		return 0, err
	}
	count := 0
	for rows.Next() {
		var encoded []byte
		if err := rows.Scan(&encoded); err != nil {
			return 0, errors.Join(err, rows.Close())
		}
		if len(encoded) != 24 || count == len(keys) {
			return 0, errors.Join(ErrStorage, rows.Close())
		}
		copy(keys[count][:], encoded)
		count++
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	for index := range count {
		_, err := q.opened.storage.conn.ExecContext(
			ctx,
			"DELETE FROM receipts WHERE id=?",
			keys[index][:],
		)
		if err != nil {
			return 0, err
		}
	}
	return count, nil
}

const findCleanupQuery = `SELECT id FROM receipts
 WHERE id>=? AND id<=? AND state IN (1,4,5) ORDER BY id LIMIT ?`

const hasCleanupQuery = "SELECT 1 FROM receipts WHERE id>=? AND id<=? AND state IN (1,4,5) LIMIT 1"

const cleanupProducerQuery = `SELECT producer,retired_through FROM producers
 WHERE cleanup_needed=1 ORDER BY producer LIMIT 1`
