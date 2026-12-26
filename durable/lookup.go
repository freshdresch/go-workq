package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Lookup returns owned statuses in input order, including duplicate IDs. Empty
// input is an ordered barrier. An error returns nil and never implies StatusAbsent.
func (q *Queue) Lookup(ctx context.Context, ids []ID) ([]Status, error) {
	if ctx == nil {
		return nil, ErrInvalidInput
	}
	if len(ids) > int(q.config.Runtime.Batches.LookupItems) {
		return nil, fmt.Errorf(
			"batch of %d IDs exceeds Batches.LookupItems of %d: %w",
			len(ids), q.config.Runtime.Batches.LookupItems, ErrInvalidInput,
		)
	}
	charge, err := lookupCharge(Bytes(len(ids)))
	if err != nil {
		return nil, err
	}
	slot, err := q.reserve(ctx, &q.ordinary, charge, false)
	if err != nil {
		return nil, err
	}
	slot.ids = make([]ID, len(ids))
	copy(slot.ids, ids)
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(&q.ordinary, slot)
		q.mu.Unlock()
		return nil, err
	}
	_, statuses, err := q.await(ctx, &q.ordinary, slot)
	return statuses, err
}

func (s *store) lookup(ctx context.Context, format Format, ids []ID) ([]Status, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	statuses := make([]Status, len(ids))
	for index, id := range ids {
		status, err := s.lookupID(ctx, format, id)
		if err != nil {
			return nil, classifySQLError(err)
		}
		statuses[index] = status
	}
	return statuses, nil
}

// statusOf returns the status of a record with a receipt.
func statusOf(state int) StatusKind {
	switch state {
	case receiptAcknowledged:
		return StatusAcknowledged
	case receiptDead:
		return StatusDead
	case receiptDropped:
		return StatusDropped
	case receiptExpired:
		return StatusExpired
	default:
		return StatusPending
	}
}

func (s *store) lookupID(ctx context.Context, format Format, id ID) (Status, error) {
	status := Status{ID: id, Kind: StatusAbsent}
	var hasRetirement int
	var encodedFloor []byte
	err := s.conn.QueryRowContext(ctx,
		"SELECT has_retirement,retired_through FROM producers WHERE producer=?",
		id.Producer[:]).Scan(&hasRetirement, &encodedFloor)
	if errors.Is(err, sql.ErrNoRows) {
		return status, nil
	}
	if err != nil {
		return Status{}, err
	}
	floor, err := decodeUint64(encodedFloor)
	if err != nil {
		return Status{}, err
	}
	status.HasRetirement = hasRetirement == 1
	if status.HasRetirement {
		status.RetiredThrough = floor
		if id.Sequence <= floor {
			status.Kind = StatusRetired
			return status, nil
		}
	}
	encoded := encodeID(id)
	var state int
	var acceptedAt, stateAt []byte
	err = s.conn.QueryRowContext(ctx, receiptQueriesForFormat(format).status, encoded[:]).
		Scan(&state, &acceptedAt, &stateAt)
	if errors.Is(err, sql.ErrNoRows) {
		return status, nil
	}
	if err != nil {
		return Status{}, err
	}
	status.Kind = statusOf(state)
	if status.Kind == StatusPending && !isPending(state) {
		return Status{}, corrupt("state of a record")
	}

	status.AcceptedAt, err = decodeTime(acceptedAt)
	if err != nil {
		return Status{}, err
	}
	// Without an acceptance time, state_at can be the time of the migration from v1.
	if isPending(state) || status.AcceptedAt.IsZero() {
		return status, nil
	}
	status.FinishedAt, err = decodeTime(stateAt)
	if err != nil {
		return Status{}, err
	}
	return status, nil
}
