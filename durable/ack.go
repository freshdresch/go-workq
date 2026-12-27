package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// AckBatch atomically completes current attempts or exact retained duplicate Acks.
// Config.ReceiptRetention can end that retention. Duplicate inputs are invalid. Cancellation
// after handoff can return Unknown.
// After reopening, every token from an earlier epoch is stale.
func (q *Queue) AckBatch(ctx context.Context, tokens []Token) (CommitResult, error) {
	return q.ackBatchObserved(ctx, tokens, nil)
}

func (q *Queue) ackBatchObserved(
	ctx context.Context,
	tokens []Token,
	observer commandObserver,
) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	if ctx == nil {
		return refused, errNilContext
	}
	if err := cancellation(ctx); err != nil {
		return refused, err
	}

	if len(tokens) > int(q.config.Runtime.Batches.AckItems) {
		return refused, fmt.Errorf(
			"batch of %d tokens exceeds Batches.AckItems of %d: %w",
			len(tokens), q.config.Runtime.Batches.AckItems, ErrInvalidInput,
		)
	}
	for index, token := range tokens {
		// The duplicate scan below is quadratic in a batch limit callers can raise.
		if err := cancellation(ctx); err != nil {
			return refused, err
		}

		for previous := range index {
			if tokens[previous] == token {
				return refused, fmt.Errorf(
					"tokens %d and %d are the same: %w", previous, index, ErrInvalidInput,
				)
			}
		}
	}
	charge, err := ackCharge(Bytes(len(tokens)))
	if err != nil {
		return refused, err
	}
	// No command may need less room than a Start, or it could get in where a waiting Start cannot.
	slot, err := q.reserve(ctx, &q.progress, max(fixedCharge, charge), false)
	if err != nil {
		return refused, err
	}
	slot.observer = observer
	slot.kind = ackCommand
	slot.tokens = make([]Token, len(tokens))
	copy(slot.tokens, tokens)
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(&q.progress, slot)
		q.mu.Unlock()
		return refused, err
	}
	result, _, err := q.await(ctx, &q.progress, slot)
	return result, err
}

// Release gives back a current attempt, so it does not count and the record is ready at once. If
// [Queue.Cancel] canceled the record, Release drops it instead. While the session needs
// maintenance, it then only gives up the attempt, and the next Open drops the record. It runs in
// global handoff order, also while the session needs maintenance. Stop processing before calling
// it. Release after Release, Ack, Fail, or Snooze returns [ErrStaleToken]. A cancellation or cutoff
// before handoff leaves the record held, so a ctx that has already ended releases nothing.
// Cancellation after handoff can return Unknown. Repeat the call then, with a ctx that has not
// ended, because Applied and ErrStaleToken both mean that the attempt has ended. On sqlite-wal-v2
// it writes to the store, and a failed write returns [ErrStorage] and stops the session. Even with
// Synchronized, a power loss can undo an Applied release, and the next Open then counts the
// attempt.
func (q *Queue) Release(ctx context.Context, token Token) (ReleaseResult, error) {
	slot, err := q.reserve(ctx, &q.progress, fixedCharge, false)
	if err != nil {
		return ReleaseResult{Decision: NotApplied}, err
	}
	released := &ReleaseResult{}
	slot.kind, slot.token, slot.released = releaseCommand, token, released
	result, err := q.run(ctx, &q.progress, slot)
	if err != nil {
		return ReleaseResult{Decision: result.Decision}, err
	}
	released.Decision = result.Decision
	return *released, nil
}

func (q *Queue) tokenID(token Token) (ID, error) {
	metadata := q.opened.metadata
	if !bytes.Equal(token.bytes[:16], metadata.uuid[:]) ||
		binary.BigEndian.Uint64(token.bytes[16:24]) != metadata.epoch ||
		binary.BigEndian.Uint64(token.bytes[48:]) == 0 {
		return ID{}, ErrStaleToken
	}
	return decodeID(token.bytes[24:48])
}

func (q *Queue) currentClaimLocked(id ID, token Token) int {
	index := q.claimLocked(id)
	if index < 0 {
		return -1
	}
	slot := &q.claims[index]
	if !slot.acquired || slot.delivery.Token != token {
		return -1
	}
	return index
}

func (q *Queue) executeRelease(ctx context.Context, slot *command) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	id, err := q.tokenID(slot.token)
	if err != nil {
		return refused, err
	}
	q.mu.Lock()
	index := q.currentClaimLocked(id, slot.token)
	canceled := index >= 0 && q.claims[index].canceled
	q.mu.Unlock()
	if index < 0 {
		return refused, ErrStaleToken
	}

	if canceled {
		return q.releaseCanceled(ctx, slot, index)
	}
	if q.config.Policy.Format == FormatV2 {
		if result, err := q.commitRelease(ctx, id); err != nil {
			return result, err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.releaseClaimLocked(index)
	return CommitResult{Decision: Applied}, nil
}

// releaseCanceled drops the record. In maintenance, it only gives up the claim, and the next Open
// drops the record.
func (q *Queue) releaseCanceled(
	ctx context.Context,
	slot *command,
	index int,
) (CommitResult, error) {
	slot.released.Dropped = true
	result, err := q.commitChange(
		ctx,
		q.config.Durability,
		func() (storeMetadata, error) {
			attempt, err := q.unresolvedAttempt(ctx, slot.token)
			if err != nil {
				return storeMetadata{}, err
			}
			return q.dropCanceled(ctx, slot, attempt, q.opened.metadata)
		},
		func(storeMetadata) {
			q.clearClaimLocked(index)
			q.deliverable = q.deliverableItems()
			q.addCounterLocked(&q.snapshot.Outcomes.Canceled, 1)
			q.publishPromotionsLocked(slot.promoted)
		},
	)
	if err == nil || errors.Is(err, ErrStorage) {
		return result, err
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if !errors.Is(err, ErrMaintenanceRequired) {
		return result, errors.Join(ErrStopped, q.terminal)
	}
	q.releaseClaimLocked(index)
	return CommitResult{Decision: Applied}, nil
}

func (q *Queue) releaseClaimLocked(index int) {
	limit, released := q.claims[index].limit, q.claims[index].lane
	q.clearClaimLocked(index)
	q.wakeLane(limit, released).addReleased()
}

// currentAttempt is an attempt that its caller has not resolved, with the key and the limit of its
// record.
type currentAttempt struct {
	Delivery
	keyChoice
	limit limitNumber
	// canceled means that the record is dropped unless the attempt succeeds.
	canceled bool
}

// findAttempt finds the claim of a live token. SQL includes earlier commands in this
// group, while claims stay unchanged until the outer commit.
func (q *Queue) findAttempt(
	ctx context.Context,
	token Token,
) (attempt currentAttempt, acknowledged bool, err error) {
	id, err := q.tokenID(token)
	if err != nil {
		return currentAttempt{}, false, err
	}
	var state, started int
	var leaves bool
	var stored, encodedKey []byte
	format := q.opened.metadata.policy.Format
	query := receiptQueriesForFormat(format).claimed
	err = q.opened.storage.conn.QueryRowContext(ctx, query, token.bytes[24:48]).
		Scan(&state, &stored, &started, &encodedKey, &leaves)
	if errors.Is(err, sql.ErrNoRows) {
		return currentAttempt{}, false, ErrStaleToken
	}
	if err != nil {
		return currentAttempt{}, false, errors.Join(ErrStorage, err)
	}
	if state == receiptAcknowledged && bytes.Equal(stored, storedToken(format, token)) {
		return currentAttempt{}, true, nil
	}
	key, err := decodeSerialKey(encodedKey)
	if err != nil {
		return currentAttempt{}, false, err
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	index := q.currentClaimLocked(id, token)
	if index < 0 || state != receiptReady || started == startNone {
		return currentAttempt{}, false, ErrStaleToken
	}
	slot := &q.claims[index]
	attempt = currentAttempt{
		Delivery: slot.delivery, keyChoice: keyChoice{key: key, leaves: leaves}, limit: slot.limit,
		canceled: started == startCanceled,
	}
	return attempt, false, nil
}

// ackWork is what an Ack must do for one token.
type ackWork struct {
	kind  ackKind
	limit limitNumber
	key   serialKey
}

type ackKind uint8

const (
	// ackDuplicate marks an exact duplicate, which changes nothing.
	ackDuplicate ackKind = iota
	// ackFirstAttempt has no error row.
	ackFirstAttempt
	ackRetry
)

func (q *Queue) validateAck(
	ctx context.Context,
	tokens []Token,
	counts StoreCounts,
) (_ StoreCounts, work []ackWork, err error) {
	work = make([]ackWork, len(tokens))
	for index, token := range tokens {
		attempt, acknowledged, err := q.findAttempt(ctx, token)
		if err != nil && len(tokens) > 1 {
			return StoreCounts{}, nil, fmt.Errorf("token %d: %w", index, err)
		}
		if err != nil {
			return StoreCounts{}, nil, err
		}
		if acknowledged {
			continue
		}
		counts, err = q.opened.storage.countsWithout(ctx, token.bytes[24:48], counts)
		if err != nil {
			return StoreCounts{}, nil, err
		}
		work[index] = ackWork{kind: ackFirstAttempt, limit: attempt.limit, key: attempt.key}
		if attempt.Attempt > 1 {
			work[index].kind = ackRetry
		}
	}
	return counts, work, nil
}

// countsWithout returns counts after a pending record ends.
func (s *store) countsWithout(
	ctx context.Context,
	id []byte,
	counts StoreCounts,
) (StoreCounts, error) {
	var length int64
	err := s.conn.QueryRowContext(ctx,
		"SELECT payload_length FROM payloads WHERE id=?", id).Scan(&length)
	if err != nil {
		return StoreCounts{}, errors.Join(ErrStorage, err)
	}
	if length < 0 || counts.PendingItems == 0 || Bytes(length) > counts.PendingPayload {
		return StoreCounts{}, ErrStorage
	}
	counts.PendingItems--
	counts.PendingPayload -= Bytes(length)
	return counts, nil
}

// deleteWork deletes everything but the receipt. Only a record with a failed attempt can have
// an error row.
func (s *store) deleteWork(ctx context.Context, id []byte, failedBefore bool) error {
	if _, err := s.conn.ExecContext(ctx, "DELETE FROM payloads WHERE id=?", id); err != nil {
		return err
	}
	if !failedBefore {
		return nil
	}
	_, err := s.conn.ExecContext(ctx, "DELETE FROM failures WHERE id=?", id)
	return err
}

func (q *Queue) applyAck(
	ctx context.Context,
	slot *command,
	work []ackWork,
	metadata storeMetadata,
) (storeMetadata, error) {
	format := q.opened.metadata.policy.Format
	queries := receiptQueriesForFormat(format)
	finishedAt := storedMillis(ceilMillis(time.Now()))
	for index, token := range slot.tokens {
		if work[index].kind == ackDuplicate {
			continue
		}
		arguments := []any{storedToken(format, token), token.bytes[24:48]}
		if format == FormatV2 {
			arguments = append(arguments, finishedAt[:])
		}
		err := q.opened.storage.changeOne(ctx, queries.acknowledge, arguments...)
		if err != nil {
			return storeMetadata{}, err
		}
		failedBefore := work[index].kind == ackRetry
		err = q.opened.storage.deleteWork(ctx, token.bytes[24:48], failedBefore)
		if err != nil {
			return storeMetadata{}, err
		}
		// Its other counts already went with countsWithout.
		metadata = metadata.withoutWaiting(receiptReady, failedBefore, work[index].limit).
			withoutPending(work[index].limit)
		metadata, err = slot.promoted.promoteNext(ctx, q.opened.storage, work[index].key, metadata)
		if err != nil {
			return storeMetadata{}, err
		}
	}
	return metadata, nil
}
