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
		return refused, ErrInvalidInput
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
	// No command may need less room than a Start, or it could get in where a waiting Start cannot.
	charge := max(fixedCharge, 256+128*Bytes(len(tokens)))
	slot, err := q.reserve(ctx, &q.progress, charge, false)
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

// Release gives back a current attempt, so it does not count and the record is ready at once.
// It runs in global handoff order, also while the session needs maintenance. Stop processing before
// calling it. Release after Release, Ack, Fail, or Snooze returns [ErrStaleToken]. A cancellation
// or cutoff before handoff leaves the record held, so a ctx that has already ended releases
// nothing. Cancellation after handoff can return Unknown. Repeat the call then, with a ctx that has
// not ended, because Applied and ErrStaleToken both mean that the attempt has ended.
// On sqlite-wal-v2 it writes to the store, and a failed write returns [ErrStorage] and stops the
// session.
func (q *Queue) Release(ctx context.Context, token Token) (ReleaseResult, error) {
	slot, err := q.reserve(ctx, &q.progress, fixedCharge, false)
	if err != nil {
		return ReleaseResult{Decision: NotApplied}, err
	}
	slot.kind, slot.token = releaseCommand, token
	result, err := q.run(ctx, &q.progress, slot)
	return ReleaseResult(result), err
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

func (q *Queue) executeRelease(ctx context.Context, token Token) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	id, err := q.tokenID(token)
	if err != nil {
		return refused, err
	}
	q.mu.Lock()
	index := q.currentClaimLocked(id, token)
	q.mu.Unlock()
	if index < 0 {
		return refused, ErrStaleToken
	}

	if q.config.Policy.Profile == FormatV2 {
		if result, err := q.commitRelease(ctx, id); err != nil {
			return result, err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.releaseClaimLocked(index)
	return CommitResult{Decision: Applied}, nil
}

func (q *Queue) releaseClaimLocked(index int) {
	q.clearClaimLocked(index)
	q.scan.addReleased()
}

// currentAttempt finds the claim of a live token. SQL includes earlier commands in this
// group, while claims stay unchanged until the outer commit.
func (q *Queue) currentAttempt(
	ctx context.Context,
	token Token,
) (attempt Delivery, acknowledged bool, err error) {
	id, err := q.tokenID(token)
	if err != nil {
		return Delivery{}, false, err
	}
	var state, started int
	var stored []byte
	profile := q.opened.metadata.policy.Profile
	query := receiptQueriesForProfile(profile).claimed
	err = q.opened.storage.conn.QueryRowContext(ctx, query, token.bytes[24:48]).
		Scan(&state, &stored, &started)
	if errors.Is(err, sql.ErrNoRows) {
		return Delivery{}, false, ErrStaleToken
	}
	if err != nil {
		return Delivery{}, false, errors.Join(ErrStorage, err)
	}
	if state == receiptAcknowledged && bytes.Equal(stored, storedToken(profile, token)) {
		return Delivery{}, true, nil
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	index := q.currentClaimLocked(id, token)
	if index < 0 || state != receiptReady || started != 1 {
		return Delivery{}, false, ErrStaleToken
	}
	return q.claims[index].delivery, false, nil
}

// ackWork is what an Ack must delete for one token.
type ackWork uint8

const (
	// ackDuplicate marks an exact duplicate, which changes nothing.
	ackDuplicate ackWork = iota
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
		attempt, acknowledged, err := q.currentAttempt(ctx, token)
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
		work[index] = ackFirstAttempt
		if attempt.Attempt > 1 {
			work[index] = ackRetry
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

func (q *Queue) applyAck(ctx context.Context, tokens []Token, work []ackWork) error {
	profile := q.opened.metadata.policy.Profile
	queries := receiptQueriesForProfile(profile)
	finishedAt := storedMillis(ceilMillis(time.Now()))
	for index, token := range tokens {
		if work[index] == ackDuplicate {
			continue
		}
		arguments := []any{storedToken(profile, token), token.bytes[24:48]}
		if profile == FormatV2 {
			arguments = append(arguments, finishedAt[:])
		}
		err := q.opened.storage.changeOne(ctx, queries.acknowledge, arguments...)
		if err != nil {
			return err
		}
		failedBefore := work[index] == ackRetry
		err = q.opened.storage.deleteWork(ctx, token.bytes[24:48], failedBefore)
		if err != nil {
			return err
		}
	}
	return nil
}
