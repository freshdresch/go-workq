package durable

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

// failure is the part of a command that only Fail uses. The coordinator owns it from the
// handoff until the command finishes.
type failure struct {
	text   []byte
	final  bool
	delay  time.Duration
	result FailResult
	// deadAt is zero unless the failure made the record dead.
	deadAt time.Time
}

// Fail reports that a current attempt failed. The record waits for the delay that
// [RetryConfig] chooses, or becomes dead if request.Final is set or no attempts remain. A record
// that [Queue.Cancel] canceled is dropped instead.
// If the database is almost full, the text of request.Err is replaced by a short note.
// A repeated Fail returns [ErrStaleToken] even if the first one was applied. Cancellation
// after handoff can return Unknown. It returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) Fail(ctx context.Context, request FailRequest) (FailResult, error) {
	refused := FailResult{Decision: NotApplied}
	if ctx == nil {
		return refused, errNilContext
	}
	if request.Err == nil {
		return refused, fmt.Errorf("FailRequest.Err is nil: %w", ErrInvalidInput)
	}
	if q.config.Policy.Format != FormatV2 {
		return refused, ErrUnsupported
	}
	if err := cancellation(ctx); err != nil {
		return refused, err
	}

	// The caller's code runs here, before the reservation, so that it cannot stall the queue.
	limit := min(maxErrorBytes, (q.config.Runtime.Progress.Retained-fixedCharge)/2)
	reported := &failure{
		text:  []byte(cutText(request.Err.Error(), int(limit))),
		final: request.Final,
		delay: q.retryDelay(request),
	}
	charge := fixedCharge + 2*Bytes(len(reported.text))
	slot, err := q.reserve(ctx, &q.progress, charge, false)
	if err != nil {
		return refused, err
	}
	slot.kind, slot.token, slot.failure = failCommand, request.Token, reported
	result, err := q.run(ctx, &q.progress, slot)
	if err != nil {
		return FailResult{Decision: result.Decision}, err
	}
	reported.result.Decision = result.Decision
	return reported.result, nil
}

// retryDelay asks the policy only about an attempt that will be retried.
func (q *Queue) retryDelay(request FailRequest) time.Duration {
	if request.Final {
		return 0
	}
	// currentClaimLocked compares the whole token, so its ID needs no other check.
	id, _ := decodeID(request.Token.bytes[24:48])
	q.mu.Lock()
	index := q.currentClaimLocked(id, request.Token)
	if index < 0 {
		q.mu.Unlock()
		return 0
	}
	current := q.claims[index].delivery
	q.mu.Unlock()
	if current.Attempt >= current.MaxAttempts {
		return 0
	}

	delay := time.Duration(-1)
	if policy := q.config.Retry.Policy; policy != nil {
		delay = policy.RetryDelay(FailedAttempt{
			ID: id, Attempt: current.Attempt, MaxAttempts: current.MaxAttempts, Err: request.Err,
		})
	}
	if delay < 0 {
		return defaultRetryDelay(current.Attempt)
	}
	return delay
}

// cutText keeps at most limit bytes and never splits a character of valid UTF-8.
func cutText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	if utf8.ValidString(text) {
		for !utf8.RuneStart(text[limit]) {
			limit--
		}
	}
	return text[:limit]
}

// unresolvedAttempt refuses a token that is no longer current or that was acknowledged.
func (q *Queue) unresolvedAttempt(
	ctx context.Context,
	token Token,
) (currentAttempt, error) {
	attempt, acknowledged, err := q.findAttempt(ctx, token)
	if err != nil {
		return currentAttempt{}, err
	}
	if acknowledged {
		return currentAttempt{}, ErrStaleToken
	}
	return attempt, nil
}

func (q *Queue) applyFail(
	ctx context.Context,
	slot *command,
	metadata storeMetadata,
	nearLimit bool,
) (storeMetadata, error) {
	attempt, err := q.unresolvedAttempt(ctx, slot.token)
	if err != nil {
		return storeMetadata{}, err
	}

	reported := slot.failure
	if attempt.canceled {
		reported.result = FailResult{Attempt: attempt.Attempt, Dropped: true}
		return q.dropCanceled(ctx, slot, attempt, metadata)
	}
	now := time.Now()
	result := FailResult{Attempt: attempt.Attempt}
	metadata = metadata.withoutWaiting(receiptReady, attempt.Attempt > 1, attempt.limit)
	if reported.final || attempt.Attempt >= attempt.MaxAttempts {
		result.Dead = true
		reported.deadAt = ceilMillis(now)
		metadata = metadata.withDead(attempt.keyChoice)
	} else {
		result.RetryAt = ceilMillis(now.Add(reported.delay))
		metadata = metadata.withRetry(attempt.limit)
	}
	storage, id := q.opened.storage, slot.token.bytes[24:48]
	err = storage.failAttempt(
		ctx,
		id,
		attempt.Attempt,
		attempt.MaxAttempts,
		now,
		result.RetryAt,
	)
	if err != nil {
		return storeMetadata{}, err
	}
	if result.Dead {
		// A promotion can need pages, so it comes before the text, which takes only what is left.
		metadata, err = slot.promoted.promoteNext(ctx, storage, attempt.key, metadata)
		if err != nil {
			return storeMetadata{}, err
		}
	}
	text := reported.text
	if nearLimit {
		text, err = storage.textToStore(ctx, text, metadata)
		if err != nil {
			return storeMetadata{}, err
		}
	}
	if _, err := storage.conn.ExecContext(ctx,
		"REPLACE INTO failures VALUES(?,?)", id, text); err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}
	reported.result = result
	return metadata, nil
}
