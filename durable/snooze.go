package durable

import (
	"context"
	"fmt"
	"time"
)

// snooze is the part of a command that only Snooze uses. The coordinator owns it from the
// handoff until the command finishes.
type snooze struct {
	delay   time.Duration
	dueAt   time.Time
	dropped bool
}

// Snooze ends a current attempt and makes the record due again after request.Delay. The attempt
// does not count, and the record keeps its failed attempts and last error. Stop processing
// before calling it. A record can be snoozed any number of times. One that [Queue.Cancel] canceled
// is dropped instead. A repeated Snooze returns
// [ErrStaleToken] even if the first one was applied. Cancellation after handoff can return
// Unknown. It returns [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) Snooze(ctx context.Context, request SnoozeRequest) (SnoozeResult, error) {
	refused := SnoozeResult{Decision: NotApplied}
	if ctx == nil {
		return refused, errNilContext
	}
	if request.Delay < 0 {
		return refused, fmt.Errorf(
			"SnoozeRequest.Delay of %v is negative: %w", request.Delay, ErrInvalidInput,
		)
	}
	if q.config.Policy.Format != FormatV2 {
		return refused, ErrUnsupported
	}

	slot, err := q.reserve(ctx, &q.progress, fixedCharge, false)
	if err != nil {
		return refused, err
	}
	requested := &snooze{delay: request.Delay}
	slot.kind, slot.token, slot.snooze = snoozeCommand, request.Token, requested
	result, err := q.run(ctx, &q.progress, slot)
	if err != nil {
		return SnoozeResult{Decision: result.Decision}, err
	}
	return SnoozeResult{
		Decision: result.Decision, DueAt: requested.dueAt, Dropped: requested.dropped,
	}, nil
}

func (q *Queue) applySnooze(
	ctx context.Context,
	slot *command,
	metadata storeMetadata,
) (storeMetadata, error) {
	attempt, err := q.unresolvedAttempt(ctx, slot.token)
	if err != nil {
		return storeMetadata{}, err
	}
	if attempt.canceled {
		slot.snooze.dropped = true
		return q.dropCanceled(ctx, slot, attempt, metadata)
	}
	dueAt := time.Now().Add(slot.snooze.delay)
	if !storable(dueAt) {
		return storeMetadata{}, fmt.Errorf(
			"SnoozeRequest.Delay of %v ends after the year 2262: %w", slot.snooze.delay, ErrInvalidInput,
		)
	}

	dueAt = ceilMillis(dueAt)
	stateAt := storedMillis(dueAt)
	err = q.opened.storage.changeOne(
		ctx,
		"UPDATE receipts SET state=2,state_at=?,started=0 WHERE id=? AND state=0 AND started=1",
		stateAt[:],
		slot.token.bytes[24:48],
	)
	if err != nil {
		return storeMetadata{}, err
	}
	slot.snooze.dueAt, slot.dueAt = dueAt, dueAt
	metadata = metadata.withoutWaiting(receiptReady, attempt.Attempt > 1, attempt.limit)
	if attempt.Attempt > 1 {
		metadata = metadata.withRetry(attempt.limit)
	} else {
		metadata.delayed++
	}
	return metadata, nil
}
