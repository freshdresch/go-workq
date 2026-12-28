package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/examples/internal/inventory"
)

const (
	operationTimeout = 5 * time.Second
	// maxTries applies to each submission, Apply, and Ack.
	maxTries = 3
)

var errStoppedAfterCommit = errors.New(
	"stopped after destination commit before Ack: restart with the same paths",
)

type workCounts struct {
	// attempts counts the calls of Apply.
	attempts     int
	commits      int
	duplicates   int
	acknowledged int
}

// submitSource returns nil once the queue has every source record.
func submitSource(ctx context.Context, queue *durable.Queue) error {
	entries := sourceEntries()
	for range maxTries {
		result, err := queue.SubmitBatch(ctx, entries)
		if err == nil {
			return nil
		}
		if result.Decision != durable.Unknown {
			return fmt.Errorf("submit source records (%s): %w", result.Decision, err)
		}

		// The queue may or may not have stored the records, so submit only those that it lacks.
		entries, err = absentEntries(ctx, queue)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
	}
	return errors.New("the queue still lacks source records: restart with the same paths")
}

// absentEntries returns the source entries that the queue does not have.
func absentEntries(ctx context.Context, queue *durable.Queue) ([]durable.Entry, error) {
	if err := queueHealth(queue); err != nil {
		return nil, err
	}
	statuses, err := queue.Lookup(ctx, sourceIDs())
	if err != nil {
		return nil, fmt.Errorf("look up source records: %w", err)
	}

	var absent []durable.Entry
	for index, entry := range sourceEntries() {
		switch kind := statuses[index].Kind; kind {
		case durable.StatusPending, durable.StatusAcknowledged:
			// The queue has it.
		case durable.StatusAbsent:
			absent = append(absent, entry)
		default:
			return nil, fmt.Errorf(
				"source sequence %d is %s, so it cannot be submitted again",
				entry.ID.Sequence, kind,
			)
		}
	}
	return absent, nil
}

// queueHealth returns an error once the queue has stopped.
func queueHealth(queue *durable.Queue) error {
	select {
	case <-queue.Stopping():
		return errors.New("the queue stopped: restart with the same paths")
	default:
		return nil
	}
}

// work applies and acknowledges records until the queue is drained, and stops at the first error.
// It returns the counts also with an error. It reports to the queue with uncanceled, so a stop
// cannot keep the result of an attempt from the queue. Only tests set afterApply.
func work(
	ctx, uncanceled context.Context,
	queue *durable.Queue,
	store *inventory.Store,
	output io.Writer,
	stopAfterCommit bool,
	afterApply func(),
) (workCounts, error) {
	var counts workCounts
	for {
		if err := ctx.Err(); err != nil {
			return counts, err
		}
		if err := queueHealth(queue); err != nil {
			return counts, err
		}

		deliveries, err := queue.Receive(ctx, 1)
		if errors.Is(err, durable.ErrDrained) {
			return counts, nil
		}
		if err != nil {
			return counts, err
		}
		delivery := deliveries[0]

		result, attempts, err := apply(ctx, store, effectRequest(delivery))
		counts.attempts += attempts
		if err != nil {
			err = fmt.Errorf("apply source sequence %d: %w", delivery.ID.Sequence, err)
			return counts, errors.Join(err, releaseOrFail(ctx, uncanceled, queue, delivery, err))
		}
		if result.Duplicate {
			counts.duplicates++
		} else {
			counts.commits++
		}
		if afterApply != nil {
			afterApply()
		}

		if stopAfterCommit {
			err := fmt.Errorf(
				"key=%s producer=%x sequence=%d destination=succeeded queue=pending: %w",
				result.AdjustmentID, delivery.ID.Producer, delivery.ID.Sequence, errStoppedAfterCommit,
			)
			return counts, errors.Join(err, releaseOrFail(ctx, uncanceled, queue, delivery, err))
		}

		// Acknowledge only now, because the destination has the change.
		ackCtx, cancel := context.WithTimeout(uncanceled, operationTimeout)
		err = acknowledge(ackCtx, queue, delivery)
		cancel()
		if err != nil {
			return counts, fmt.Errorf(
				"key=%s destination=succeeded, but not acknowledged: %w",
				result.AdjustmentID, err,
			)
		}
		counts.acknowledged++

		_, err = fmt.Fprintf(
			output,
			"key=%s producer=%x sequence=%d destination=succeeded duplicate=%t queue=acknowledged\n",
			result.AdjustmentID, delivery.ID.Producer, delivery.ID.Sequence, result.Duplicate,
		)
		if err != nil {
			return counts, err
		}
	}
}

// releaseOrFail ends an attempt without an Ack, so a later run gets the record again. It releases
// an attempt that only a stop ended, so that it does not count as failed.
func releaseOrFail(
	ctx, uncanceled context.Context,
	queue *durable.Queue,
	delivery durable.Delivery,
	cause error,
) error {
	reportCtx, cancel := context.WithTimeout(uncanceled, operationTimeout)
	defer cancel()
	if ctx.Err() != nil || errors.Is(cause, errStoppedAfterCommit) {
		_, err := queue.Release(reportCtx, delivery.Token)
		return err
	}
	_, err := queue.Fail(reportCtx, durable.FailRequest{Token: delivery.Token, Err: cause})
	return err
}

// apply repeats the same request while its outcome is unknown, which is safe because of its key. It
// also returns how many times it called Apply.
func apply(
	ctx context.Context,
	store *inventory.Store,
	request inventory.Request,
) (inventory.Result, int, error) {
	var lastErr error
	for attempt := 1; attempt <= maxTries; attempt++ {
		if err := ctx.Err(); err != nil {
			return inventory.Result{}, attempt - 1, err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, operationTimeout)
		result, err := store.Apply(attemptCtx, request)
		cancel()
		if err == nil {
			return result, attempt, nil
		}
		lastErr = err

		if errors.Is(err, inventory.ErrConflict) || errors.Is(err, inventory.ErrRejected) ||
			errors.Is(err, inventory.ErrCapacity) {
			return inventory.Result{}, attempt, err
		}
		// A failed store refuses every further call. The next run opens it again.
		select {
		case <-store.Failed():
			return inventory.Result{}, attempt, err
		default:
		}
	}
	return inventory.Result{}, maxTries, fmt.Errorf("apply failed %d times: %w", maxTries, lastErr)
}

// acknowledge returns nil only if the queue has stored the Ack.
func acknowledge(ctx context.Context, queue *durable.Queue, delivery durable.Delivery) error {
	for range maxTries {
		result, err := queue.AckBatch(ctx, []durable.Token{delivery.Token})
		if err == nil {
			return nil
		}
		if result.Decision != durable.Unknown {
			return fmt.Errorf(
				"acknowledge (%s), restart with the same paths: %w",
				result.Decision, err,
			)
		}

		// The queue may or may not have stored the Ack, so repeat it only if the record is pending.
		if err := queueHealth(queue); err != nil {
			return err
		}
		statuses, err := queue.Lookup(ctx, []durable.ID{delivery.ID})
		if err != nil {
			return fmt.Errorf("look up the record after its Ack: %w", err)
		}
		switch kind := statuses[0].Kind; kind {
		case durable.StatusAcknowledged:
			return nil
		case durable.StatusPending:
			// The Ack was not stored.
		default:
			return fmt.Errorf("source sequence %d is %s after its Ack", delivery.ID.Sequence, kind)
		}
	}
	return errors.New("the queue did not store the Ack: restart with the same paths")
}
