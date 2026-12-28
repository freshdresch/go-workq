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
	maxApplyTries    = 3
)

var errStoppedAfterCommit = errors.New("stopped after destination commit before Ack")

type workCounts struct {
	// attempts counts the calls of Apply.
	attempts     int
	commits      int
	duplicates   int
	acknowledged int
}

// submitSource submits every source record. After an error, even an unknown result, the next run
// can submit them all again, because the IDs are fixed and the queue ignores those that it has.
func submitSource(ctx context.Context, queue *durable.Queue) error {
	result, err := queue.SubmitBatch(ctx, sourceEntries())
	if err != nil {
		return fmt.Errorf("submit source records (%s): %w", result.Decision, err)
	}
	return nil
}

// checkAcknowledged returns an error for each source record that ended in another way, such as one
// that is dead. The queue also ignores those in a submission, and does not deliver them by itself.
func checkAcknowledged(ctx context.Context, queue *durable.Queue) error {
	statuses, err := queue.Lookup(ctx, sourceIDs())
	if err != nil {
		return fmt.Errorf("look up source records: %w", err)
	}

	var problems []error
	for _, status := range statuses {
		if status.Kind != durable.StatusAcknowledged {
			problems = append(problems, fmt.Errorf(
				"source sequence %d is %s, not acknowledged", status.ID.Sequence, status.Kind,
			))
		}
	}
	return errors.Join(problems...)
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
			return counts, fmt.Errorf("key=%s destination=succeeded: %w", result.AdjustmentID, err)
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
	for attempt := 1; attempt <= maxApplyTries; attempt++ {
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
	err := fmt.Errorf("apply failed %d times: %w", maxApplyTries, lastErr)
	return inventory.Result{}, maxApplyTries, err
}

// acknowledge needs no retry. After an unknown result, the next run either finds the record
// acknowledged, or gets it again, and the destination answers the repeat with its receipt.
func acknowledge(ctx context.Context, queue *durable.Queue, delivery durable.Delivery) error {
	result, err := queue.AckBatch(ctx, []durable.Token{delivery.Token})
	if err != nil {
		return fmt.Errorf("acknowledge (%s): %w", result.Decision, err)
	}
	return nil
}
