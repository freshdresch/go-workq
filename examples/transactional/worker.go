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

const operationTimeout = 5 * time.Second
const maxAttempts = 3

var errInterrupted = errors.New(
	"stopped after destination commit before Ack: restart with the same paths",
)

type observations struct {
	attempts     int
	commits      int
	duplicates   int
	acknowledged int
}

func submitSource(ctx context.Context, queue *durable.Queue) error {
	entries := sourceEntries()
	for range maxAttempts {
		result, err := queue.SubmitBatch(ctx, entries)
		if result.Decision == durable.Applied {
			return err
		}
		if result.Decision != durable.Unknown {
			return fmt.Errorf("submit source (%s), reconcile original IDs: %w", result.Decision, err)
		}
		if err := queueHealth(queue); err != nil {
			return err
		}
		statuses, err := queue.Lookup(ctx, sourceIDs())
		if err != nil {
			return fmt.Errorf("resolve submission, retain original IDs: %w", err)
		}
		entries = nil
		originals := sourceEntries()
		for index, status := range statuses {
			switch status.Kind {
			case durable.StatusPending, durable.StatusAcknowledged:
			case durable.StatusAbsent:
				entries = append(entries, originals[index])
			default:
				return fmt.Errorf(
					"source sequence %d is %s: reconciliation required",
					status.ID.Sequence, status.Kind,
				)
			}
		}
		if len(entries) == 0 {
			return nil
		}
	}
	return errors.New("submission reconciliation exhausted: retain original IDs and restart")
}

func queueHealth(queue *durable.Queue) error {
	select {
	case <-queue.Stopping():
		return errors.New("queue stopped: close, inspect, and restart before reconciliation")
	default:
		return nil
	}
}

// work returns observations even on failure so diagnostics do not imply completion.
func work(
	ctx, ackParent context.Context,
	queue *durable.Queue,
	store *inventory.Store,
	output io.Writer,
	stopAfterCommit bool,
	afterApply func(),
) (observations, error) {
	var observed observations
	for {
		if err := ctx.Err(); err != nil {
			return observed, err
		}
		if err := queueHealth(queue); err != nil {
			return observed, err
		}
		deliveries, err := queue.Receive(ctx, 1)
		if errors.Is(err, durable.ErrDrained) {
			return observed, nil
		}
		if err != nil {
			return observed, err
		}
		delivery := deliveries[0]
		result, attempts, err := apply(ctx, store, effectRequest(delivery))
		observed.attempts += attempts
		if err != nil {
			err = fmt.Errorf("apply source sequence %d, leave pending: %w", delivery.ID.Sequence, err)
			return observed, errors.Join(err, endAttempt(ctx, ackParent, queue, delivery, err))
		}
		if result.Duplicate {
			observed.duplicates++
		} else {
			observed.commits++
		}
		if afterApply != nil {
			afterApply()
		}
		if stopAfterCommit {
			err := fmt.Errorf(
				"key=%s producer=%x sequence=%d destination=succeeded queue=pending: %w",
				result.AdjustmentID, delivery.ID.Producer, delivery.ID.Sequence, errInterrupted,
			)
			return observed, errors.Join(err, endAttempt(ctx, ackParent, queue, delivery, err))
		}
		ackCtx, cancel := context.WithTimeout(ackParent, operationTimeout)
		err = acknowledge(ackCtx, queue, delivery)
		cancel()
		if err != nil {
			return observed, fmt.Errorf(
				"destination key %s succeeded, queue unresolved: %w",
				result.AdjustmentID, err,
			)
		}
		observed.acknowledged++
		_, err = fmt.Fprintf(
			output,
			"key=%s producer=%x sequence=%d destination=succeeded duplicate=%t queue=acknowledged\n",
			result.AdjustmentID, delivery.ID.Producer, delivery.ID.Sequence, result.Duplicate,
		)
		if err != nil {
			return observed, err
		}
	}
}

// endAttempt reports a failed attempt, and the queue delivers the record again after a delay. An
// attempt that only a stop ended does not count, so endAttempt gives it back.
func endAttempt(
	ctx, reportParent context.Context,
	queue *durable.Queue,
	delivery durable.Delivery,
	cause error,
) error {
	reportCtx, cancel := context.WithTimeout(reportParent, operationTimeout)
	defer cancel()
	if ctx.Err() != nil || errors.Is(cause, errInterrupted) {
		_, err := queue.Release(reportCtx, delivery.Token)
		return err
	}
	_, err := queue.Fail(reportCtx, durable.FailRequest{Token: delivery.Token, Err: cause})
	return err
}

func apply(
	ctx context.Context,
	store *inventory.Store,
	request inventory.Request,
) (inventory.Result, int, error) {
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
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
		select {
		case <-store.Failed():
			return inventory.Result{}, attempt, err
		default:
		}
	}
	return inventory.Result{}, maxAttempts, fmt.Errorf("apply attempts exhausted: %w", lastErr)
}

func acknowledge(ctx context.Context, queue *durable.Queue, delivery durable.Delivery) error {
	for range maxAttempts {
		result, err := queue.AckBatch(ctx, []durable.Token{delivery.Token})
		if result.Decision == durable.Applied {
			return err
		}
		if result.Decision != durable.Unknown {
			return fmt.Errorf(
				"acknowledge (%s), restart to receive a current token: %w",
				result.Decision, err,
			)
		}
		if err := queueHealth(queue); err != nil {
			return err
		}
		statuses, err := queue.Lookup(ctx, []durable.ID{delivery.ID})
		if err != nil {
			return fmt.Errorf("resolve Ack: %w", err)
		}
		switch statuses[0].Kind {
		case durable.StatusAcknowledged:
			return nil
		case durable.StatusPending:
		default:
			return fmt.Errorf("resolve Ack: unexpected %s, reconciliation required", statuses[0].Kind)
		}
	}
	return errors.New("acknowledgment reconciliation exhausted: leave pending and restart")
}
