package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/freshdresch/go-workq/durable"
)

var errStoppedAfterCommit = errors.New("stopped after destination commit before Ack")

type workCounts struct {
	// attempts counts the received records, not the HTTP requests.
	attempts       int
	applied        int
	alreadyApplied int
	foundByLookup  int
	acknowledged   int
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
// cannot keep the result of an attempt from the queue.
func work(
	ctx, uncanceled context.Context,
	queue *durable.Queue,
	client *adjustmentClient,
	output io.Writer,
	stopAfterCommit bool,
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

		counts.attempts++
		result, err := client.apply(ctx, effectRequest(delivery))
		if err != nil {
			err = fmt.Errorf("apply source sequence %d: %w", delivery.ID.Sequence, err)
			return counts, errors.Join(err, releaseOrFail(ctx, uncanceled, queue, delivery, err))
		}
		switch result.outcome {
		case applied:
			counts.applied++
		case alreadyApplied:
			counts.alreadyApplied++
		case foundByLookup:
			counts.foundByLookup++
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
			"key=%s producer=%x sequence=%d destination=succeeded outcome=%s queue=acknowledged\n",
			result.AdjustmentID, delivery.ID.Producer, delivery.ID.Sequence, result.outcome,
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

// acknowledge needs no retry. After an unknown result, the next run either finds the record
// acknowledged, or gets it again, and the destination answers the repeat with its receipt.
func acknowledge(ctx context.Context, queue *durable.Queue, delivery durable.Delivery) error {
	result, err := queue.AckBatch(ctx, []durable.Token{delivery.Token})
	if err != nil {
		return fmt.Errorf("acknowledge (%s): %w", result.Decision, err)
	}
	return nil
}
