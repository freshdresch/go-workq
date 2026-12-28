// Batches processes the records of a durable queue in batches, with a loop of its own. For a
// handler that takes one record at a time, use durable/worker, as the durable example does.
//
//	go run ./examples/batches -directory /path/on/local/disk/batch-queue
//
// It prints 20 records in batches of up to 4. A second run prints nothing, because the queue
// remembers the IDs of finished records for 7 days. Start reading in processBatches.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"slices"
	"sync"

	"github.com/freshdresch/go-workq/durable"
)

func main() {
	if err := run(context.Background(), os.Args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", "", "private queue directory")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if *directory == "" || flags.NArg() != 0 {
		return errors.New("use -directory with no positional arguments")
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)

	queue, err := durable.Open(ctx, *directory, exampleConfig())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close(context.Background())) }()
	return processSource(ctx, queue, printBatch(stdout))
}

// batchHandler handles all records of a batch, or returns an error that fails all of them, so one
// bad record can use up the attempts of the others. A batch can run again even after it succeeded,
// such as after a crash before the Ack, so its effects must be safe to repeat.
//
// ctx ends on an interrupt or when the queue stops. If the handler then returns an error, the
// records are released, so the attempt does not count. Only a queue that Close, Abort, or a fault
// stopped refuses that. A handler that ignores ctx delays the stop until it returns.
type batchHandler func(ctx context.Context, batch []durable.Delivery) error

// batchSize must not exceed Runtime.Batches.AckItems of the configuration, which is 256 by default,
// or the queue refuses the Ack of a full batch.
const batchSize = 4

// processSource returns nil only if every source record was acknowledged, now or by an earlier run.
func processSource(ctx context.Context, queue *durable.Queue, handler batchHandler) error {
	entries := sourceEntries()
	if _, err := queue.SubmitBatch(ctx, entries); err != nil {
		return fmt.Errorf("submit source records: %w", err)
	}
	queue.StopAdmission()
	if err := processBatches(ctx, queue, handler); err != nil {
		return err
	}

	ids := make([]durable.ID, len(entries))
	for index, entry := range entries {
		ids[index] = entry.ID
	}
	statuses, err := queue.Lookup(ctx, ids)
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

func exampleConfig() durable.Config {
	return durable.Config{
		// Every limit has a default, so set only those that you need to change.
		Policy: durable.Policy{
			MaxPayload:        64 << 10,
			MaxCodec:          256,
			MaxPendingItems:   10000,
			MaxPendingPayload: 64 << 20,
			MaxReceipts:       20000,
			MaxProducers:      512,
			DatabaseLimit:     2 << 30,
		},
		Durability: durable.Synchronized,
		// The default delays before the two retries are about 1 and 16 seconds.
		Retry: durable.RetryConfig{MaxAttempts: 3},
	}
}

func sourceEntries() []durable.Entry {
	// The IDs and payloads are fixed, so a second run submits the same records again.
	producer := durable.ProducerID("batches")
	entries := make([]durable.Entry, 20)
	for index := range entries {
		entries[index] = durable.Entry{
			ID:      durable.ID{Producer: producer, Sequence: uint64(index + 1)},
			Codec:   "text",
			Payload: fmt.Appendf(nil, "record %d", index+1),
		}
	}
	return entries
}

func printBatch(output io.Writer) batchHandler {
	return func(_ context.Context, batch []durable.Delivery) error {
		var lines bytes.Buffer
		for _, delivery := range batch {
			fmt.Fprintf(&lines, "%s\n", delivery.Payload)
		}
		// A write that fails partway prints some records again on the next attempt.
		_, err := output.Write(lines.Bytes())
		return err
	}
}

// processBatches returns nil once the queue is drained, and ErrStopped after StopDelivery. Close
// the queue only after it returns. Several calls can share a queue if the handler supports
// concurrent calls.
func processBatches(ctx context.Context, queue *durable.Queue, handler batchHandler) error {
	var watcher sync.WaitGroup
	defer watcher.Wait()
	handlerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watcher.Go(func() {
		select {
		case <-queue.Stopping():
			cancel()
		case <-handlerCtx.Done():
		}
	})

	for {
		batch, err := queue.Receive(ctx, batchSize)
		if errors.Is(err, durable.ErrDrained) {
			return nil
		}
		if err != nil {
			return err
		}

		interrupted, handlerErr := handle(handlerCtx, handler, batch)
		if err := settle(queue, batch, interrupted, handlerErr); err != nil {
			return err
		}
	}
}

// handle calls handler and turns a panic into an error. A panic never counts as interrupted, so its
// attempt counts as failed. The queue stores only the first 900 bytes of the error.
func handle(
	ctx context.Context,
	handler batchHandler,
	batch []durable.Delivery,
) (interrupted bool, err error) {
	returned := false
	defer func() {
		// With GODEBUG=panicnil=1, recover also returns nil for a panic.
		value := recover()
		if !returned {
			err = fmt.Errorf("handler panicked: %v\n%s", value, debug.Stack())
		}
	}()

	// The handler gets a copy, so it can filter its batch without changing what is settled.
	err = handler(ctx, slices.Clone(batch))
	if err != nil {
		// Unlike the queue, Errorf survives an Error method that panics.
		err = fmt.Errorf("handler failed: %w", err)
	}
	returned = true
	return ctx.Err() != nil, err
}

// settle reports the result of the handler for every record. It returns an error that names each
// record whose result the queue did not confirm. Its context never ends, so an interrupt cannot
// leave a result unknown.
func settle(
	queue *durable.Queue,
	batch []durable.Delivery,
	interrupted bool,
	handlerErr error,
) error {
	ctx := context.Background()
	if handlerErr == nil {
		if err := acknowledge(ctx, queue, batch); err != nil {
			return releaseUnconfirmed(ctx, queue, batch, "handler succeeded", err)
		}
		return nil
	}

	for index, delivery := range batch {
		var err error
		if interrupted {
			_, err = queue.Release(ctx, delivery.Token)
		} else {
			_, err = queue.Fail(ctx, durable.FailRequest{Token: delivery.Token, Err: handlerErr})
		}
		if err != nil {
			return releaseUnconfirmed(ctx, queue, batch[index:], handlerErr.Error(), err)
		}
	}
	return nil
}

func acknowledge(ctx context.Context, queue *durable.Queue, batch []durable.Delivery) error {
	tokens := make([]durable.Token, len(batch))
	for index, delivery := range batch {
		tokens[index] = delivery.Token
	}
	_, err := queue.AckBatch(ctx, tokens)
	return err
}

// releaseUnconfirmed gives back the records whose result the queue did not take because of cause,
// and returns an error that names them.
func releaseUnconfirmed(
	ctx context.Context,
	queue *durable.Queue,
	batch []durable.Delivery,
	outcome string,
	cause error,
) error {
	sequences := make([]uint64, len(batch))
	for index, delivery := range batch {
		sequences[index] = delivery.ID.Sequence
		// A queue that stopped for maintenance still takes a release, so the attempt does not count.
		// After any other stop, it refuses this too, and the next Open counts the attempt.
		_, _ = queue.Release(ctx, delivery.Token)
	}
	return fmt.Errorf(
		"source sequences %d not confirmed (%s), so they can run again: %w",
		sequences, outcome, cause,
	)
}
