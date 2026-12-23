// Durable demonstrates a bounded feeder from SQLite to caller-owned runner workers.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/runner"
)

func main() {
	if err := run(
		context.Background(),
		os.Args,
		os.Getenv,
		os.Stdin,
		os.Stdout,
		os.Stderr,
	); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	_ io.Reader,
	stdout, stderr io.Writer,
) (err error) {
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", getenv("DURABLE_DIRECTORY"), "private queue directory")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if *directory == "" || flags.NArg() != 0 {
		return errors.New("use -directory or DURABLE_DIRECTORY with no positional arguments")
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	config, err := exampleConfig()
	if err != nil {
		return err
	}
	queue, err := durable.Open(ctx, *directory, config)
	if err != nil {
		return err
	}
	// supervise joins the feeder and every callback before this closes Ack service.
	defer func() { err = errors.Join(err, queue.Close(context.Background())) }()
	entries := sourceEntries()
	result, err := queue.SubmitBatch(ctx, entries)
	if err != nil {
		return fmt.Errorf(
			"submit source records (%s, retain IDs for reconciliation): %w",
			result.Decision, err,
		)
	}
	queue.StopAdmission()
	if err := supervise(ctx, queue, printRecords(stdout)); err != nil {
		return err
	}
	if err := checkAcknowledged(ctx, queue, entries); err != nil {
		return err
	}
	_, err = fmt.Fprintln(stdout, "all source records acknowledged")
	return err
}

func exampleConfig() (durable.Config, error) {
	policy := durable.DurablePolicy{
		Profile: "sqlite-wal-v2", MaxPayload: 64 << 10, MaxCodec: 256,
		MaxPendingItems: 10000, MaxPendingPayload: 64 << 20,
		MaxReceipts: 20000, MaxProducers: 512, DatabaseLimit: 2 << 30,
	}
	runtime, err := durable.DefaultRuntime(policy)
	if err != nil {
		return durable.Config{}, err
	}
	// This is an observed refusal threshold, not reserved disk or a hard WAL cap.
	runtime.SQLite.WALRefusal = 64 << 20
	return durable.Config{
		Policy: policy, Durability: durable.Synchronized, Runtime: runtime,
		// The default delays before the two retries are about 1 and 16 seconds.
		Retry: durable.RetryConfig{MaxAttempts: 3},
	}, nil
}

// checkAcknowledged returns an error that describes each entry that was not acknowledged.
func checkAcknowledged(
	ctx context.Context,
	queue *durable.Queue,
	entries []durable.Entry,
) error {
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
		switch status.Kind {
		case durable.Acknowledged:
		case durable.Dead:
			problems = append(problems, describeDead(ctx, queue, status.ID))
		default:
			problems = append(problems, fmt.Errorf(
				"source sequence %d is %s, not acknowledged", status.ID.Sequence, status.Kind,
			))
		}
	}
	return errors.Join(problems...)
}

func describeDead(ctx context.Context, queue *durable.Queue, id durable.ID) error {
	record, err := queue.LookupAttempts(ctx, id)
	if err != nil {
		return fmt.Errorf("look up attempts of source sequence %d: %w", id.Sequence, err)
	}
	return fmt.Errorf(
		"source sequence %d died at %s after %d failed attempts (last error %q), "+
			"fix the cause, then call RetryNow or Drop before the record expires",
		id.Sequence, record.DeadAt.Format(time.RFC3339), record.FailedAttempts, record.LastError,
	)
}

func sourceEntries() []durable.Entry {
	// The producer identifies this fixed source. Repeated runs keep IDs and bytes identical.
	producer := [16]byte{'d', 'e', 'm', 'o'}
	return []durable.Entry{
		{ID: durable.ID{Producer: producer, Sequence: 1}, Codec: "text", Payload: []byte("one")},
		{ID: durable.ID{Producer: producer, Sequence: 2}, Codec: "text", Payload: []byte("two")},
		{ID: durable.ID{Producer: producer, Sequence: 3}, Codec: "text", Payload: []byte("three")},
	}
}

func printRecords(output io.Writer) func(context.Context, []durable.Delivery) []runner.Result {
	return func(ctx context.Context, batch []durable.Delivery) []runner.Result {
		results := make([]runner.Result, len(batch))
		for index, delivery := range batch {
			if err := ctx.Err(); err != nil {
				results[index] = runner.PeerCanceled(ctx)
				continue
			}
			// Printing is a demonstration effect and can repeat after a crash before Ack.
			_, err := fmt.Fprintf(output, "%d: %s\n", delivery.ID.Sequence, delivery.Payload)
			if err != nil {
				results[index] = runner.Result{State: runner.ResultFailed, Err: err}
			}
		}
		return results
	}
}

func supervise(
	ctx context.Context,
	queue *durable.Queue,
	handler func(context.Context, []durable.Delivery) []runner.Result,
) error {
	// One worker makes the example's output writer single-owner. The caller owns its runner.
	failures := make(chan error, 1)
	workers, err := runner.New(runner.Config[durable.Delivery]{
		Capacity: 4, Workers: 1, Handler: handler,
		OnTerminal: terminalCallback(queue, failures),
		// One failed record must not stop the others. The queue retries it.
		FailureMode: runner.Continue,
	})
	if err != nil {
		return err
	}
	feedCtx, stopFeeder := context.WithCancel(ctx)
	defer stopFeeder()
	feederDone := make(chan error, 1)
	go func() { feederDone <- feed(feedCtx, queue, workers) }()
	var cause error
	feederJoined := false
	select {
	case cause = <-feederDone:
		feederJoined = true
	case cause = <-failures:
	case <-workers.Aborting():
		cause = workers.AbortCause()
	case <-queue.Stopping():
		cause = errors.New("durable queue stopped, reconcile source IDs")
	case <-ctx.Done():
		cause = ctx.Err()
	}
	queue.StopDelivery()
	stopFeeder()
	if cause != nil {
		workers.Abort(cause)
	}
	if !feederJoined {
		cause = errors.Join(cause, <-feederDone)
	}
	// Keep the queue open through every terminal callback, including abort cleanup.
	err = workers.Shutdown(context.Background())
	if workers.AbortCause() == nil {
		// Only handler failures remain, and the queue recorded each of them.
		return cause
	}
	return errors.Join(cause, err)
}

func terminalCallback(
	queue *durable.Queue,
	failures chan<- error,
) func(durable.Delivery, runner.ItemOutcome) error {
	return func(delivery durable.Delivery, outcome runner.ItemOutcome) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := resolve(ctx, queue, delivery.Token, outcome)
		if err == nil {
			return nil
		}
		failure := fmt.Errorf(
			"source sequence %d, reconcile before repeating effect: %w",
			delivery.ID.Sequence, err,
		)
		// Never join this callback's own runner. The supervisor owns shutdown.
		select {
		case failures <- failure:
		default:
		}
		return failure
	}
}

// resolve requires that the handler has returned, so nothing still uses the attempt.
func resolve(
	ctx context.Context,
	queue *durable.Queue,
	token durable.Token,
	outcome runner.ItemOutcome,
) error {
	switch outcome.State {
	case runner.TerminalSucceeded:
		result, err := queue.AckBatch(ctx, []durable.Token{token})
		if err != nil {
			return fmt.Errorf("ack (%s): %w", result.Decision, err)
		}
	case runner.TerminalFailed:
		result, err := queue.Fail(ctx, durable.FailRequest{Token: token, Err: outcome.Err})
		if err != nil {
			return fmt.Errorf("fail (%s): %w", result.Decision, err)
		}
	case runner.TerminalAbandoned:
		if err := queue.Release(token); err != nil {
			return fmt.Errorf("release: %w", err)
		}
	}
	return nil
}

func feed(
	ctx context.Context,
	queue *durable.Queue,
	workers *runner.Runner[durable.Delivery],
) error {
	for {
		deliveries, err := queue.Receive(ctx, 4)
		if errors.Is(err, durable.ErrDrained) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := transfer(ctx, queue, workers, deliveries); err != nil {
			return err
		}
	}
}

func transfer(
	ctx context.Context,
	queue *durable.Queue,
	workers *runner.Runner[durable.Delivery],
	deliveries []durable.Delivery,
) (int, error) {
	accepted, err := workers.SubmitBatch(ctx, deliveries)
	// The accepted prefix belongs to the runner even on error. Only the suffix is ours.
	for _, delivery := range deliveries[accepted:] {
		err = errors.Join(err, queue.Release(delivery.Token))
	}
	// SubmitBatch returned and the suffix is no longer in use before Release permits redelivery.
	return accepted, err
}
