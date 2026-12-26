// Durable submits three fixed source records to a durable queue, prints them with a worker, and
// ends when no more work remains. A failed write is tried up to three times. If a record was not
// acknowledged, the command returns an error that describes it.
//
// A repeated run uses the same IDs and bytes, so acknowledged records do not print again until the
// queue removes their receipts after 7 days. A crash between printing and the Ack can repeat
// output, because printing leaves no receipt.
//
// The command cannot retry or drop a dead record, which expires after 7 days. To start over, use a
// new directory. A directory from the earlier v1 example returns ErrConfigMismatch. To keep its
// history, migrate it with Resize to the policy in exampleConfig.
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
	"github.com/freshdresch/go-workq/durable/worker"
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
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)
	config, err := exampleConfig()
	if err != nil {
		return err
	}
	queue, err := durable.Open(ctx, *directory, config)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close(context.Background())) }()
	return processSource(ctx, queue, stdout)
}

// processSource returns nil only if every source record was acknowledged, now or by an earlier run.
func processSource(ctx context.Context, queue *durable.Queue, output io.Writer) error {
	entries := sourceEntries()
	result, err := queue.SubmitBatch(ctx, entries)
	if err != nil {
		return fmt.Errorf(
			"submit source records (%s, retain IDs for reconciliation): %w",
			result.Decision, err,
		)
	}
	queue.StopAdmission()
	err = worker.Run(ctx, queue, worker.Config{
		// One worker makes the output writer single-owner.
		Workers: 1,
		Handler: printRecord(output),
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("interrupted, so records can remain: %w", err)
	}

	if err := checkAcknowledged(ctx, queue, entries); err != nil {
		return err
	}
	_, err = fmt.Fprintln(output, "all source records acknowledged")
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

func printRecord(output io.Writer) worker.Handler {
	return func(_ context.Context, delivery durable.Delivery) error {
		// Printing is a demonstration effect and can repeat, such as after a crash before the Ack.
		_, err := fmt.Fprintf(output, "%d: %s\n", delivery.ID.Sequence, delivery.Payload)
		return err
	}
}
