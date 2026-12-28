// Transactional applies the records of a durable queue to another database, and none of them twice.
// It stores the change and a receipt with the ID of the record in one transaction, and
// acknowledges the record only after that commit. If the program stops between the two, the queue
// delivers the record again, the database finds the receipt, and nothing changes twice.
//
// To see that, stop the first run between the commit and the Ack, and then run it again:
//
//	go run ./examples/transactional -directory /path/on/local/disk/queue \
//		-destination /path/on/local/disk/inventory.sqlite -stop-after-commit
//	go run ./examples/transactional -directory /path/on/local/disk/queue \
//		-destination /path/on/local/disk/inventory.sqlite
//
// The second run reports duplicates=1 for the record that was already applied. Read source.go, then
// work in worker.go, and then Store.Apply in examples/internal/inventory.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/examples/internal/inventory"
	"github.com/freshdresch/go-workq/examples/internal/localpath"
)

// maxDestinationReceipts is how many adjustments the inventory can hold.
const maxDestinationReceipts = 64

func main() {
	if err := run(context.Background(), os.Args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("transactional", flag.ContinueOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", "", "private queue directory")
	destination := flags.String("destination", "", "inventory database outside the queue directory")
	stopAfterCommit := flags.Bool("stop-after-commit", false, "stop after success before Ack")
	if len(args) == 0 {
		return errors.New("missing command name")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if *directory == "" || *destination == "" || flags.NArg() != 0 {
		return errors.New("use -directory and -destination with no positional arguments")
	}
	queuePath, destinationPath, err := localpath.ResolveSeparate(*directory, *destination)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)
	// Work that must finish after a stop, such as the Ack of an applied change, uses this context.
	uncanceled := context.WithoutCancel(ctx)

	queue, err := durable.Open(ctx, queuePath, exampleConfig())
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = fmt.Errorf(
				"%w\nonce the cause is fixed, it is safe to run the command again with the same paths", err,
			)
		}
	}()
	defer func() { err = errors.Join(err, queue.Close(uncanceled)) }()
	store, err := inventory.Open(ctx, destinationPath, maxDestinationReceipts)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()

	if err := submitSource(ctx, queue); err != nil {
		return err
	}
	// Without further submissions, Receive returns ErrDrained once no record is left.
	queue.StopAdmission()
	counts, workErr := work(ctx, uncanceled, queue, store, stdout, *stopAfterCommit, nil)
	if workErr == nil {
		workErr = checkAcknowledged(ctx, queue)
	}

	snapshotCtx, cancel := context.WithTimeout(uncanceled, operationTimeout)
	defer cancel()
	snapshot, snapshotErr := store.Snapshot(snapshotCtx)
	_, outputErr := fmt.Fprintf(
		stdout,
		"attempts=%d commits=%d duplicates=%d acknowledged=%d\n",
		counts.attempts, counts.commits, counts.duplicates, counts.acknowledged,
	)
	if snapshotErr == nil {
		_, stateErr := fmt.Fprintf(
			stdout,
			"quantity=%d adjustments=%d\n",
			snapshot.Quantity, snapshot.Adjustments,
		)
		outputErr = errors.Join(outputErr, stateErr)
	}
	return errors.Join(workErr, snapshotErr, outputErr)
}
