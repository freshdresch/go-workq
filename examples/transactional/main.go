// Transactional applies inventory adjustments and receipts in one destination transaction.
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
	_ func(string) string,
	_ io.Reader,
	stdout, stderr io.Writer,
) (err error) {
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
	config := exampleConfig()
	if _, statErr := os.Stat(queuePath); statErr == nil {
		if _, err := durable.Inspect(ctx, queuePath, sourceIDs()); err != nil {
			return fmt.Errorf("inspect existing queue before restart: %w", err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	queue, err := durable.Open(ctx, queuePath, config)
	if err != nil {
		return err
	}
	// All calls are synchronous. Closure retains ownership until native cleanup returns.
	defer func() {
		queue.StopDelivery()
		err = errors.Join(err, queue.Close(context.WithoutCancel(ctx)))
	}()
	store, err := inventory.Open(ctx, destinationPath, 64)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if err := submitSource(ctx, queue); err != nil {
		return err
	}
	queue.StopAdmission()
	observed, workErr := work(
		ctx,
		context.WithoutCancel(ctx),
		queue,
		store,
		stdout,
		*stopAfterCommit,
		nil,
	)
	snapshotCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), operationTimeout)
	defer cancel()
	snapshot, snapshotErr := store.Snapshot(snapshotCtx)
	_, outputErr := fmt.Fprintf(
		stdout,
		"attempts=%d commits=%d duplicates=%d acknowledged=%d\n",
		observed.attempts, observed.commits, observed.duplicates, observed.acknowledged,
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
