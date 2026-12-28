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
	flags := flag.NewFlagSet("idempotency", flag.ContinueOnError)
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
	store, err := inventory.Open(ctx, destinationPath, 64)
	if err != nil {
		return errors.Join(err, queue.Close(context.WithoutCancel(ctx)))
	}
	// serveAndWork takes ownership only after startup succeeds.
	transferred := false
	defer func() {
		if !transferred {
			queue.StopDelivery()
			err = errors.Join(err, store.Close(), queue.Close(context.WithoutCancel(ctx)))
		}
	}()
	if err := submitSource(ctx, queue); err != nil {
		return err
	}
	queue.StopAdmission()
	listener, err := listenLoopback(ctx)
	if err != nil {
		return err
	}
	client, err := newAdjustmentClient("http://" + listener.Addr().String())
	if err != nil {
		return errors.Join(err, listener.Close())
	}
	admission := newRequestAdmission(store, newServer(store))
	transferred = true
	return serveAndWork(ctx, execution{
		queue: queue, store: store, listener: listener, admission: admission,
		client: client, output: stdout, stopAfterCommit: *stopAfterCommit,
	})
}
