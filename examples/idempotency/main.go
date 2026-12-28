// Idempotency applies the records of a durable queue through an HTTP service, and none of them
// twice. Each POST carries an idempotency key made from the ID of its record. The service stores
// the change and a receipt with that key in one transaction, and answers a repeated key with the
// saved receipt. If a POST gets no clear answer, the client asks for the receipt with a GET. The
// worker acknowledges a record only when the receipt matches its request.
//
// To see a repeat, stop the first run between the change and the Ack, and then run it again:
//
//	go run ./examples/idempotency -directory /path/on/local/disk/queue \
//		-destination /path/on/local/disk/inventory.sqlite -stop-after-commit
//	go run ./examples/idempotency -directory /path/on/local/disk/queue \
//		-destination /path/on/local/disk/inventory.sqlite
//
// The second run reports already_applied=1 for the record whose change was already stored. The
// program runs the worker, the client, and the service in one process.
//
// Read source.go, work in worker.go, apply in client.go, and handleApply in server.go. Then
// serveAndWork in owner.go shows a shutdown in a safe order. You can skip response.go, a strict
// decoder, and listener.go, which limits the connections.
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

	store, err := inventory.Open(ctx, destinationPath, maxDestinationReceipts)
	if err != nil {
		return errors.Join(err, queue.Close(context.WithoutCancel(ctx)))
	}
	// After the start, serveAndWork closes both.
	handedOver := false
	defer func() {
		if !handedOver {
			err = errors.Join(err, store.Close(), queue.Close(context.WithoutCancel(ctx)))
		}
	}()

	if err := submitSource(ctx, queue); err != nil {
		return err
	}
	// Without further submissions, Receive returns ErrDrained once no record is left.
	queue.StopAdmission()

	listener, err := listenLoopback(ctx)
	if err != nil {
		return err
	}
	client, err := newAdjustmentClient("http://" + listener.Addr().String())
	if err != nil {
		return errors.Join(err, listener.Close())
	}

	handedOver = true
	return serveAndWork(ctx, resources{
		queue:           queue,
		store:           store,
		listener:        listener,
		gate:            newRequestGate(store, newHandler(store)),
		client:          client,
		output:          stdout,
		stopAfterCommit: *stopAfterCommit,
	})
}
