package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/examples/internal/inventory"
)

type resources struct {
	queue           *durable.Queue
	store           *inventory.Store
	listener        *limitedListener
	gate            *requestGate
	client          *adjustmentClient
	output          io.Writer
	stopAfterCommit bool

	// Tests set afterJoin, which runs when all goroutines have ended and nothing is closed yet.
	afterJoin func()
}

// serveAndWork runs the HTTP service and the worker until the worker is done, ctx ends, or one of
// them fails. It closes all resources before it returns.
func serveAndWork(ctx context.Context, owned resources) error {
	// Work that must finish after a stop, such as the Ack of an applied change, uses this context.
	uncanceled := context.WithoutCancel(ctx)

	requestCtx, cancelRequests := context.WithCancel(uncanceled)
	defer cancelRequests()
	server := newHTTPServer(owned.gate)
	server.BaseContext = func(net.Listener) context.Context { return requestCtx }
	var serveErr error
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		serveErr = server.Serve(owned.listener)
	}()

	workerCtx, cancelWorker := context.WithCancel(ctx)
	defer cancelWorker()
	var counts workCounts
	var workErr error
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		counts, workErr = work(
			workerCtx,
			uncanceled,
			owned.queue,
			owned.client,
			owned.output,
			owned.stopAfterCommit,
		)
		if workErr == nil {
			workErr = checkAcknowledged(workerCtx, owned.queue)
		}
	}()

	var stopErr error
	select {
	case <-workerDone:
	case <-serveDone:
		stopErr = errors.New("HTTP server stopped before worker completion")
	case <-ctx.Done():
		stopErr = ctx.Err()
	case <-owned.store.Failed():
		stopErr = fmt.Errorf("destination stopped: %w", inventory.ErrUnresolved)
	}

	// Let no new request and no new record in.
	owned.gate.close()
	owned.queue.StopDelivery()

	// End the work that still runs, and wait for all of it.
	cancelWorker()
	cancelRequests()
	<-workerDone
	shutdownErr := shutDown(uncanceled, server)
	<-serveDone
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}

	// Shutdown can give up while handlers still run, and they use the store.
	owned.gate.waitHandlers()
	if owned.afterJoin != nil {
		owned.afterJoin()
	}

	// Nothing uses the client, the store, or the queue anymore.
	owned.client.closeIdleConnections()
	outputErr := reportResults(uncanceled, owned.store, owned.output, counts)
	storeErr := owned.store.Close()
	queueErr := owned.queue.Close(uncanceled)
	return errors.Join(stopErr, workErr, shutdownErr, serveErr, outputErr, storeErr, queueErr)
}

// shutDown waits for running requests, and closes their connections if that takes too long.
func shutDown(ctx context.Context, server *http.Server) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	err := server.Shutdown(ctx)
	if err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}

func reportResults(
	ctx context.Context,
	store *inventory.Store,
	output io.Writer,
	counts workCounts,
) error {
	_, outputErr := fmt.Fprintf(
		output,
		"attempts=%d applied=%d already_applied=%d found_by_lookup=%d acknowledged=%d\n",
		counts.attempts,
		counts.applied,
		counts.alreadyApplied,
		counts.foundByLookup,
		counts.acknowledged,
	)

	snapshotCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	snapshot, snapshotErr := store.Snapshot(snapshotCtx)
	if snapshotErr != nil {
		return errors.Join(outputErr, snapshotErr)
	}
	_, stateErr := fmt.Fprintf(
		output,
		"quantity=%d adjustments=%d\n",
		snapshot.Quantity, snapshot.Adjustments,
	)
	return errors.Join(outputErr, stateErr)
}
