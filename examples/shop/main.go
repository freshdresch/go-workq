// Shop is a small web shop on a durable queue. It shows how an outbox table, limits, retries,
// priorities, order, the status page, and metrics work together. Its payment API and its mail are
// simulated.
//
//	go run ./examples/shop -directory /path/on/local/disk/shop -every 400ms
//
// It prints the address of the shop, and that of the status page with its password, which the
// metrics at /metrics need too. Stop it with Ctrl+C and start it again with the same directory, and
// the jobs go on.
//
// Start to read in shop.go, where place stores an order and charge pays it.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
)

func main() {
	err := run(context.Background(), os.Args, os.Getenv, os.Stdout, os.Stderr)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
) (err error) {
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", "", "absolute path of the directory for all data")
	address := flags.String("address", "127.0.0.1:8080", "address of the shop")
	every := flags.Duration("every", 0, "place an order this often, such as 400ms")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// A relative path would open another store if the program starts elsewhere.
	if !filepath.IsAbs(*directory) {
		return errors.New("use -directory with an absolute path")
	}
	// The list of processes would show a flag.
	password := cmp.Or(getenv("SHOP_PASSWORD"), rand.Text())
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)

	database, err := openDatabase(ctx, *directory)
	if err != nil {
		return fmt.Errorf("open the database of the shop: %w", err)
	}
	defer func() { err = errors.Join(err, database.Close()) }()
	shop := &teaShop{
		database: database, logger: slog.New(slog.NewTextHandler(stderr, nil)),
		payments: &paymentAPI{database: database}, newJob: make(chan struct{}, 1),
	}
	shop.queue, err = jobs.Open(ctx, filepath.Join(*directory, "queue"), jobs.Config{
		OnFailure: shop.handleFailure,
		OnAttempt: shop.attempts.Record,
		Store: durable.Config{Limits: []durable.Limit{{
			Name: paymentLimit, Starts: startsPerSecond, Burst: startsAtOnce, MaxRunning: maxRunning,
		}}},
	})
	if err != nil {
		return fmt.Errorf("open the queue: %w", err)
	}
	// After serve, this only returns the error of its Close again.
	defer func() { err = errors.Join(err, shop.queue.Close()) }()
	shop.handleJobs()
	if err := shop.flagLostOrders(ctx); err != nil {
		return fmt.Errorf("look for orders without a job: %w", err)
	}
	// The last report was only in memory.
	shop.submitReport(ctx)

	handler, err := newHandler(shop, password)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	const welcome = "shop:        http://%[1]s/\nstatus page: http://%[1]s%[2]s/\n" +
		"user:        %[3]s\npassword:    %[4]s\n"
	_, err = fmt.Fprintf(stdout, welcome, listener.Addr(), statusPrefix, operator, password)
	if err != nil {
		return errors.Join(err, listener.Close())
	}
	var customers sync.WaitGroup
	if *every > 0 {
		customers.Go(func() { shop.orderEvery(ctx, *every) })
	}
	server := &http.Server{
		Handler:      handler,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  time.Minute,
	}
	err = shop.serve(ctx, server, listener)
	stop()
	customers.Wait()
	return err
}

// serve runs the jobs, the relay of the outbox, and the server until ctx ends or one of them fails.
// It then stops the server first, because its requests may still need the queue.
func (s *teaShop) serve(ctx context.Context, server *http.Server, listener net.Listener) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	// Close stops the jobs and the relay, not the signal.
	working := context.WithoutCancel(ctx)
	var running sync.WaitGroup
	var runErr, relayErr, serveErr error
	running.Go(func() {
		defer stop()
		// After an early stop, Run would only report that the queue is closed.
		if ctx.Err() == nil {
			runErr = s.queue.Run(working)
		}
	})
	running.Go(func() {
		defer stop()
		if ctx.Err() == nil {
			relayErr = s.queue.RelayOutbox(working, outbox.Config{
				Source: outboxTable{s.database}, OnProblem: s.logOutboxProblem, Wake: s.newJob,
			})
		}
	})
	running.Go(func() {
		defer stop()
		serveErr = server.Serve(listener)
	})

	<-ctx.Done()
	closing, cancel := context.WithTimeout(working, 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(closing)
	// run handles the error of its own Close, which is the same.
	_ = s.queue.Close()
	running.Wait()
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(runErr, relayErr, serveErr, shutdownErr)
}
