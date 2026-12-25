// Shop is a small web shop on a durable queue. It shows how limits, retries, priorities, order,
// delayed jobs, and the status page work together. Its payment API and its mail are simulated.
//
//	go run ./examples/shop -directory /path/on/local/disk/shop -every 400ms
//
// It prints the address of the shop, and that of the status page with its password. Stop it with
// Ctrl+C and start it again with the same directory, and the jobs go on.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	_ "embed" // For the page.
	"errors"
	"flag"
	"fmt"
	"html/template"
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
	"github.com/freshdresch/go-workq/durable/statuspage"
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
	directory := flags.String("directory", "", "absolute path of the directory for all data")
	address := flags.String("address", "127.0.0.1:8080", "address of the shop")
	password := flags.String("password", "", "password of the status page (default random)")
	every := flags.Duration("every", 0, "place an order this often, such as 400ms")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// A relative path would open another store if the program starts elsewhere.
	if !filepath.IsAbs(*directory) {
		return errors.New("use -directory with an absolute path")
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)

	database, err := openDatabase(ctx, *directory)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, database.Close()) }()
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	queue, err := jobs.Open(ctx, filepath.Join(*directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(logger),
		Store: durable.Config{Limits: []durable.Limit{
			{Name: paymentLimit, Starts: startsPerSecond, MaxRunning: maxRunning},
		}},
	})
	if err != nil {
		return err
	}
	// Close also stops Run and waits for the jobs that run, so it must come after the HTTP server.
	defer func() { err = errors.Join(err, queue.Close()) }()

	shop := &shop{queue: queue, database: database, payments: &paymentAPI{database: database}}
	shop.handleJobs()
	// The last report was only in memory.
	if err := shop.submitReport(ctx); err != nil {
		return err
	}
	operator := cmp.Or(*password, rand.Text())
	handler, err := newHandler(shop, operator)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:      handler,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  time.Minute,
	}

	failed := make(chan error, 2)
	// The signal must not stop the jobs before the server.
	go func() { failed <- queue.Run(context.WithoutCancel(ctx)) }()
	go func() { failed <- server.Serve(listener) }()
	var customers sync.WaitGroup
	if *every > 0 {
		customers.Go(func() { shop.orderEvery(ctx, *every, logger) })
	}
	const welcome = "shop:        http://%[1]s/\nstatus page: http://%[1]s/queue/\n" +
		"user:        operator\npassword:    %[2]s\n"
	_, err = fmt.Fprintf(stdout, welcome, listener.Addr(), operator)
	if err == nil {
		select {
		case <-ctx.Done():
		case err = <-failed:
		}
	}
	stop()
	customers.Wait()
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return errors.Join(err, server.Shutdown(closing))
}

func newHandler(shop *shop, password string) (http.Handler, error) {
	page, err := statuspage.NewHandler(shop.queue.Durable(), statuspage.Config{
		Prefix: statusPrefix, AllowChanges: true, FormatPayload: statuspage.JSON,
	})
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /{$}", handleShop(shop))
	mux.Handle("POST /orders", handleOrder(shop))
	mux.Handle(statusPrefix+"/", requireOperator(password, page))
	return http.NewCrossOriginProtection().Handler(mux), nil
}

// requireOperator is a simple sign-in. Use the one of your application in its place.
func requireOperator(password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, given, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(given), []byte(password)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="queue"`)
			http.Error(w, "sign in", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

//go:embed page.html
var pageSource string

var pageTemplate = template.Must(template.New("").Funcs(template.FuncMap{
	"money": func(cents int64) string { return fmt.Sprintf("€%d.%02d", cents/100, cents%100) },
}).Parse(pageSource))

func handleShop(shop *shop) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orders, err := shop.latestOrders(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		// An error means that the client has gone.
		_ = pageTemplate.Execute(w, map[string]any{
			// The number belongs to the form, so that sending it twice places one order.
			"Number":   newOrderNumber(),
			"Live":     r.URL.Query().Has("live"),
			"Payments": shop.payments.read(),
			"Report":   shop.report.Load(),
			"Orders":   orders,
		})
	})
}

func handleOrder(shop *shop) http.Handler {
	prices := map[string]int64{"tea": 450, "mug": 1200, "teapot": 3900}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		placed := order{
			Number: r.PostFormValue("number"), Customer: r.PostFormValue("customer"),
			Card: r.PostFormValue("card"), Cents: prices[r.PostFormValue("item")],
		}
		if placed.Number == "" || placed.Customer == "" || placed.Card == "" || placed.Cents == 0 {
			http.Error(w, "the order needs a number, customer, card, and item", http.StatusBadRequest)
			return
		}
		if err := shop.place(r.Context(), placed); err != nil {
			http.Error(w, "order not placed: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
}
