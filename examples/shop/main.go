// Shop is a small web shop on a durable queue. It shows how limits, retries, priorities, order,
// delayed jobs, and the status page work together. Its payment API and its mail are simulated.
//
//	go run ./examples/shop -directory /path/on/local/disk/shop -every 400ms
//
// It prints the address of the shop, and that of the status page with its password. Stop it with
// Ctrl+C and start it again with the same directory, and the jobs go on.
package main

import (
	"bytes"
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
	flags := flag.NewFlagSet(args[0], flag.ExitOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", "", "absolute path of the directory for all data")
	address := flags.String("address", "127.0.0.1:8080", "address of the shop")
	password := flags.String("password", "", "password of the status page (default random)")
	every := flags.Duration("every", 0, "place an order this often, such as 400ms")
	_ = flags.Parse(args[1:]) // An error has already ended the program.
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
		return fmt.Errorf("open the database of the shop: %w", err)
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
		return fmt.Errorf("open the queue: %w", err)
	}
	defer func() { err = errors.Join(err, queue.Close()) }()

	shop := &teaShop{
		queue: queue, database: database, logger: logger,
		payments: &paymentAPI{database: database},
	}
	shop.handleJobs()
	// The last report was only in memory. A full queue must still start, or it never empties.
	if err := shop.submitReport(ctx); err != nil {
		logger.ErrorContext(ctx, "report not submitted", "err", err)
	}
	secret := cmp.Or(*password, rand.Text())
	handler, err := newHandler(shop, secret)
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

	var running sync.WaitGroup
	var runErr, serveErr error
	running.Go(func() {
		defer stop()
		// After an early stop, Run would only report that the queue is closed.
		if ctx.Err() == nil {
			// The signal must not stop the jobs before the server.
			runErr = queue.Run(context.WithoutCancel(ctx))
		}
	})
	running.Go(func() {
		defer stop()
		serveErr = server.Serve(listener)
	})
	if *every > 0 {
		running.Go(func() { shop.orderEvery(ctx, *every) })
	}
	const welcome = "shop:        http://%[1]s/\nstatus page: http://%[1]s/queue/\n" +
		"user:        %[2]s\npassword:    %[3]s\n"
	_, err = fmt.Fprintf(stdout, welcome, listener.Addr(), operator, secret)
	if err != nil {
		stop()
	}
	<-ctx.Done()
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(closing)
	if shutdownErr != nil {
		shutdownErr = fmt.Errorf("stop the server: %w", shutdownErr)
	}
	// This also stops Run and waits for its jobs. The deferred call returns the same error.
	_ = queue.Close()
	running.Wait()
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(err, runErr, serveErr, shutdownErr)
}

func newHandler(shop *teaShop, password string) (http.Handler, error) {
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

const operator = "operator"

// requireOperator is a simple sign-in. Use the one of your application in its place. It needs TLS
// if the address is not local, and the list of processes shows the flag with the password.
func requireOperator(password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, given, _ := r.BasicAuth()
		if subtle.ConstantTimeCompare([]byte(user), []byte(operator))&
			subtle.ConstantTimeCompare([]byte(given), []byte(password)) != 1 {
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

func handleShop(shop *teaShop) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		orders, err := shop.latestOrders(r.Context())
		var page bytes.Buffer
		if err == nil {
			err = pageTemplate.Execute(&page, map[string]any{
				// The number belongs to the form, so that sending it twice places one order.
				"Number":   newOrderNumber(),
				"Live":     r.URL.Query().Has("live"),
				"Payments": shop.payments.read(),
				"Report":   shop.report.Load(),
				"Orders":   orders,
			})
		}
		if err != nil {
			shop.logger.ErrorContext(r.Context(), "page not shown", "err", err)
			http.Error(w, "The shop has a problem. Try again later.", http.StatusInternalServerError)
			return
		}
		// An error means that the client has gone.
		_, _ = page.WriteTo(w)
	})
}

func handleOrder(shop *teaShop) http.Handler {
	prices := map[string]int64{"tea": 450, "mug": 1200, "teapot": 3900}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		if err := r.ParseForm(); err != nil {
			status := http.StatusBadRequest
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			http.Error(w, "The shop cannot read this form.", status)
			return
		}
		placed := order{
			Number: r.PostForm.Get("number"), Customer: r.PostForm.Get("customer"),
			Card: r.PostForm.Get("card"), Cents: prices[r.PostForm.Get("item")],
		}
		if !placed.valid() {
			http.Error(
				w, "The order needs a name of at most 40 characters, a card, and an item. "+
					"Open the shop again for a new form.", http.StatusBadRequest,
			)
			return
		}
		decision, err := shop.place(r.Context(), placed)
		if err == nil {
			http.Redirect(w, r, "/", http.StatusSeeOther)
			return
		}
		if errors.Is(err, durable.ErrConflict) {
			http.Error(
				w, "This form has already placed another order. Open the shop again to place a new one.",
				http.StatusConflict,
			)
			return
		}
		shop.logger.ErrorContext(r.Context(), "order failed", "order", placed.Number, "err", err)
		text := "The order was not placed. Try again later."
		if decision == durable.Unknown {
			text = "The shop does not know whether the order was placed. Send the same form again. " +
				"This is safe, because it has the same order number."
		}
		http.Error(w, text, http.StatusServiceUnavailable)
	})
}
