package jobs_test

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/worker"
)

type WelcomeEmail struct {
	UserID int64 `json:"user_id"`
}

func (WelcomeEmail) Kind() string { return "welcome_email" }

func Example() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	// A service instead runs until a signal cancels ctx.
	ctx, cancel := context.WithCancel(context.Background())
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
	})
	if err != nil {
		panic(err)
	}
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
		// A real effect passes job.ID.String() to its destination as an idempotency key.
		fmt.Println("welcome, user", job.Args.UserID)
		cancel()
		return nil
	})
	submission, err := queue.Submit(ctx, WelcomeEmail{UserID: 42})
	fmt.Println(submission.Decision, err)
	fmt.Println(queue.Run(ctx), queue.Close())
	// Output:
	// applied <nil>
	// welcome, user 42
	// <nil> <nil>
}

type Order struct {
	Number string `json:"number"`
}

func (Order) Kind() string { return "order" }

type Invoice struct {
	Order string `json:"order"`
	// Currency is new in this release. With omitempty, a job without it has the same bytes as before.
	Currency string `json:"currency,omitempty"`
}

func (Invoice) Kind() string { return "invoice" }

// submitInvoice can run again after a deployment that changed what it puts into the invoice. The
// queue then has the job of the earlier attempt with other arguments. That is as good as a success
// here, because the key names the order, and the function for invoices handles both forms.
func submitInvoice(ctx context.Context, queue *jobs.Queue, order jobs.Job[Order]) error {
	invoice := Invoice{Order: order.Args.Number, Currency: "EUR"}
	options := jobs.Options{Key: order.ID.String() + "/invoice"}
	_, err := queue.SubmitWith(ctx, invoice, options)
	if errors.Is(err, durable.ErrConflict) {
		return nil
	}
	return err
}

// The function of a job submits another job, and an earlier release has already done so.
func Example_submitFromAJob() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	ctx, cancel := context.WithCancel(context.Background())
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
	})
	if err != nil {
		panic(err)
	}
	jobs.Handle(queue, func(ctx context.Context, job jobs.Job[Order]) error {
		return submitInvoice(ctx, queue, job)
	})
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[Invoice]) error {
		currency := cmp.Or(job.Args.Currency, "USD")
		fmt.Println("invoice for order", job.Args.Order, "in", currency)
		cancel()
		return nil
	})

	order, err := queue.Submit(ctx, Order{Number: "123"})
	if err != nil {
		panic(err)
	}
	earlier := jobs.Options{Key: order.ID.String() + "/invoice"}
	if _, err := queue.SubmitWith(ctx, Invoice{Order: "123"}, earlier); err != nil {
		panic(err)
	}
	fmt.Println(queue.Run(ctx), queue.Close())
	// Output:
	// invoice for order 123 in USD
	// <nil> <nil>
}

// DeadJob is a job that alerts somebody about another job.
type DeadJob struct {
	ID string `json:"id"`
}

func (DeadJob) Kind() string { return "dead_job" }

// reportDead submits one alert for each death of a job, however often it is called for it.
func reportDead(
	ctx context.Context,
	queue *jobs.Queue,
	id durable.ID,
	kind string,
	attempts durable.Count,
) error {
	if kind == (DeadJob{}).Kind() {
		return nil // An alert that fails must not cause another one.
	}
	key := fmt.Sprintf("%s/%d", id, attempts)
	_, err := queue.SubmitWith(ctx, DeadJob{ID: id.String()}, jobs.Options{Key: key})
	if errors.Is(err, durable.ErrConflict) {
		return nil // An earlier release has reported it with other JSON.
	}
	return err
}

// reportDeadJobs also finds the jobs that died without a call of OnFailure.
func reportDeadJobs(ctx context.Context, queue *jobs.Queue) error {
	dead := durable.RecordQuery{List: durable.ListDead}
	for record, err := range queue.Durable().Records(ctx, dead) {
		if err != nil {
			return err
		}
		err := reportDead(ctx, queue, record.ID, record.Codec, record.FailedAttempts)
		if err != nil {
			return err
		}
	}
	return nil
}

func openWithAlerts(ctx context.Context, directory string) (*jobs.Queue, error) {
	logger := slog.New(slog.DiscardHandler)
	logFailure := jobs.LogFailures(logger)
	var queue *jobs.Queue
	queue, err := jobs.Open(ctx, directory, jobs.Config{
		OnFailure: func(ctx context.Context, failure worker.Failure) {
			logFailure(ctx, failure)
			if !failure.Result.Dead {
				return
			}
			delivery := failure.Delivery
			err := reportDead(ctx, queue, delivery.ID, delivery.Codec, delivery.Attempt)
			if err != nil {
				logger.ErrorContext(ctx, "dead job not reported", "err", err)
			}
		},
	})
	if err != nil {
		return nil, err
	}

	jobs.HandleWith(queue, func(context.Context, jobs.Job[WelcomeEmail]) error {
		return errors.New("no such address")
	}, jobs.KindOptions{MaxAttempts: 1})
	jobs.Handle(queue, func(ctx context.Context, job jobs.Job[DeadJob]) error {
		id, err := durable.ParseID(job.Args.ID)
		if err != nil {
			return jobs.Final(err)
		}
		record, err := queue.Durable().LookupRecord(ctx, id)
		if errors.Is(err, durable.ErrNotFound) {
			return nil // Somebody has dropped the job, or a retry has succeeded.
		}
		if err != nil {
			return err
		}
		if record.State != durable.RecordDead {
			return nil // Somebody has retried the job.
		}
		fmt.Printf("alert: %s is dead: %s\n", record.Codec, record.LastError)
		return nil
	})
	return queue, nil
}

// Of the two jobs, one fails, and the last attempt of the other one ends with the session, as in a
// crash. Each causes one alert.
func Example_deadJobs() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	ctx := context.Background()
	queue, err := openWithAlerts(ctx, filepath.Join(directory, "queue"))
	if err != nil {
		panic(err)
	}
	if _, err := queue.Submit(ctx, WelcomeEmail{UserID: 1}); err != nil {
		panic(err)
	}
	running, stop := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() { stopped <- queue.Run(running) }()
	for queue.Durable().Snapshot().Outcomes.Acks == 0 { // The alert is the first Ack.
		time.Sleep(time.Millisecond)
	}
	stop()
	if err := <-stopped; err != nil {
		panic(err)
	}
	if _, err := queue.Submit(ctx, WelcomeEmail{UserID: 2}); err != nil {
		panic(err)
	}
	if _, err := queue.Durable().Receive(ctx, 1); err != nil {
		panic(err)
	}
	if err := queue.Close(); err != nil {
		panic(err)
	}

	queue, err = openWithAlerts(ctx, filepath.Join(directory, "queue"))
	if err != nil {
		panic(err)
	}
	for range 2 {
		// A service logs this error and goes on, because the queue can be full.
		if err := reportDeadJobs(ctx, queue); err != nil {
			panic(err)
		}
	}
	queue.Durable().StopAdmission()
	fmt.Println(queue.Run(ctx), queue.Close())
	// Output:
	// alert: welcome_email is dead: no such address
	// alert: welcome_email is dead: attempt interrupted
	// <nil> <nil>
}

// serve runs the jobs and the HTTP server until ctx ends, and then stops them in the right order.
func serve(
	ctx context.Context,
	queue *jobs.Queue,
	server *http.Server,
	listener net.Listener,
) error {
	ctx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	var runErr, serveErr error
	running.Go(func() {
		defer stop()
		// After an early stop, Run would only report that the queue is closed.
		if ctx.Err() == nil {
			runErr = queue.Run(context.WithoutCancel(ctx))
		}
	})
	running.Go(func() {
		defer stop()
		serveErr = server.Serve(listener)
	})

	<-ctx.Done()
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(closing)
	closeErr := queue.Close()
	running.Wait()
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(runErr, serveErr, shutdownErr, closeErr)
}

// A request that is still running when the signal comes can submit a job and wait for it.
func Example_server() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	// A service uses signal.NotifyContext.
	ctx, stop := context.WithCancel(context.Background())
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
	})
	if err != nil {
		panic(err)
	}
	welcomed := make(chan int64, 1)
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
		welcomed <- job.Args.UserID
		return nil
	})

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stop()
		if _, err := queue.Submit(r.Context(), WelcomeEmail{UserID: 42}); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		select {
		case user := <-welcomed:
			_, _ = fmt.Fprintln(w, "welcomed user", user)
		case <-time.After(5 * time.Second):
			http.Error(w, "the job did not run", http.StatusGatewayTimeout)
		}
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	server := &http.Server{Handler: handler, ReadTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- serve(ctx, queue, server, listener) }()

	response, err := http.Get("http://" + listener.Addr().String())
	if err != nil {
		panic(err)
	}
	body, err := io.ReadAll(response.Body)
	fmt.Print(string(body))
	fmt.Println(err, response.Body.Close(), <-served)
	// Output:
	// welcomed user 42
	// <nil> <nil> <nil>
}

type Cleanup struct{}

func (Cleanup) Kind() string { return "cleanup" }

func ExampleQueue_Schedule() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	logger := slog.New(slog.DiscardHandler)
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(logger),
		OnScheduleProblem: func(ctx context.Context, problem jobs.ScheduleProblem) {
			logger.WarnContext(
				ctx, "schedule", "name", problem.Name, "at", problem.ScheduledAt, "err", problem.Err,
			)
		},
	})
	if err != nil {
		panic(err)
	}
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[Cleanup]) error {
		fmt.Println("cleanup on time:", time.Since(job.ScheduledAt) < time.Hour)
		stop()
		return nil
	})
	queue.Schedule(jobs.Periodic{
		Name: "cleanup", Times: jobs.Every(time.Second), Args: Cleanup{}, LatestOnly: true,
	})
	if err := errors.Join(queue.Run(ctx), queue.Close()); err != nil {
		panic(err)
	}
	// Output: cleanup on time: true
}

type CustomerReport struct {
	Customer string `json:"customer"`
}

func (CustomerReport) Kind() string { return "customer_report" }

type AllReports struct{}

func (AllReports) Kind() string { return "all_reports" }

// submitReports is the function of one schedule that serves all customers.
func submitReports(
	ctx context.Context,
	queue *jobs.Queue,
	run jobs.Job[AllReports],
	customers []string,
) error {
	for _, customer := range customers {
		options := jobs.Options{Key: run.ID.String() + "/" + customer}
		if _, err := queue.SubmitWith(ctx, CustomerReport{Customer: customer}, options); err != nil {
			return err
		}
	}
	return nil
}

// cron stands for the package github.com/robfig/cron/v3, which this module does not depend on.
var cron cronParser

type cronParser struct{}

func (cronParser) ParseStandard(expression string) (jobs.Times, error) {
	if expression != "0 3 * * *" {
		return nil, fmt.Errorf("unknown expression %q", expression)
	}
	return jobs.Daily(3, 0, time.Local), nil
}

type scheduleRow struct {
	name       string
	expression string
}

func readSchedules(ctx context.Context, db *sql.DB) (table []scheduleRow, err error) {
	rows, err := db.QueryContext(ctx, "SELECT name, expression FROM schedules")
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var row scheduleRow
		if err := rows.Scan(&row.name, &row.expression); err != nil {
			return nil, err
		}
		table = append(table, row)
	}
	return table, rows.Err()
}

const operatorPrefix = "operator/"

func setFromRow(ctx context.Context, queue *jobs.Queue, row scheduleRow) error {
	times, err := cron.ParseStandard(row.expression)
	if err != nil {
		return err
	}
	return queue.SetSchedule(ctx, jobs.Periodic{
		Name: operatorPrefix + row.name, Times: times, Args: AllReports{},
	})
}

// applyTable gives the queue the schedules of the table. Call it before Run and after each change.
func applyTable(
	ctx context.Context,
	queue *jobs.Queue,
	db *sql.DB,
	logger *slog.Logger,
) error {
	table, err := readSchedules(ctx, db)
	if err != nil {
		return err // Part of a table must not remove the other schedules.
	}

	inTable := make(map[string]bool)
	for _, row := range table {
		inTable[operatorPrefix+row.name] = true
		err := setFromRow(ctx, queue, row)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, durable.ErrStopped) {
			return err // The other rows would fail, too.
		}
		if err != nil {
			logger.WarnContext(ctx, "schedule refused", "name", row.name, "err", err)
		}
	}

	for _, name := range queue.Schedules() {
		if strings.HasPrefix(name, operatorPrefix) && !inTable[name] {
			queue.RemoveSchedule(name)
		}
	}
	return nil
}

func ExampleQueue_SetSchedule() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	db, err := sql.Open("sqlite3", filepath.Join(directory, "app.db"))
	if err != nil {
		panic(err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure:         jobs.LogFailures(logger),
		OnScheduleProblem: func(context.Context, jobs.ScheduleProblem) {},
	})
	if err != nil {
		panic(err)
	}
	jobs.Handle(queue, func(ctx context.Context, run jobs.Job[AllReports]) error {
		return submitReports(ctx, queue, run, []string{"first", "second"})
	})
	jobs.Handle(queue, func(context.Context, jobs.Job[CustomerReport]) error { return nil })

	for _, change := range []string{
		`CREATE TABLE schedules (name TEXT PRIMARY KEY, expression TEXT NOT NULL);
		INSERT INTO schedules VALUES ('nightly', '0 3 * * *'), ('misspelled', '0 3 * *')`,
		`DELETE FROM schedules WHERE name = 'nightly'`,
	} {
		if _, err := db.ExecContext(ctx, change); err != nil {
			panic(err)
		}
		if err := applyTable(ctx, queue, db, logger); err != nil {
			panic(err)
		}
		fmt.Println(queue.Schedules())
	}
	if err := queue.Close(); err != nil {
		panic(err)
	}
	// Output:
	// [operator/nightly]
	// []
}
