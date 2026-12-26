package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed" // For the schema.
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	_ "github.com/mattn/go-sqlite3" // The driver of the shop's own database.

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
)

const (
	// The payment API allows 10 calls a second. The limit of the queue stays below that.
	paymentLimit    = "payment-api"
	startsPerSecond = 5
	maxRunning      = 3

	reminderDelay = 10 * time.Second
	statusPrefix  = "/queue"
)

//go:embed schema.sql
var schema string

func openDatabase(ctx context.Context, directory string) (*sql.DB, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(directory, "shop.sqlite3")
	// SQLite would create a file that other users can read.
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	// The URL escapes a character such as "?" in the path.
	source := url.URL{Scheme: "file", Path: path, RawQuery: "_journal_mode=WAL&_synchronous=FULL"}
	database, err := sql.Open("sqlite3", source.String())
	if err != nil {
		return nil, err
	}
	// One connection keeps writers from waiting for each other, and the pragma belongs to it.
	database.SetMaxOpenConns(1)
	if _, err := database.ExecContext(ctx, schema); err != nil {
		return nil, errors.Join(err, database.Close())
	}
	return database, nil
}

// order is the job that charges a card. Card is a token and never the number of a card, because the
// queue stores it and the status page shows it.
type order struct {
	Number   string `json:"number"`
	Customer string `json:"customer"`
	Card     string `json:"card"`
	Cents    int64  `json:"cents"`
}

var numberPattern = regexp.MustCompile(`^[A-Z2-7]{10}$`)

func newOrderNumber() string { return rand.Text()[:10] }

func (o order) valid() bool {
	return numberPattern.MatchString(o.Number) && strings.TrimSpace(o.Customer) != "" &&
		utf8.RuneCountInString(o.Customer) <= 40 && utf8.ValidString(o.Customer+o.Card) &&
		o.Card != "" && o.Cents > 0
}

func (o order) jobKey() string { return "order-" + o.Number }

// JobPath leads to the job that charges the card.
func (o order) JobPath() string {
	return statusPrefix + "/records/" + jobs.KeyID(o.Kind(), o.jobKey()).String()
}

type (
	receipt struct {
		Order string `json:"order"`
	}
	reminder struct {
		Order string `json:"order"`
	}
)

// report is the job that adds up all sales. salesReport is its result.
type report struct{}

func (order) Kind() string    { return "charge_card" }
func (receipt) Kind() string  { return "send_receipt" }
func (reminder) Kind() string { return "send_reminder" }
func (report) Kind() string   { return "rebuild_report" }

type salesReport struct{ Orders, Cents int64 }

type teaShop struct {
	queue    *jobs.Queue
	database *sql.DB
	logger   *slog.Logger
	payments *paymentAPI
	report   atomic.Pointer[salesReport]
}

func (s *teaShop) handleJobs() {
	// No payment can forget the limit, and a refused card does not stop later orders of the customer.
	jobs.HandleWith(s.queue, s.charge, jobs.KindOptions{
		LimitName: paymentLimit, LeaveKeyWhenDead: true,
	})
	jobs.Handle(s.queue, func(ctx context.Context, job jobs.Job[receipt]) error {
		return s.mark(ctx, "UPDATE orders SET receipt_sent=1 WHERE number=?", job.Args.Order)
	})
	jobs.Handle(s.queue, func(ctx context.Context, job jobs.Job[reminder]) error {
		return s.mark(ctx, "UPDATE orders SET reminded=1 WHERE number=?", job.Args.Order)
	})
	// A report that fails for good must not stop the next one for long.
	jobs.HandleWith(s.queue, s.rebuildReport, jobs.KindOptions{
		Priority: durable.PriorityLow, MaxAttempts: 3, LeaveKeyWhenDead: true,
	})
}

func (s *teaShop) mark(ctx context.Context, statement, number string) error {
	result, err := s.database.ExecContext(ctx, statement, number)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err == nil && changed == 0 {
		err = fmt.Errorf("order %s is not in the database yet", number)
	}
	return err
}

// save stores the status of an order, but it never opens one again whose charge was faster.
func (s *teaShop) save(ctx context.Context, saved order, status string) error {
	_, err := s.database.ExecContext(ctx, `INSERT INTO orders(number,customer,card,cents,status)
 VALUES(?,?,?,?,?) ON CONFLICT DO UPDATE SET status=excluded.status WHERE excluded.status<>'open'`,
		saved.Number, saved.Customer, saved.Card, saved.Cents, status)
	return err
}

// place can be repeated with the same order, because its number is in the key of each job. Once the
// queue has the jobs, the order is placed. If the row is missing then, the first job adds it.
func (s *teaShop) place(ctx context.Context, placed order) (durable.Decision, error) {
	submissions, err := s.queue.SubmitBatch(ctx, []jobs.Request{
		{Args: placed, Options: jobs.Options{
			// The orders of a customer are charged in turn.
			Key: placed.jobKey(), SerialKey: "customer-" + placed.Customer,
		}},
		{Args: reminder{Order: placed.Number}, Options: jobs.Options{
			Key:   "reminder-" + placed.Number,
			RunAt: time.Now().Add(reminderDelay),
		}},
	})
	if err != nil {
		return submissions[0].Decision, err
	}
	// A visitor who has left still gets the row.
	saving, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.save(saving, placed, "open"); err != nil {
		s.logger.ErrorContext(ctx, "order not saved yet", "order", placed.Number, "err", err)
	}
	return durable.Applied, nil
}

// submitReport skips the job if an equal one waits, so many orders need only one new report. The
// serial key keeps two reports from running at the same time.
func (s *teaShop) submitReport(ctx context.Context) error {
	options := jobs.Options{SerialKey: "report", SkipIfWaiting: true}
	_, err := s.queue.SubmitWith(ctx, report{}, options)
	return err
}

// charge can run again for the same order, so each step must be safe to repeat.
func (s *teaShop) charge(ctx context.Context, job jobs.Job[order]) error {
	err := s.payments.charge(ctx, job.ID.String(), job.Args)
	switch {
	case errors.Is(err, errTooManyRequests):
		return jobs.Snooze(2 * time.Second)
	case errors.Is(err, errCardRefused):
		if err := s.save(ctx, job.Args, "refused"); err != nil {
			return err
		}
		return jobs.Final(err)
	case err != nil:
		return err
	}

	if err := s.save(ctx, job.Args, "paid"); err != nil {
		return err
	}
	options := jobs.Options{Key: job.ID.String() + "/receipt", Priority: durable.PriorityHigh}
	_, err = s.queue.SubmitWith(ctx, receipt{Order: job.Args.Number}, options)
	// After a conflict, an attempt of an older release has submitted the receipt with other fields.
	if err != nil && !errors.Is(err, durable.ErrConflict) {
		return err
	}
	return s.submitReport(ctx)
}

func (s *teaShop) rebuildReport(ctx context.Context, _ jobs.Job[report]) error {
	if err := pause(ctx, 500*time.Millisecond); err != nil {
		return err
	}
	var sales salesReport
	const query = "SELECT count(*),coalesce(sum(cents),0) FROM orders WHERE status='paid'"
	if err := s.database.QueryRowContext(ctx, query).Scan(&sales.Orders, &sales.Cents); err != nil {
		return err
	}
	s.report.Store(&sales)
	return nil
}

type orderRow struct {
	order
	Status                string
	Charges               int
	ReceiptSent, Reminded bool
}

func (s *teaShop) latestOrders(ctx context.Context) ([]orderRow, error) {
	rows, err := s.database.QueryContext(ctx, `SELECT number,customer,card,cents,status,
 (SELECT count(*) FROM charges WHERE order_number=number),receipt_sent,reminded FROM orders
 ORDER BY rowid DESC LIMIT 25`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var orders []orderRow
	for rows.Next() {
		var row orderRow
		err := rows.Scan(
			&row.Number, &row.Customer, &row.Card, &row.Cents, &row.Status,
			&row.Charges, &row.ReceiptSent, &row.Reminded,
		)
		if err != nil {
			return nil, err
		}
		orders = append(orders, row)
	}
	return orders, rows.Err()
}

// orderEvery stands for customers. The card of mallory is always refused.
func (s *teaShop) orderEvery(ctx context.Context, interval time.Duration) {
	names := []string{"ada", "alan", "barbara", "donald", "edsger", "frances", "grace", "mallory"}
	for count := 0; pause(ctx, interval) == nil; count++ {
		placed := order{
			Number: newOrderNumber(), Customer: names[count%len(names)],
			Card: "card_good", Cents: int64(450 * (1 + count%5)),
		}
		if placed.Customer == "mallory" {
			placed.Card = refusedCard
		}
		if _, err := s.place(ctx, placed); err != nil && ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "order not placed", "order", placed.Number, "err", err)
		}
	}
}

func pause(ctx context.Context, delay time.Duration) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(delay):
		return nil
	}
}
