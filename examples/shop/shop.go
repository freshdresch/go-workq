package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
	"github.com/freshdresch/go-workq/durable/worker"
)

const (
	// The payment API allows allowedPerSecond calls. The limit of the queue stays below that.
	paymentLimit    = "payment-api"
	startsPerSecond = 5
	startsAtOnce    = 2
	maxRunning      = 3

	// The payment API forgets an idempotency key after 24 hours, and a later call would charge the
	// card again. The 12 attempts take about 11 hours, unless the shop is down in between.
	keyLife        = 23 * time.Hour
	chargeAttempts = 12
)

// An order that needs attention may be paid, so a person must look at the payment API.
const flagOrder = "UPDATE orders SET status='needs attention' WHERE job=? AND status='open'"

var (
	errOtherOrder = errors.New("the number belongs to another order")
	errKeyExpired = errors.New("the payment API has forgotten the key, so look there for the charge")
)

// order is the job that charges a card. Card is a token and never the number of a card, because the
// queue stores it and the status page shows it.
type order struct {
	Number   string `json:"number"`
	Customer string `json:"customer"`
	Card     string `json:"card"`
	Cents    int64  `json:"cents"`
}

type receipt struct {
	Order string `json:"order"`
}

// report is the job that adds up all sales. salesReport is its result.
type report struct{}

func (order) Kind() string   { return "charge_card" }
func (receipt) Kind() string { return "send_receipt" }
func (report) Kind() string  { return "rebuild_report" }

type salesReport struct{ Orders, Cents int64 }

var numberPattern = regexp.MustCompile(`^[A-Z2-7]{10}$`)

func newOrderNumber() string { return rand.Text()[:10] }

func (o order) valid() bool {
	return numberPattern.MatchString(o.Number) && strings.TrimSpace(o.Customer) != "" &&
		utf8.RuneCountInString(o.Customer) <= 40 && utf8.ValidString(o.Customer+o.Card) &&
		o.Card != "" && o.Cents > 0
}

type teaShop struct {
	queue    *jobs.Queue
	database *sql.DB
	logger   *slog.Logger
	payments *paymentAPI
	newJob   chan struct{}
	report   atomic.Pointer[salesReport]
}

func (s *teaShop) handleJobs() {
	// No payment can forget the limit, and a dead one does not stop later orders of the customer.
	jobs.HandleWith(s.queue, s.charge, jobs.KindOptions{
		LimitName: paymentLimit, MaxAttempts: chargeAttempts, LeaveKeyWhenDead: true,
	})
	jobs.HandleWith(s.queue, s.sendReceipt, jobs.KindOptions{Priority: durable.PriorityHigh})
	// A report that fails for good must not stop the next one for long.
	jobs.HandleWith(s.queue, s.rebuildReport, jobs.KindOptions{
		Priority: durable.PriorityLow, MaxAttempts: 3, LeaveKeyWhenDead: true,
	})
}

// place stores an order and its job in one transaction, so there is never one without the other. It
// can be repeated with the same order, such as after an error.
func (s *teaShop) place(ctx context.Context, placed order) error {
	tx, err := s.database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // After a Commit, this does nothing.

	stored := order{Number: placed.Number}
	err = tx.QueryRowContext(
		ctx, "SELECT customer,card,cents FROM orders WHERE number=?", placed.Number,
	).Scan(&stored.Customer, &stored.Card, &stored.Cents)
	switch {
	case err == nil && stored == placed:
		return nil
	case err == nil:
		return errOtherOrder
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}

	// The orders of a customer are charged in turn. In a real shop, use the account in place of the
	// name, which anybody can type.
	job, err := addJob(ctx, tx, placed, "customer-"+placed.Customer)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx, "INSERT INTO orders(number,customer,card,cents,job) VALUES(?,?,?,?,?)",
		placed.Number, placed.Customer, placed.Card, placed.Cents, job.String(),
	)
	if err != nil {
		return err
	}
	return s.commit(tx)
}

// commit also wakes the relay of the outbox, so that the new job starts at once.
func (s *teaShop) commit(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		return err
	}
	select {
	case s.newJob <- struct{}{}:
	default: // The relay is about to read the table anyway.
	}
	return nil
}

// charge can run again for the same order, such as after a crash, so each step is safe to repeat.
func (s *teaShop) charge(ctx context.Context, job jobs.Job[order]) error {
	status, keyAge, err := s.startCharge(ctx, job.Args.Number)
	if err != nil {
		return err
	}
	if status == "paid" || status == "refused" {
		return nil
	}
	if keyAge > keyLife {
		return jobs.Final(errKeyExpired)
	}

	// The API charges only once for a key, and the ID is the same in every attempt.
	err = s.payments.charge(ctx, job.ID.String(), job.Args)
	switch {
	case errors.Is(err, errTooManyRequests):
		return jobs.Snooze(2 * time.Second)
	case errors.Is(err, errCardRefused):
		// This is an answer and not a failure, so the job is done.
		_, err := s.database.ExecContext(
			ctx, "UPDATE orders SET status='refused' WHERE number=?", job.Args.Number,
		)
		return err
	case err != nil:
		return err
	}

	if err := s.markPaid(ctx, job.Args.Number); err != nil {
		return err
	}
	s.submitReport(ctx)
	return nil
}

// startCharge returns the status of an order and the time since its first attempt, which can have
// reached the payment API.
func (s *teaShop) startCharge(ctx context.Context, number string) (string, time.Duration, error) {
	var status string
	var seconds int64
	err := s.database.QueryRowContext(ctx, `UPDATE orders
 SET first_charge=coalesce(first_charge,unixepoch()) WHERE number=?
 RETURNING status,unixepoch()-first_charge`, number).Scan(&status, &seconds)
	return status, time.Duration(seconds) * time.Second, err
}

// markPaid also adds the job for the receipt, so that no paid order misses it.
func (s *teaShop) markPaid(ctx context.Context, number string) error {
	tx, err := s.database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, "UPDATE orders SET status='paid' WHERE number=?", number)
	if err != nil {
		return err
	}
	if _, err := addJob(ctx, tx, receipt{Order: number}, ""); err != nil {
		return err
	}
	return s.commit(tx)
}

// sendReceipt only stores that it ran. A real mail can go out twice, because the program can end
// right after sending it, so give the mail service job.ID as its idempotency key.
func (s *teaShop) sendReceipt(ctx context.Context, job jobs.Job[receipt]) error {
	_, err := s.database.ExecContext(
		ctx, "UPDATE orders SET receipt_sent=1 WHERE number=?", job.Args.Order,
	)
	return err
}

// submitReport skips the job if an equal one waits, so many orders need only one new report. The
// serial key keeps two reports from running at the same time. An error, such as of a full queue,
// must not fail a paid order, and the next order or start submits the report again.
func (s *teaShop) submitReport(ctx context.Context) {
	options := jobs.Options{SerialKey: "report", SkipIfWaiting: true}
	if _, err := s.queue.SubmitWith(ctx, report{}, options); err != nil {
		s.logger.ErrorContext(ctx, "report not submitted", "err", err)
	}
}

func (s *teaShop) rebuildReport(ctx context.Context, _ jobs.Job[report]) error {
	if err := pause(ctx, reportTime); err != nil {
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

// handleFailure is called after each failed attempt.
func (s *teaShop) handleFailure(ctx context.Context, failure worker.Failure) {
	jobs.LogFailures(s.logger)(ctx, failure)
	if !failure.Result.Dead {
		return
	}
	_, err := s.database.ExecContext(ctx, flagOrder, failure.Delivery.ID.String())
	if err != nil {
		s.logger.ErrorContext(ctx, "order not flagged", "job", failure.Delivery.ID, "err", err)
	}
}

// flagDeadJobs finds the dead jobs that handleFailure missed, such as because of a crash.
func (s *teaShop) flagDeadJobs(ctx context.Context) error {
	dead := s.queue.Durable().Records(ctx, durable.RecordQuery{State: durable.RecordDead})
	for record, err := range dead {
		if err != nil {
			return err
		}
		s.logger.ErrorContext(
			ctx, "job is dead", "kind", record.Codec, "job", record.ID, "err", record.LastError,
		)
		if _, err := s.database.ExecContext(ctx, flagOrder, record.ID.String()); err != nil {
			return err
		}
	}
	return nil
}

func (s *teaShop) logOutboxProblem(ctx context.Context, problem outbox.Problem) {
	s.logger.ErrorContext(
		ctx, "outbox", "problem", problem.Kind, "job", problem.ID, "err", problem.Err,
	)
}

type orderRow struct {
	order
	Job, Status string
	Charges     int
	ReceiptSent bool
}

func (s *teaShop) latestOrders(ctx context.Context) ([]orderRow, error) {
	rows, err := s.database.QueryContext(ctx, `SELECT number,customer,cents,job,status,
 (SELECT count(*) FROM charges WHERE order_number=number),receipt_sent FROM orders
 ORDER BY rowid DESC LIMIT 25`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var orders []orderRow
	for rows.Next() {
		var row orderRow
		err := rows.Scan(
			&row.Number, &row.Customer, &row.Cents, &row.Job, &row.Status,
			&row.Charges, &row.ReceiptSent,
		)
		if err != nil {
			return nil, err
		}
		orders = append(orders, row)
	}
	return orders, rows.Err()
}
