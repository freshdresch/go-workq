package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/mattn/go-sqlite3"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/outbox"
	"github.com/freshdresch/go-workq/durable/worker"
)

// The primary key makes the sequence unique, and with it each pair of producer and sequence.
const schema = `
CREATE TABLE IF NOT EXISTS orders(
	id INTEGER PRIMARY KEY,
	customer TEXT NOT NULL,
	item TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS outbox(
	sequence INTEGER PRIMARY KEY AUTOINCREMENT CHECK(sequence > 0),
	producer BLOB NOT NULL CHECK(length(producer) = 16),
	codec TEXT NOT NULL,
	payload BLOB NOT NULL,
	serial_key TEXT NOT NULL,
	run_at INTEGER,
	settled_at INTEGER,
	refused TEXT CHECK(refused IS NULL OR settled_at IS NOT NULL)
) STRICT;
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;`

func init() {
	// The driver has no option for fullfsync, which only macOS needs.
	sql.Register("sqlite3_fullfsync", &sqlite3.SQLiteDriver{
		ConnectHook: func(conn *sqlite3.SQLiteConn) error {
			_, err := conn.Exec("PRAGMA fullfsync=1", nil)
			return err
		},
	})
}

// orderStore is the database of the application. It implements outbox.Source.
type orderStore struct {
	db       *sql.DB
	producer [16]byte
	wake     chan struct{}
}

func openOrderStore(ctx context.Context, path string) (*orderStore, error) {
	settings := "?_journal_mode=WAL&_synchronous=FULL&_busy_timeout=5000&_txlock=immediate"
	db, err := sql.Open("sqlite3_fullfsync", path+settings)
	if err != nil {
		return nil, err
	}
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &orderStore{
		db: db,
		// Each table needs a name of its own. Change it after a restored backup or a recreated table,
		// which use old numbers again.
		producer: durable.ProducerID("orders-1"),
		wake:     make(chan struct{}, 1),
	}, nil
}

// PlaceOrder stores an order and the record that ships it in one transaction.
func (s *orderStore) PlaceOrder(ctx context.Context, customer, item string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	// After a Commit, this does nothing.
	defer func() { _ = tx.Rollback() }()

	_, err = tx.ExecContext(
		ctx, "INSERT INTO orders(customer, item) VALUES(?, ?)", customer, item,
	)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(
		ctx, "INSERT INTO outbox(producer, codec, payload, serial_key) VALUES(?, ?, ?, ?)",
		s.producer[:], "ship-v1", []byte(item), "customer-"+customer,
	)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// AskForReview stores a record that runs later. With a serial key, it would hold back the next
// orders of the customer until then.
func (s *orderStore) AskForReview(ctx context.Context, customer string, at time.Time) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO outbox(producer, codec, payload, serial_key, run_at) VALUES(?, ?, ?, '', ?)`,
		s.producer[:], "review-v1", []byte(customer), at.UnixMilli())
	return err
}

func (s *orderStore) Unsettled(ctx context.Context, limit int) ([]durable.Entry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT producer, sequence, codec, payload, serial_key, run_at FROM outbox
		WHERE settled_at IS NULL ORDER BY sequence LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var entries []durable.Entry
	for rows.Next() {
		var entry durable.Entry
		var producer []byte
		var runAt sql.NullInt64
		err := rows.Scan(
			&producer, &entry.ID.Sequence, &entry.Codec, &entry.Payload, &entry.SerialKey, &runAt,
		)
		if err != nil {
			return nil, err
		}
		// The schema allows only 16 bytes.
		entry.ID.Producer = [16]byte(producer)
		if runAt.Valid {
			entry.RunAt = time.UnixMilli(runAt.Int64)
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func (s *orderStore) Settle(ctx context.Context, results []outbox.Result) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for _, result := range results {
		var refused sql.NullString
		if result.Refused != nil {
			refused = sql.NullString{String: result.Refused.Error(), Valid: true}
		}
		// The last condition keeps the first result of a row that is settled again.
		_, err := tx.ExecContext(ctx, `
			UPDATE outbox SET settled_at = unixepoch(), refused = ?
			WHERE producer = ? AND sequence = ? AND settled_at IS NULL`,
			refused, result.ID.Producer[:], result.ID.Sequence)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func logProblem(ctx context.Context, problem outbox.Problem) {
	slog.ErrorContext(
		ctx, "outbox",
		"problem", problem.Kind,
		"sequence", problem.ID.Sequence,
		"err", problem.Err,
	)
}

// This source for SQLite is complete, with its schema and the settings of the database.
func ExampleRun() {
	if err := shipOrders(); err != nil {
		fmt.Println(err)
	}
	// Unordered output:
	// ship-v1 book
	// ship-v1 lamp
	// review-v1 42 on time: true
}

func shipOrders() (err error) {
	directory, err := os.MkdirTemp("", "outbox-example-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(directory)) }()
	ctx, stop := context.WithCancel(context.Background())
	defer stop()

	store, err := openOrderStore(ctx, filepath.Join(directory, "orders.sqlite3"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.db.Close()) }()
	queue, err := durable.Open(ctx, filepath.Join(directory, "queue"), durable.Config{
		Policy: durable.Policy{
			MaxPayload: 16 << 10, MaxCodec: 64,
			MaxPendingItems: 4096, MaxPendingPayload: 16 << 20,
			MaxReceipts: 16384, MaxProducers: 256, DatabaseLimit: 1 << 30,
		},
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close(context.Background())) }()

	relayed := make(chan error, 1)
	go func() {
		// If the relay fails, the workers stop too.
		defer stop()
		relayed <- outbox.Run(ctx, queue, outbox.Config{
			Source: store, OnProblem: logProblem, Wake: store.wake,
		})
	}()
	// Join the relay before the queue and the database are closed.
	defer func() {
		stop()
		err = errors.Join(err, <-relayed)
	}()

	for _, item := range []string{"book", "lamp"} {
		if err := store.PlaceOrder(ctx, "42", item); err != nil {
			return err
		}
	}
	reviewAt := time.Now().Add(500 * time.Millisecond)
	if err := store.AskForReview(ctx, "42", reviewAt); err != nil {
		return err
	}
	handled := 0
	return worker.Run(ctx, queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			fmt.Printf("%s %s", delivery.Codec, delivery.Payload)
			if delivery.Codec == "review-v1" {
				fmt.Print(" on time: ", !time.Now().Before(delivery.RunAt))
			}
			fmt.Println()
			handled++
			if handled == 3 {
				stop()
			}
			return nil
		},
	})
}
