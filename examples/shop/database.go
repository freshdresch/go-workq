package main

import (
	"context"
	"database/sql"
	_ "embed" // For the schema.
	"errors"
	"net/url"
	"os"
	"path/filepath"

	_ "github.com/mattn/go-sqlite3" // The driver of the shop's own database.

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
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
	source := url.URL{
		Scheme:   "file",
		Path:     path,
		RawQuery: "_journal_mode=WAL&_synchronous=FULL&_txlock=immediate",
	}
	database, err := sql.Open("sqlite3", source.String())
	if err != nil {
		return nil, err
	}

	// With one connection, writers take turns here and never get SQLITE_BUSY from each other. The
	// pragma in the schema also belongs to the connection.
	database.SetMaxOpenConns(1)
	if _, err := database.ExecContext(ctx, schema); err != nil {
		return nil, errors.Join(err, database.Close())
	}
	return database, nil
}

// outboxProducer names the outbox table in the IDs of its jobs. Use a new name after you restore a
// backup of the shop. The table then gives out numbers again that it has used since the backup, and
// the queue refuses a new job whose ID it already has with other content.
const outboxProducer = "shop-outbox-1"

// addJob writes a job into the outbox, in the transaction of the change that needs it. After the
// commit, the relay copies the job into the queue, also if a crash or a full queue delays it. The
// queue finds the function of the job by its kind, which it reads from the column codec.
func addJob(ctx context.Context, tx *sql.Tx, args jobs.Args, serialKey string) (durable.ID, error) {
	kind, payload, err := jobs.Encode(args)
	if err != nil {
		return durable.ID{}, err
	}

	id := durable.ID{Producer: durable.ProducerID(outboxProducer)}
	err = tx.QueryRowContext(ctx, `INSERT INTO outbox(producer,codec,payload,serial_key)
 VALUES(?,?,?,?) RETURNING sequence`, id.Producer[:], kind, payload, serialKey).Scan(&id.Sequence)
	return id, err
}

// outboxTable implements outbox.Source for the relay.
type outboxTable struct{ database *sql.DB }

func (t outboxTable) Unsettled(ctx context.Context, limit int) ([]durable.Entry, error) {
	rows, err := t.database.QueryContext(ctx, `SELECT producer,sequence,codec,payload,serial_key
 FROM outbox WHERE settled_at IS NULL ORDER BY sequence LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var entries []durable.Entry
	for rows.Next() {
		var entry durable.Entry
		var producer []byte
		err := rows.Scan(
			&producer, &entry.ID.Sequence, &entry.Codec, &entry.Payload, &entry.SerialKey,
		)
		if err != nil {
			return nil, err
		}
		entry.ID.Producer = [16]byte(producer) // The schema allows only 16 bytes.
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func (t outboxTable) Settle(ctx context.Context, results []outbox.Result) error {
	tx, err := t.database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // After a Commit, this does nothing.

	for _, result := range results {
		var refused sql.NullString
		if result.Refused != nil {
			refused = sql.NullString{String: result.Refused.Error(), Valid: true}
			if _, err := tx.ExecContext(ctx, flagOrderSQL, result.ID.String()); err != nil {
				return err
			}
		}

		_, err := tx.ExecContext(ctx, `UPDATE outbox SET settled_at=unixepoch(),refused=?
 WHERE producer=? AND sequence=? AND settled_at IS NULL`,
			refused, result.ID.Producer[:], result.ID.Sequence)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
