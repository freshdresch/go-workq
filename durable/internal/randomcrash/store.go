//go:build unix

package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	pageBytes     = 4096
	entryOverhead = 88 // of an entry in Batches.SubmitEncoded
)

// Keys of the table meta.
const (
	metaUUID       = 5
	metaPolicy     = 6
	metaDurability = 7
	metaEpoch      = 8
	metaPending    = 10 // The next keys count bytes, receipts, producers, and floors.
)

// Values of the column state.
const (
	storedReady = iota
	storedAcked
	storedScheduled
	storedDead
	storedDropped
	storedExpired
	storedBlocked
)

// storedRecord is a record as the store holds it. Times are in ms.
type storedRecord struct {
	state      int
	variant    int // of its content, or -1 for content that nobody submitted
	failed     int
	maximum    int
	stateAt    int64
	acceptedAt int64
	key        []byte
	priority   int
	started    bool
	canceled   bool
	absorbs    bool // It can take the place of equal work.
	limit      limitID
	freesKey   bool
	runAt      int64 // 0 for none
	failure    int
	order      uint64
	size       int64 // of the payload
}

func (s storedRecord) pending() bool {
	switch s.state {
	case storedReady, storedScheduled, storedDead, storedBlocked:
		return true
	}
	return false
}

// freedKey reports whether a record has freed its key.
func (s storedRecord) freedKey() bool { return s.state == storedDead && s.freesKey }

// storeCopy is what the files of a store held after a session.
type storeCopy struct {
	exists    bool
	records   map[recordRef]storedRecord
	floors    map[int]int64 // by producer
	producers map[int]bool
	meta      map[int][]byte
	limits    map[int]limitID // by the number in the store
	periods   [2]time.Duration
	pages     int64
	free      int64

	pending, retrying, scheduled, dead, blocked, stoppedKeys, started, canceled int
	bytes, canceledBytes                                                        int64
}

func (s *storeCopy) policy() durable.Policy {
	field := func(i int) uint64 { return binary.BigEndian.Uint64(s.meta[metaPolicy][i*8:]) }
	return durable.Policy{
		MaxPayload: durable.Bytes(field(0)), MaxCodec: durable.Bytes(field(1)),
		MaxPendingItems: durable.Count(field(2)), MaxPendingPayload: durable.Bytes(field(3)),
		MaxReceipts: durable.Count(field(4)), MaxProducers: durable.Count(field(5)),
		DatabaseLimit: durable.Bytes(field(6)),
	}
}

func (s *storeCopy) durability() durable.Durability {
	return durable.Durability(s.meta[metaDurability][0])
}

// reserve returns the pages that the queue keeps free to end pending records.
func reserve(pending, producers int) int64 {
	return 32 + int64(448*pending+64*producers+pageBytes-1)/pageBytes
}

func copyFile(from, to string) error {
	raw, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	return os.WriteFile(to, raw, 0600)
}

const databaseName = "queue.sqlite3"

// copyFiles copies the files first, so that looking does not change the store that a kill left.
func (r *round) copyFiles() (exists bool, err error) {
	dir := filepath.Join(r.dir, "copy")
	if err := os.RemoveAll(dir); err != nil {
		return false, err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return false, err
	}
	for _, name := range []string{databaseName, databaseName + "-wal"} {
		err := copyFile(filepath.Join(r.storeDir, name), filepath.Join(dir, name))
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return false, err
		}
		exists = true
	}
	return exists, nil
}

func (r *round) readCopy(exists bool) (*storeCopy, error) {
	store := &storeCopy{
		exists:  exists,
		records: map[recordRef]storedRecord{}, floors: map[int]int64{},
		producers: map[int]bool{}, meta: map[int][]byte{}, limits: map[int]limitID{},
	}
	if !exists {
		return store, nil
	}
	db, err := sql.Open("sqlite3", "file:"+filepath.Join(r.dir, "copy", databaseName)+"?mode=rw")
	if err != nil {
		return nil, err
	}
	return store, errors.Join(r.readTables(store, db), db.Close())
}

func (r *round) readTables(store *storeCopy, db *sql.DB) error {
	var check string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil {
		return err
	}
	if check != "ok" {
		return fmt.Errorf("integrity: %s", check)
	}
	err := errors.Join(
		db.QueryRow("PRAGMA page_count").Scan(&store.pages),
		db.QueryRow("PRAGMA freelist_count").Scan(&store.free),
		store.readSettings(db),
		store.readProducers(db),
	)
	if err != nil {
		return err
	}
	return r.readRecords(store, db)
}

// eachRow calls scan for each row of a query.
func eachRow(db *sql.DB, query string, scan func(rows *sql.Rows) error) error {
	rows, err := db.Query(query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }() // rows.Err has the error.
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *storeCopy) readSettings(db *sql.DB) error {
	return errors.Join(
		eachRow(db, "SELECT key,value FROM meta", func(rows *sql.Rows) error {
			var key int
			var value []byte
			err := rows.Scan(&key, &value)
			s.meta[key] = value
			return err
		}),
		eachRow(db, "SELECT key,period FROM retention", func(rows *sql.Rows) error {
			var key int
			var period []byte
			if err := rows.Scan(&key, &period); err != nil {
				return err
			}
			s.periods[key-1] = time.Duration(binary.BigEndian.Uint64(period))
			return nil
		}),
		eachRow(db, "SELECT number,name FROM limits", func(rows *sql.Rows) error {
			var number int
			var name string
			err := rows.Scan(&number, &name)
			s.limits[number] = limitNamed(name)
			return err
		}),
	)
}

func (s *storeCopy) readProducers(db *sql.DB) error {
	const query = "SELECT producer,has_retirement,retired_through FROM producers"
	return eachRow(db, query, func(rows *sql.Rows) error {
		var producer, floor []byte
		var retired bool
		if err := rows.Scan(&producer, &retired, &floor); err != nil {
			return err
		}
		s.producers[int(producer[15])] = true
		if retired {
			s.floors[int(producer[15])] = int64(binary.BigEndian.Uint64(floor))
		}
		return nil
	})
}

func (r *round) readRecords(store *storeCopy, db *sql.DB) error {
	const query = `SELECT r.id,r.digest,r.state,r.accept_order,p.payload_length,
 r.failed_attempts,r.max_attempts,r.state_at,coalesce(r.started,0),f.error,
 r.accepted_at,r.serial_key,r.priority,r.absorbs_equal,r.limit_number,r.frees_serial_key,r.run_at
 FROM receipts r LEFT JOIN payloads p ON p.id=r.id LEFT JOIN failures f ON f.id=r.id`
	orders := map[uint64]bool{}
	return eachRow(db, query, func(rows *sql.Rows) error {
		var id, digest, order, failed, maximum, stateAt, acceptedAt []byte
		var runAt []byte
		var size sql.NullInt64
		var lastError sql.NullString
		var stored storedRecord
		var limit, started int
		err := rows.Scan(
			&id, &digest, &stored.state, &order, &size,
			&failed, &maximum, &stateAt, &started, &lastError,
			&acceptedAt, &stored.key, &stored.priority, &stored.absorbs, &limit, &stored.freesKey,
			&runAt,
		)
		if err != nil {
			return err
		}
		ref := recordRef{int(id[15]), binary.BigEndian.Uint64(id[16:])}
		stored.variant = r.variantOf(ref, digest)
		stored.started, stored.canceled = started > 0, started == 2
		stored.size = size.Int64
		stored.order = binary.BigEndian.Uint64(order)
		stored.stateAt = int64(binary.BigEndian.Uint64(stateAt))
		stored.acceptedAt = int64(binary.BigEndian.Uint64(acceptedAt))
		if runAt != nil {
			stored.runAt = int64(binary.BigEndian.Uint64(runAt))
		}
		stored.limit = store.limits[limit]
		if stored.pending() {
			stored.failed = int(binary.BigEndian.Uint32(failed))
			stored.maximum = int(binary.BigEndian.Uint32(maximum))
			stored.failure = errorNumber(lastError.String)
			if stored.failed > 0 && !lastError.Valid {
				stored.failure = errInterrupted
			}
		}

		problem := stored.problem(size.Valid, lastError.Valid)
		switch {
		case limit != 0 && stored.limit == noLimit:
			problem = fmt.Sprintf("its limit %d has no row", limit)
		case orders[stored.order]:
			problem = "another record has its order"
		case !store.producers[ref.Producer]:
			problem = "it has no producer row"
		}
		if problem != "" {
			return fmt.Errorf("%v: %s: %+v", ref, problem, stored)
		}
		orders[stored.order] = true
		store.records[ref] = stored
		store.count(stored)
		return nil
	})
}

// problem returns what is wrong with the columns of one record, or "".
func (s storedRecord) problem(hasPayload, hasError bool) string {
	retried := s.freesKey && !s.absorbs && s.stateAt == s.acceptedAt
	switch {
	case s.started && s.state != storedReady:
		return "it is started"
	case s.pending() != hasPayload:
		return fmt.Sprintf("payload %t", hasPayload)
	case hasError && !s.pending():
		return "it is finished and has an error text"
	case hasError && s.failed == 0:
		return "it has an error text without a failure"
	case !s.pending() && (s.freesKey || s.limit != noLimit || s.runAt != 0):
		return "it is finished and still has a limit, frees_serial_key, or run_at"
	case s.freesKey && s.key == nil:
		return "it frees a key that it does not have"
	case s.state == storedBlocked && s.failed > 0 && !retried:
		return "it is blocked with failed attempts"
	}
	return ""
}

func (s *storeCopy) count(stored storedRecord) {
	if stored.pending() {
		s.pending++
		s.bytes += stored.size
	}
	if stored.started {
		s.started++
	}
	if stored.canceled {
		s.canceled++
		s.canceledBytes += stored.size
	}
	switch {
	case stored.state == storedScheduled && stored.failed > 0:
		s.retrying++
	case stored.state == storedScheduled:
		s.scheduled++
	case stored.state == storedDead:
		s.dead++
		if stored.key != nil && !stored.freesKey { // Only the first record of a key can be dead.
			s.stoppedKeys++
		}
	case stored.state == storedBlocked:
		s.blocked++
	}
}

func (r *round) variantOf(ref recordRef, digest []byte) int {
	for variant := range 2 {
		codec, payload := content(r.content, r.jobs, r.maxPayload, ref, variant)
		if digestOf(codec, payload) == [sha256.Size]byte(digest) {
			return variant
		}
	}
	return -1
}

func digestOf(codec string, payload []byte) [sha256.Size]byte {
	encoded := []byte("workq/durable/sqlite-wal-v1/entry\x00")
	encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(codec)))
	encoded = append(encoded, codec...)
	encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(payload)))
	return sha256.Sum256(append(encoded, payload...))
}

// Numbers of error texts that newFailure did not make.
const (
	errNone        = 0
	errInterrupted = -1
	errNotStored   = -2
	errOther       = -3
)

// errorNumber returns the number at the start of the text of a failure.
func errorNumber(text string) int {
	switch text {
	case "":
		return errNone
	case "attempt interrupted":
		return errInterrupted
	case "error text not stored: database full":
		return errNotStored
	}
	var number int
	if _, err := fmt.Sscanf(text, "e%d:", &number); err != nil {
		return errOther
	}
	return number
}
