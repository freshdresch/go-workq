package inventory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
)

// ErrConflict means an existing key is bound to different request bytes or codec.
var ErrConflict = errors.New("inventory identity conflict")

// ErrCapacity means the receipt limit refuses a new key without removing old receipts.
var ErrCapacity = errors.New("inventory receipt capacity reached")

// ErrUnresolved means that the caller cannot know the outcome. [Store.Apply] says what to do then.
var ErrUnresolved = errors.New("inventory outcome unresolved")

// Result is the result of the first Apply of a request, which every repeat gets too.
type Result struct {
	// AdjustmentID is the encoded Key.
	AdjustmentID string
	// Quantity is the one right after the adjustment, not the current one.
	Quantity int64
	// Duplicate means that an earlier Apply had already made the change.
	Duplicate bool
}

// Receipt records an applied request and its result.
type Receipt struct {
	Key     Key
	Codec   string
	Payload []byte
	Result  Result
}

// Inventory is the persistent state of the fixed widget item.
type Inventory struct {
	Quantity    int64
	Adjustments int64
}

// Store is an inventory in a SQLite database. Calls are safe for concurrent use and run one at a
// time. A canceled call still waits for SQLite to finish, and a change that is already committed
// counts as success. Call Close after all other calls have returned.
type Store struct {
	failed chan struct{}

	// opMu is held for a whole operation, so also during the unexported methods below. Open does
	// not need it, because nobody else has the Store yet.
	opMu         sync.Mutex
	db           *sql.DB
	conn         *sql.Conn
	receiptLimit int
	failure      error
	closed       bool
	closeErr     error

	// Tests set these before concurrent use. Hooks cannot replace SQL or clear failure.
	stageHook  func(applyStage)
	commitHook func(error) error
	lockHook   func()
}

// Open opens the inventory at path, or creates it if no file exists. It needs cgo. The path must be
// outside the queue directory, and receiptLimit must be the one that the database was created with.
//
// If Open fails while it creates the database, it can leave an incomplete file, which every later
// Open refuses. Do not delete such a file unless you know that it was never used, because its
// receipts keep an adjustment from being applied twice.
func Open(ctx context.Context, path string, receiptLimit int) (*Store, error) {
	if !sqliteAvailable {
		return nil, errors.New("inventory requires a cgo-enabled SQLite build")
	}
	if receiptLimit <= 0 {
		return nil, fmt.Errorf("receipt limit must be positive: %w", ErrRejected)
	}
	if path == "" {
		return nil, fmt.Errorf("database path required: %w", ErrRejected)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return nil, fmt.Errorf("resolve database parent: %w", err)
	}
	absolute = filepath.Join(parent, filepath.Base(absolute))

	created := false
	file, err := os.OpenFile(absolute, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err == nil {
		created = true
		if err := file.Close(); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if !created {
		info, err := os.Lstat(absolute)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, errors.New("existing inventory database must be a nonempty regular file")
		}
	}

	address := url.URL{Scheme: "file", Path: absolute}
	options := url.Values{
		"_journal_mode": {"WAL"},
		"_synchronous":  {"FULL"},
		"_busy_timeout": {"250"},
		"_foreign_keys": {"on"},
		"_txlock":       {"immediate"},
	}
	address.RawQuery = options.Encode()
	db, err := sql.Open("sqlite3", address.String())
	if err != nil {
		return nil, fmt.Errorf("open inventory: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}

	store := &Store{
		failed:       make(chan struct{}),
		db:           db,
		conn:         conn,
		receiptLimit: receiptLimit,
	}
	if err := store.initialize(ctx, created); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return store, nil
}

// Failed returns a channel that closes when a transaction could not start or end cleanly. Apply,
// Lookup, and Snapshot then always return [ErrUnresolved], so stop, call Close, and open the
// inventory again. A normal Close does not close the channel, and the three methods return
// ErrUnresolved after it too.
func (s *Store) Failed() <-chan struct{} {
	return s.failed
}

func (s *Store) lockOperation() {
	if s.lockHook != nil {
		s.lockHook()
	}
	s.opMu.Lock()
}

func (s *Store) checkUsable(ctx context.Context) error {
	if s.failure != nil {
		return fmt.Errorf("store requires close and reopen: %w", s.failure)
	}
	if s.closed {
		return fmt.Errorf("store closed: %w", ErrUnresolved)
	}
	return ctx.Err()
}

// poison makes every later call fail with the first err.
func (s *Store) poison(err error) error {
	if s.failure == nil {
		s.failure = fmt.Errorf("%w: %w", ErrUnresolved, err)
		close(s.failed)
	}
	return s.failure
}

// rollback returns cause, or ErrUnresolved if the rollback fails.
func (s *Store) rollback(tx *sql.Tx, cause error) error {
	if err := tx.Rollback(); err != nil {
		// The change may still be there, so errors.Is must not find a cause such as ErrRejected,
		// which promises that nothing changed.
		return s.poison(fmt.Errorf("rollback after %v: %w", cause, err))
	}
	return cause
}

func (s *Store) begin(ctx context.Context) (*sql.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// If ctx could end the transaction, database/sql would roll it back in another goroutine, which
	// could still use the connection after Close returned.
	tx, err := s.conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		if sqliteBusy(err) {
			return nil, fmt.Errorf("begin transaction: %w: %w", ErrUnresolved, err)
		}
		return nil, s.poison(fmt.Errorf("begin transaction: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return nil, s.rollback(tx, err)
	}
	return tx, nil
}

// commit rolls back instead if ctx has ended.
func (s *Store) commit(ctx context.Context, tx *sql.Tx) error {
	if err := ctx.Err(); err != nil {
		return s.rollback(tx, err)
	}
	err := tx.Commit()
	if s.commitHook != nil {
		err = errors.Join(err, s.commitHook(err))
	}
	if err != nil {
		return s.poison(fmt.Errorf("commit: %w", err))
	}
	return nil
}

// Close closes the database. A repeated call returns the same result.
func (s *Store) Close() error {
	s.lockOperation()
	defer s.opMu.Unlock()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.closeErr = errors.Join(s.conn.Close(), s.db.Close())
	return s.closeErr
}
