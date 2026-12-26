package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/mattn/go-sqlite3"
)

// store owns exactly one retained SQL connection. Its caller serializes all use.
// Directory ownership, metadata validation, and publication belong to startup.
type store struct {
	db   *sql.DB
	conn *sql.Conn
	// synchronous is the connection's current mode, or zero while it is not known.
	synchronous int64
}

const (
	synchronousNormal int64 = 1
	synchronousFull   int64 = 2
)

type sqliteSettings struct {
	JournalMode    string
	Synchronous    int64
	FullSync       int64
	AutoVacuum     int64
	PageSize       int64
	CacheSize      int64
	MmapSize       int64
	TempStore      int64
	AutoCheckpoint int64
	BusyTimeout    int64
	MaxPageCount   int64
	AutomaticIndex int64
}

// statementCacheSize exceeds the number of distinct statements in a session. With the cache on, a
// write that returns rows must run in a transaction or be read to the end. Otherwise the driver
// hides a failed commit.
const statementCacheSize = "128"

// openMode is the mode parameter of an SQLite URI.
type openMode string

const (
	openReadOnly  openMode = "ro"
	openReadWrite openMode = "rw"
	openCreate    openMode = "rwc"
)

func openStoreConnection(ctx context.Context, path string, mode openMode) (*store, error) {
	location := url.URL{Scheme: "file", Path: path}
	query := url.Values{
		"mode": {string(mode)}, "_busy_timeout": {"0"}, "_stmt_cache_size": {statementCacheSize},
	}
	if name := selectedFaultVFS(path); name != "" {
		query.Set("vfs", name)
	}
	location.RawQuery = query.Encode()
	db, err := sql.Open("sqlite3", location.String())
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", classifySQLError(err))
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("retain connection: %w", classifySQLError(err)),
			classifySQLError(db.Close()),
		)
	}
	return &store{db: db, conn: conn}, nil
}

func (s *store) close() error {
	return errors.Join(s.conn.Close(), s.db.Close())
}

func (s *store) bootstrap(ctx context.Context, create bool, tuning SQLiteConfig) error {
	if create {
		for _, statement := range []string{
			"PRAGMA page_size=4096", "PRAGMA auto_vacuum=INCREMENTAL",
		} {
			if _, err := s.conn.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("initialize SQLite: %w", classifySQLError(err))
			}
		}
	}
	// The settings come first, because the switch to WAL syncs the first page.
	if err := s.configureTuning(ctx, tuning); err != nil {
		return err
	}
	var journal string
	if err := s.conn.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&journal); err != nil {
		return fmt.Errorf("enable WAL: %w", classifySQLError(err))
	}
	if journal != "wal" {
		return fmt.Errorf("journal mode %q: %w", journal, ErrUnsupported)
	}
	return nil
}

func (s *store) configureTuning(ctx context.Context, tuning SQLiteConfig) error {
	settings := []struct {
		name  string
		value int64
	}{
		{"synchronous", synchronousFull},
		// On macOS, a plain fsync leaves data in the drive's cache. Other systems ignore it.
		{"fullfsync", 1},
		{"cache_size", -int64(tuning.Cache / 1024)},
		{"mmap_size", int64(tuning.Mmap)},
		{"temp_store", 2},
		{"wal_autocheckpoint", 0},
		{"busy_timeout", int64(tuning.BusyTimeout / time.Millisecond)},
		{"automatic_index", 0},
	}
	for _, setting := range settings {
		// Names are fixed above and values passed bounded integer validation.
		statement := "PRAGMA " + setting.name + "=" + strconv.FormatInt(setting.value, 10)
		if _, err := s.conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("set %s: %w", setting.name, classifySQLError(err))
		}
		var actual int64
		if err := s.conn.QueryRowContext(ctx, "PRAGMA "+setting.name).Scan(&actual); err != nil {
			return fmt.Errorf("read %s: %w", setting.name, classifySQLError(err))
		}
		if actual != setting.value {
			return fmt.Errorf(
				"%s=%d, requested %d: %w",
				setting.name, actual, setting.value, ErrUnsupported,
			)
		}
	}
	s.synchronous = synchronousFull
	actual, err := s.readSettings(ctx)
	if err != nil {
		return err
	}
	if actual.AutoVacuum != 2 || actual.PageSize != int64(pageSize) {
		return fmt.Errorf("database page format: %w", ErrUnsupported)
	}
	return nil
}

func (s *store) configurePolicy(ctx context.Context, path string, policy Policy) error {
	if err := s.validateBackendRowLimit(policy); err != nil {
		return err
	}
	requested := int64(policy.DatabaseLimit / pageSize)
	actual, err := s.setMaxPages(ctx, requested)
	if err != nil {
		return classifySQLError(err)
	}
	if actual > requested {
		return corrupt("database exceeds stored page limit")
	}
	if actual != requested {
		return fmt.Errorf("max_page_count=%d, requested %d: %w", actual, requested, ErrUnsupported)
	}
	var pages int64
	if err := s.conn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return fmt.Errorf("read page count: %w", classifySQLError(err))
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("database size: %w: %w", ErrStorage, err)
	}
	if pages < 0 || pages > actual {
		return corrupt("database exceeds stored page limit")
	}
	if info.Size() < 0 || uint64(info.Size()) > uint64(policy.DatabaseLimit) {
		return corrupt("database exceeds stored main limit")
	}
	return nil
}

func (s *store) readSettings(ctx context.Context) (sqliteSettings, error) {
	var settings sqliteSettings
	row := s.conn.QueryRowContext(ctx, "PRAGMA journal_mode")
	if err := row.Scan(&settings.JournalMode); err != nil {
		return sqliteSettings{}, fmt.Errorf("read journal mode: %w", classifySQLError(err))
	}
	fields := []struct {
		name  string
		value *int64
	}{
		{"synchronous", &settings.Synchronous}, {"fullfsync", &settings.FullSync},
		{"auto_vacuum", &settings.AutoVacuum},
		{"page_size", &settings.PageSize}, {"cache_size", &settings.CacheSize},
		{"mmap_size", &settings.MmapSize}, {"temp_store", &settings.TempStore},
		{"wal_autocheckpoint", &settings.AutoCheckpoint}, {"busy_timeout", &settings.BusyTimeout},
		{"max_page_count", &settings.MaxPageCount}, {"automatic_index", &settings.AutomaticIndex},
	}
	for _, field := range fields {
		if err := s.conn.QueryRowContext(ctx, "PRAGMA "+field.name).Scan(field.value); err != nil {
			return sqliteSettings{}, fmt.Errorf("read %s: %w", field.name, classifySQLError(err))
		}
	}
	return settings, nil
}

// selectDurability changes the connection's synchronous mode only when it differs.
func (s *store) selectDurability(ctx context.Context, durability Durability) error {
	requested := synchronousFull
	if durability == ProcessCrash {
		requested = synchronousNormal
	}
	if s.synchronous == requested {
		return nil
	}

	s.synchronous = 0
	statement := "PRAGMA synchronous=" + strconv.FormatInt(requested, 10)
	if _, err := s.conn.ExecContext(ctx, statement); err != nil {
		return err
	}
	var actual int64
	if err := s.conn.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&actual); err != nil {
		return err
	}
	if actual != requested {
		return fmt.Errorf("synchronous=%d, requested %d: %w", actual, requested, ErrUnsupported)
	}
	s.synchronous = actual
	return nil
}

// begin starts a write transaction whose commit gives the requested durability.
func (s *store) begin(ctx context.Context, durability Durability) error {
	if err := s.selectDurability(ctx, durability); err != nil {
		return errors.Join(ErrStorage, err)
	}
	if _, err := s.conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	return nil
}

// readTogether runs read in one transaction, because SQLite otherwise locks the WAL for each
// statement. ctx must not be cancelable.
func (s *store) readTogether(ctx context.Context, read func(context.Context) error) error {
	if _, err := s.conn.ExecContext(ctx, "BEGIN"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	if err := read(ctx); err != nil {
		if rollbackErr := s.rollbackBeforeCommit(ctx); rollbackErr != nil {
			// A caller that matched err, such as ErrNotFound, would miss that the session is broken.
			return fmt.Errorf("end a read after %q: %w", err.Error(), rollbackErr)
		}
		return err
	}
	if _, err := s.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	return nil
}

// changeOne runs a statement that must change exactly one row.
func (s *store) changeOne(ctx context.Context, statement string, arguments ...any) error {
	result, err := s.conn.ExecContext(ctx, statement, arguments...)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	if changed != 1 {
		return corrupt("statement changed " + strconv.FormatInt(changed, 10) + " rows, not 1")
	}
	return nil
}

func (s *store) autoCommit() (bool, error) {
	var autoCommit bool
	err := s.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		if !ok {
			return ErrUnsupported
		}
		autoCommit = connection.AutoCommit()
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("transaction state: %w: %w", ErrStorage, err)
	}
	return autoCommit, nil
}

// rollbackBeforeCommit ends the current transaction and returns nil once the rollback is
// complete. Callers must not have attempted COMMIT, because the rule below holds only then.
// ctx must not be cancelable, so that the ROLLBACK statement runs. Every error matches ErrStorage,
// because the transaction can still be open.
//
// SQLite can end the transaction itself, such as after an interrupted statement or a full
// disk. Before COMMIT, an ended transaction can only have rolled back, so nothing was applied.
// An unreadable state proves nothing, so it falls through to ROLLBACK.
func (s *store) rollbackBeforeCommit(ctx context.Context) error {
	ended, stateErr := s.autoCommit()
	if stateErr == nil && ended {
		return nil
	}

	if _, err := s.conn.ExecContext(ctx, "ROLLBACK"); err != nil {
		return errors.Join(ErrStorage, stateErr, err)
	}
	return nil
}

// classifySQLError classifies one fresh SQL failure before independent errors are joined.
// The driver returns context sentinels for canceled calls. Never infer cancellation
// from ctx.Err(), which could hide an independent storage failure.
func classifySQLError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return errors.Join(ErrStorage, err)
}

func (s *store) validateBackendRowLimit(policy Policy) error {
	row, err := payloadRowLimit(policy)
	if err != nil {
		return err
	}
	return s.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		if !ok {
			return ErrUnsupported
		}
		limit := connection.GetLimit(sqlite3.SQLITE_LIMIT_LENGTH)
		if limit < 0 || row > Bytes(limit) {
			return fmt.Errorf("effective SQLite record length %d: %w", limit, ErrUnsupported)
		}
		return nil
	})
}
