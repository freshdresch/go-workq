package durable

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	databaseName  = "queue.sqlite3"
	walName       = databaseName + "-wal"
	temporaryName = "new.sqlite3"
)

type validatedStore struct {
	storage    *store
	owner      *directoryOwner
	metadata   storeMetadata
	validation ValidationStats
	main       *os.File
	// sessionLimits are the valid Config.Limits. Offline operations leave them empty.
	sessionLimits []limitSettings
	// config is that of the session, with the stored policy. Offline operations leave it empty.
	config Config
	// limits are the rows of the limits table, and pendingOfLimit counts the records of each.
	limits         []storedLimit
	pendingOfLimit [maxStoredLimits + 1]Count
	// interrupted and dead count what recoverAttempts settled.
	interrupted, dead uint64
}

// ValidationStats records completed startup validation work.
type ValidationStats struct {
	LogicalRecords uint64
	Duration       time.Duration
}

type startupStage uint8

const (
	startupBeforeEpoch startupStage = iota
	startupAfterEpoch
	startupDirectoryReady
	startupAfterParentSync
	startupBeforeInitialize
	startupDuringInitialize
	startupAfterInitialize
	startupDuringEpoch
)

func (s startupStage) String() string {
	switch s {
	case startupBeforeInitialize:
		return "before-initialize"
	case startupDuringInitialize:
		return "during-initialize"
	case startupAfterInitialize:
		return "after-initialize"
	case startupDuringEpoch:
		return "during-epoch"
	case startupDirectoryReady:
		return "directory-ready"
	case startupAfterParentSync:
		return "after-parent-sync"
	case startupBeforeEpoch:
		return "before-epoch"
	case startupAfterEpoch:
		return "after-epoch"
	default:
		return fmt.Sprintf("startupStage(%d)", s)
	}
}

type startupObserver interface{ Observe(startupStage) }

func startStore(ctx context.Context, directory string, config Config) (*validatedStore, error) {
	return startStoreObserved(ctx, directory, config, nil)
}

func startStoreObserved(
	ctx context.Context,
	directory string,
	config Config,
	observer startupObserver,
) (_ *validatedStore, err error) {
	defer func() { err = classifyStartupError(err) }()
	if ctx == nil || directory == "" {
		return nil, ErrInvalidInput
	}
	// This refuses what no store allows. Its SQLite settings do not depend on the policy.
	provisional, err := config.forPolicy(config.Policy.loosest())
	if err != nil {
		return nil, err
	}
	limits, err := resolveLimits(config.Limits)
	if err != nil {
		return nil, err
	}
	if _, err := limitsWorkingCharge(limits, provisional.Runtime.Delivery.Items); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, context.Cause(ctx))
	}
	owner, err := acquireDirectoryObserved(directory, observer)
	if err != nil {
		return nil, err
	}
	opened := &validatedStore{owner: owner, sessionLimits: limits}
	defer func() {
		if err != nil {
			cleanupErr := errors.Join(
				opened.closeDatabase(), owner.removeCreatedLock(), owner.close(),
			)
			err = errors.Join(err, cleanupErr)
			if cleanupErr != nil {
				err = errors.Join(err, ErrStorage)
			}
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				err = errors.Join(err, context.Cause(ctx))
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, context.Cause(ctx))
	}
	hasDatabase, err := owner.checkContents()
	if err != nil {
		return nil, err
	}
	path := filepath.Join(owner.path, databaseName)
	if !hasDatabase {
		complete, err := config.forPolicy(config.Policy.forNewStore())
		if err != nil {
			return nil, config.Policy.newStoreError(err)
		}
		if err := opened.createDatabase(ctx, complete, observer); err != nil {
			return nil, err
		}
	}
	counts, err := opened.openExisting(ctx, path, provisional.Runtime.SQLite, &config)
	if err != nil {
		return nil, err
	}
	config = opened.config
	if err := owner.removeUnfinished(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, context.Cause(ctx))
	}
	// The database was opened by its path, and the lock does not cover another directory there.
	if err := owner.verify(); err != nil {
		return nil, err
	}
	if counts.interrupted {
		if err := opened.recoverAttempts(ctx, config); err != nil {
			return nil, err
		}
	} else if _, err := opened.checkpointLargeWAL(ctx, config); err != nil {
		// Without this, a WAL above WALRefusal would put the new session into maintenance.
		return nil, err
	}
	if observer != nil {
		observer.Observe(startupBeforeEpoch)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, context.Cause(ctx))
	}
	epoch, err := nextIdentity(opened.metadata.epoch)
	if err != nil {
		return nil, err
	}
	next := opened.metadata
	next.epoch, next.retention = epoch, next.retention.updated(config)
	rows, err := opened.limitsForSession(time.Now())
	if err != nil {
		return nil, err
	}
	// Cancellation cannot interrupt an entered fencing transaction or namespace barrier.
	boundary := context.WithoutCancel(ctx)
	err = opened.writeEpochObserved(boundary, next, rows, observer)
	if err != nil {
		return nil, err
	}
	opened.metadata, opened.limits = next, rows
	if observer != nil {
		observer.Observe(startupAfterEpoch)
	}
	if err := opened.synchronizeCreation(observer); err != nil {
		return nil, err
	}
	if err := owner.writeMark(createdMark); err != nil {
		return nil, err
	}
	if err := opened.storage.selectDurability(boundary, config.Durability); err != nil {
		return nil, err
	}
	if err := owner.verify(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, context.Cause(ctx))
	}
	return opened, nil
}

func (s *validatedStore) openDatabase(ctx context.Context, path string, mode openMode) error {
	flags := os.O_RDWR
	if mode == openCreate {
		flags |= os.O_CREATE | os.O_EXCL
	}
	var err error
	s.main, err = os.OpenFile(path, flags, 0600)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	info, err := s.main.Stat()
	if err != nil {
		return err
	}
	if mode != openCreate && info.Size() == 0 {
		// SQLite deletes the WAL of an empty database when it opens it.
		return corrupt("the database queue.sqlite3 is empty")
	}
	s.storage, err = openStoreConnection(ctx, path, mode)
	if err != nil {
		return err
	}
	return verifyOwnedDescriptor(s.main, path)
}

// createDatabase uses a temporary name until the database is complete, so queue.sqlite3 is never
// an unfinished file.
func (s *validatedStore) createDatabase(
	ctx context.Context,
	config Config,
	observer startupObserver,
) error {
	if err := s.owner.writeMark(creatingMark); err != nil {
		return err
	}
	if err := syncOwnedDescriptor(s.owner.directory, s.owner.path); err != nil {
		return err
	}
	if err := s.owner.removeUnfinished(); err != nil {
		return err
	}
	temporary := filepath.Join(s.owner.path, temporaryName)
	if err := s.openDatabase(ctx, temporary, openCreate); err != nil {
		return err
	}
	if err := s.storage.bootstrap(ctx, true, config.Runtime.SQLite); err != nil {
		return err
	}
	if err := s.storage.configurePolicy(ctx, temporary, config.Policy); err != nil {
		return err
	}
	if err := s.storage.initializeObserved(ctx, config, observer); err != nil {
		return err
	}

	if err := s.closeStorage(); err != nil {
		return err
	}
	// SQLite does not report a close that could not copy the WAL into the database.
	if _, err := os.Lstat(temporary + "-wal"); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(corrupt("the new database still has a WAL"), err)
	}
	if err := syncOwnedDescriptor(s.main, temporary); err != nil {
		return err
	}

	// Files of a restore can have appeared. The link itself refuses an existing queue.sqlite3.
	if _, err := s.owner.checkContents(); err != nil {
		return err
	}
	if err := s.owner.publishDatabase(); err != nil {
		return err
	}
	if err := s.synchronizeCreation(nil); err != nil {
		return err
	}
	return s.closeDatabase()
}

// openExisting validates the store on a read-only connection, because that connection cannot
// copy the WAL into the database or delete it. A refused store therefore keeps its files.
func (s *validatedStore) openExisting(
	ctx context.Context,
	path string,
	tuning SQLiteConfig,
	expected *Config,
) (recordCounts, error) {
	if err := s.openDatabase(ctx, path, openReadOnly); err != nil {
		return recordCounts{}, err
	}
	if err := s.storage.configureTuning(ctx, tuning); err != nil {
		return recordCounts{}, err
	}
	counts, err := s.validate(ctx, path, expected)
	if err != nil {
		return recordCounts{}, err
	}
	mark, err := s.owner.readMark()
	if err != nil {
		return recordCounts{}, err
	}
	// The first Open commits epoch 1 before it replaces this mark and returns.
	if s.metadata.epoch == 0 && mark != creatingMark {
		return recordCounts{}, corrupt(
			"the WAL queue.sqlite3-wal is missing or damaged, or an earlier build did not finish " +
				"the store, restore the WAL or, if the store was never used, delete the directory",
		)
	}
	if err := s.closeDatabase(); err != nil {
		return recordCounts{}, err
	}

	if err := s.openDatabase(ctx, path, openReadWrite); err != nil {
		return recordCounts{}, err
	}
	if err := s.storage.bootstrap(ctx, false, tuning); err != nil {
		return recordCounts{}, err
	}
	return counts, s.storage.configurePolicy(ctx, path, s.metadata.policy)
}

// validate accepts any policy and durability if expected is nil. Otherwise, it sets s.config.
func (s *validatedStore) validate(
	ctx context.Context,
	path string,
	expected *Config,
) (recordCounts, error) {
	started := time.Now()
	metadata, err := s.storage.readMetadata(ctx)
	if err != nil {
		return recordCounts{}, err
	}
	if err := s.storage.validateSchemaForFormat(ctx, metadata.policy.Format); err != nil {
		return recordCounts{}, err
	}
	if expected != nil {
		if err := metadata.checkConfig(*expected); err != nil {
			return recordCounts{}, err
		}
		s.config, err = expected.forPolicy(metadata.policy)
		if err != nil {
			return recordCounts{}, err
		}
	}
	if err := s.storage.configurePolicy(ctx, path, metadata.policy); err != nil {
		return recordCounts{}, err
	}
	metadata.retention, err = s.storage.readRetention(ctx, metadata.policy.Format)
	if err != nil {
		return recordCounts{}, err
	}
	counts, records, err := s.storage.validateLogicalState(ctx, metadata)
	if err != nil {
		return recordCounts{}, err
	}
	metadata.retries, metadata.delayed = counts.retries, counts.delayed
	metadata.blocked, metadata.limited = counts.blocked, counts.limited
	metadata.stoppedKeys = counts.stoppedKeys
	s.limits, s.pendingOfLimit = counts.limits, counts.pendingOfLimit
	s.metadata = metadata
	s.validation = ValidationStats{LogicalRecords: records, Duration: time.Since(started)}
	return counts, nil
}

// unfinishedNames are the only queue files that Open deletes. No caller ever got a queue on them.
var unfinishedNames = []string{
	temporaryName, temporaryName + "-journal", temporaryName + "-wal", temporaryName + "-shm",
}

// checkContents reports whether the directory has a database. It returns an error if a file or
// mark shows that one is missing.
func (o *directoryOwner) checkContents() (bool, error) {
	mark, err := o.readMark()
	if err != nil {
		return false, err
	}
	if _, err := o.directory.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	// Only nine names are allowed, so ten entries always include an unexpected one.
	entries, err := o.directory.ReadDir(10)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	hasMain := false
	sidecar := ""
	for _, entry := range entries {
		switch name := entry.Name(); name {
		case databaseName:
			hasMain = true
		case walName, databaseName + "-shm":
			sidecar = name
		case databaseName + "-journal":
			info, err := entry.Info()
			if err != nil {
				return false, err
			}
			if info.Size() == 0 {
				continue // It holds nothing to undo.
			}
			return false, corrupt("queue.sqlite3-journal can hold an unfinished change, do not delete " +
				"it, run sqlite3 queue.sqlite3 'PRAGMA journal_mode=WAL' in the directory")
		case "LOCK", ".DS_Store": // The macOS Finder writes .DS_Store into any folder it shows.
		default:
			if !slices.Contains(unfinishedNames, name) {
				return false, fmt.Errorf("unexpected queue artifact %q: %w", name, ErrStorage)
			}
		}
		if !entry.Type().IsRegular() {
			return false, fmt.Errorf("queue artifact %q is not a file: %w", entry.Name(), ErrStorage)
		}
	}
	if hasMain {
		return true, nil
	}
	if sidecar != "" {
		return false, fmt.Errorf("queue artifact %q has no database: %w", sidecar, ErrStorage)
	}
	if mark == createdMark {
		return false, corrupt("the database queue.sqlite3 is missing, " +
			"restore a backup or delete the directory to start over")
	}
	return false, nil
}

// LOCK holds one of these marks, or it is empty.
const (
	creatingMark = "creating\n"
	createdMark  = "created\n"
)

func (o *directoryOwner) readMark() (string, error) {
	var buffer [len(creatingMark) + 1]byte
	count, err := o.lock.ReadAt(buffer[:], 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	switch mark := string(buffer[:count]); mark {
	case "", creatingMark, createdMark:
		return mark, nil
	case strings.Repeat("\x00", len(creatingMark)), strings.Repeat("\x00", len(createdMark)):
		return "", nil // A power loss before the sync can leave zeros.
	}
	return "", corrupt("unexpected content in LOCK, " +
		"copy queue.sqlite3 and queue.sqlite3-wal to a new directory and open that")
}

// writeMark also syncs an existing mark, because an earlier Open may have stopped before that.
func (o *directoryOwner) writeMark(mark string) error {
	current, err := o.readMark()
	if err != nil {
		return err
	}
	// LOCK now describes the store, so an Open that fails later must keep it.
	o.lockCreated = false
	if current != mark {
		// A crash between these two calls leaves an empty LOCK, never a mix of two marks.
		if err := o.lock.Truncate(0); err != nil {
			return err
		}
		if _, err := o.lock.WriteAt([]byte(mark), 0); err != nil {
			return err
		}
	}
	return syncOwnedDescriptor(o.lock, filepath.Join(o.path, "LOCK"))
}

func (o *directoryOwner) removeUnfinished() error {
	for _, name := range unfinishedNames {
		if err := o.root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// publishDatabase uses a link, because a rename could replace a store that has just appeared.
func (o *directoryOwner) publishDatabase() error {
	if err := o.verify(); err != nil {
		return err
	}
	err := o.root.Link(temporaryName, databaseName)
	if errors.Is(err, os.ErrExist) {
		return err
	}
	if err != nil {
		return fmt.Errorf("name the new database, which needs a file system with hard links: %w", err)
	}
	return o.root.Remove(temporaryName)
}

// removeCreatedLock must run under the lock. A concurrent Open that already opened the removed
// file fails its identity check, so two owners cannot hold different files.
func (o *directoryOwner) removeCreatedLock() error {
	if !o.lockCreated {
		return nil
	}
	if err := o.verify(); err != nil {
		return err
	}
	return o.root.Remove("LOCK")
}

func (s *store) initializeObserved(
	ctx context.Context,
	config Config,
	observer startupObserver,
) (err error) {
	if observer != nil {
		observer.Observe(startupBeforeInitialize)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	boundary := context.WithoutCancel(ctx)
	if _, err := s.conn.ExecContext(boundary, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_, rollbackErr := s.conn.ExecContext(boundary, "ROLLBACK")
			err = errors.Join(err, rollbackErr)
		}
	}()
	if err := s.createSchemaForFormat(boundary, config.Policy.Format); err != nil {
		return err
	}
	if config.Policy.Format == FormatV2 {
		if _, err := s.conn.ExecContext(boundary, insertRetentionQuery); err != nil {
			return err
		}
	}
	var uuid UUID
	if _, err := rand.Read(uuid[:]); err != nil {
		return err
	}
	policy := encodePolicy(config.Policy)
	values := [metaCleanupMarkers][]byte{}
	for i := range values {
		encoded := encodeUint64(0)
		values[i] = encoded[:]
	}
	for _, key := range []int{metaSchema, metaFormatVersion, metaAccountingVersion} {
		encoded := encodeUint64(1)
		values[key-1] = encoded[:]
	}
	version, err := schemaVersionForFormat(config.Policy.Format)
	if err != nil {
		return err
	}
	encodedVersion := encodeUint64(version)
	values[metaSchema-1] = encodedVersion[:]
	values[metaFormat-1] = []byte(config.Policy.Format)
	values[metaUUID-1] = uuid[:]
	values[metaPolicy-1] = policy[:]
	values[metaDurability-1] = []byte{byte(config.Durability)}
	for i, value := range values {
		if _, err := s.conn.ExecContext(
			boundary,
			"INSERT INTO meta VALUES(?,?)",
			i+1,
			value,
		); err != nil {
			return err
		}
	}
	if observer != nil {
		observer.Observe(startupDuringInitialize)
	}
	_, err = s.conn.ExecContext(boundary, "COMMIT")
	if err == nil && observer != nil {
		observer.Observe(startupAfterInitialize)
	}
	return err
}

// writeEpochObserved writes the epoch of next, and its retention periods and the limits if they
// differ.
func (s *validatedStore) writeEpochObserved(
	ctx context.Context,
	next storeMetadata,
	limits []storedLimit,
	observer startupObserver,
) (err error) {
	conn := s.storage.conn
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	encoded := encodeUint64(next.epoch)
	_, err = conn.ExecContext(
		ctx,
		"UPDATE meta SET value=? WHERE key=?",
		encoded[:],
		metaEpoch,
	)
	if err == nil && next.retention != s.metadata.retention {
		err = s.storage.writeRetention(ctx, next.retention)
	}
	if err == nil {
		err = s.storage.writeLimits(ctx, s.limits, limits)
	}
	if err != nil {
		_, rollbackErr := conn.ExecContext(ctx, "ROLLBACK")
		return errors.Join(err, rollbackErr)
	}
	if observer != nil {
		observer.Observe(startupDuringEpoch)
	}
	_, err = conn.ExecContext(ctx, "COMMIT")
	return err
}

func (s *validatedStore) synchronizeCreation(observer startupObserver) error {
	path := filepath.Join(s.owner.path, databaseName)
	if err := syncOwnedDescriptor(s.main, path); err != nil {
		return err
	}
	if err := syncOwnedDescriptor(s.owner.directory, s.owner.path); err != nil {
		return err
	}
	// A prior creator may have stopped before persisting the parent entry.
	parentPath := filepath.Dir(s.owner.path)
	if err := syncOwnedDescriptor(s.owner.parent, parentPath); err != nil {
		return err
	}
	if observer != nil {
		observer.Observe(startupAfterParentSync)
	}
	return nil
}

func (s *validatedStore) close() error {
	return errors.Join(s.closeDatabase(), s.owner.close())
}

func (s *validatedStore) closeDatabase() error {
	err := s.closeStorage()
	if s.main != nil {
		err = errors.Join(err, s.main.Close())
		s.main = nil
	}
	return err
}

func (s *validatedStore) closeStorage() error {
	if s.storage == nil {
		return nil
	}
	err := s.storage.close()
	s.storage = nil
	return err
}

func classifyStartupError(err error) error {
	if err == nil {
		return nil
	}
	for _, category := range []error{
		ErrInvalidInput, ErrCapacity, ErrConfigMismatch, ErrUnsupported, ErrInUse, ErrExhausted,
		context.Canceled, context.DeadlineExceeded, ErrStorage,
	} {
		if errors.Is(err, category) {
			return err
		}
	}
	return errors.Join(ErrStorage, err)
}
