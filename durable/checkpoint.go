package durable

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/mattn/go-sqlite3"
)

type walObserver interface{ WALBytes() (Bytes, error) }

func (q *Queue) observeWAL() (Bytes, error) {
	if q.walObserver != nil {
		return q.walObserver.WALBytes()
	}
	info, err := os.Stat(filepath.Join(q.opened.owner.path, walName))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.Join(ErrStorage, err)
	}
	return Bytes(info.Size()), nil
}

func (q *Queue) sampleStorage(ctx context.Context) error {
	wal, err := q.observeWAL()
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	info, err := q.opened.main.Stat()
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	use, err := q.opened.storage.readPages(ctx)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.snapshot.Store.DatabaseBytes = Bytes(info.Size())
	q.snapshot.Store.WALBytes = wal
	q.snapshot.Store.PageCount = use.total
	q.snapshot.Store.FreePages = use.free
	q.snapshot.Disk.Valid = true
	q.snapshot.Disk.At = time.Now()
	q.addCounterLocked(&q.snapshot.Disk.Sequence, 1)
	return q.checkEnvelopeLocked(wal)
}

func (q *Queue) sampleOrFault(ctx context.Context) {
	err := q.sampleStorage(ctx)
	detail := describeCause(err)
	if !detail.Storage {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.faultLocked(err, detail)
}

func (q *Queue) checkEnvelopeLocked(wal Bytes) error {
	if wal > q.config.Runtime.SQLite.WALRefusal {
		return q.enterMaintenanceLocked(MaintenanceWALRefusal)
	}
	return nil
}

func (q *Queue) enterMaintenanceLocked(reason MaintenanceReason) error {
	if q.maintenance {
		return q.maintenanceErrorLocked()
	}
	q.maintenance = true
	q.snapshot.Maintenance = MaintenanceDiagnostic{
		Reason: reason, WALBytes: q.snapshot.Store.WALBytes, Checkpoint: q.snapshot.Checkpoint,
		DatabaseBytes: q.snapshot.Store.DatabaseBytes, PageCount: q.snapshot.Store.PageCount,
		FreePages: q.snapshot.Store.FreePages,
	}
	if q.terminal == nil {
		q.terminal = q.maintenanceErrorLocked()
		q.snapshot.Cause.Detail = reason.String()
		q.snapshot.Cause.Operation = CheckpointOperation
	}
	// Whoever sees the end of delivery can then rely on Stopping.
	q.publishStoppingLocked()
	q.stopDeliveryLocked()
	q.cacheCauseLocked()
	q.cacheStateLocked()
	q.signalLocked()
	return q.maintenanceErrorLocked()
}

func (q *Queue) maintenanceErrorLocked() error {
	return fmt.Errorf("%w (%s)", ErrMaintenanceRequired, q.snapshot.Maintenance.Reason)
}

func (q *Queue) beforeWrite(ctx context.Context) error {
	q.mu.Lock()
	if err := q.writeRefusalLocked(); err != nil {
		q.mu.Unlock()
		return err
	}
	cached := q.snapshot.Store.WALBytes
	err := q.checkEnvelopeLocked(cached)
	q.mu.Unlock()
	if err != nil {
		return err
	}
	if err := q.sampleStorage(ctx); err != nil {
		return err
	}
	q.mu.Lock()
	current := q.snapshot.Store.WALBytes
	q.mu.Unlock()
	if max(cached, current) >= q.config.Runtime.SQLite.CheckpointTrigger {
		if err := q.checkpoint(ctx); err != nil {
			return err
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	// This decision admits the transaction, including its BeforeExecute hook.
	return q.writeRefusalLocked()
}

func (q *Queue) writeRefusalLocked() error {
	if q.aborting {
		return ErrStopped
	}
	if q.maintenance {
		return q.maintenanceErrorLocked()
	}
	return nil
}

func (q *Queue) checkpoint(ctx context.Context) error {
	q.mu.Lock()
	if err := q.writeRefusalLocked(); err != nil {
		q.mu.Unlock()
		return err
	}
	// Admission is ordered with Abort, but SQL never holds the state mutex.
	q.startCheckpointLocked()
	q.mu.Unlock()
	return q.runCheckpoint(ctx)
}

func (q *Queue) idleCheckpoint(ctx context.Context) error {
	q.mu.Lock()
	if q.closing {
		q.mu.Unlock()
		return nil
	}
	if err := q.writeRefusalLocked(); err != nil {
		q.mu.Unlock()
		return err
	}
	if q.snapshot.Store.WALBytes == 0 {
		q.mu.Unlock()
		return nil
	}
	// Idle admission shares the ordering of Close and Abort, with SQL outside the mutex.
	q.startCheckpointLocked()
	q.mu.Unlock()
	return q.runCheckpoint(ctx)
}

func (q *Queue) runCheckpoint(ctx context.Context) (err error) {
	defer func() { q.finishCheckpoint(err) }()
	return q.checkedCheckpoint(ctx, q.config.Durability)
}

func (q *Queue) startCheckpointLocked() {
	q.addCounterLocked(&q.snapshot.Outcomes.Checkpoints, 1)
	q.snapshot.Checkpoint = CheckpointStats{}
}

func (q *Queue) finishCheckpoint(err error) {
	if err == nil {
		return
	}
	q.mu.Lock()
	q.addCounterLocked(&q.snapshot.Outcomes.CheckpointFailures, 1)
	q.mu.Unlock()
}

func (q *Queue) checkedCheckpoint(ctx context.Context, durability Durability) error {
	if err := q.opened.storage.selectDurability(ctx, Synchronized); err != nil {
		return errors.Join(ErrStorage, err)
	}
	if err := q.truncateWAL(ctx); err != nil {
		return err
	}
	if durability == ProcessCrash {
		if err := q.opened.storage.selectDurability(ctx, durability); err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	return nil
}

func (q *Queue) truncateWAL(ctx context.Context) error {
	started := time.Now()
	var stats CheckpointStats
	err := q.opened.storage.conn.QueryRowContext(ctx,
		"PRAGMA wal_checkpoint(TRUNCATE)").Scan(&stats.Busy, &stats.Frames, &stats.Completed)
	stats.Duration = time.Since(started)
	stats.Valid = err == nil
	q.mu.Lock()
	q.snapshot.Checkpoint = stats
	q.mu.Unlock()
	if err != nil {
		if sqliteCheckpointBlocked(err) {
			q.mu.Lock()
			result := q.enterMaintenanceLocked(MaintenanceCheckpointBlocked)
			q.mu.Unlock()
			return result
		}
		return errors.Join(ErrStorage, err)
	}
	wal, err := q.observeWAL()
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.snapshot.Store.WALBytes = wal
	if stats.Busy != 0 || stats.Frames != stats.Completed || wal != 0 {
		return q.enterMaintenanceLocked(MaintenanceCheckpointBlocked)
	}
	return nil
}

func (q *Queue) shutdownBarrier(ctx context.Context) (err error) {
	// The coordinator admitted this barrier under the lifecycle mutex.
	q.mu.Lock()
	q.startCheckpointLocked()
	q.mu.Unlock()
	defer func() { q.finishCheckpoint(err) }()
	if err := q.checkedCheckpoint(ctx, Synchronized); err != nil {
		return fmt.Errorf("shutdown checkpoint: %w", err)
	}
	return q.sampleStorage(ctx)
}

func sqliteCheckpointBlocked(err error) bool {
	var sqliteErr sqlite3.Error
	return errors.As(err, &sqliteErr) &&
		(sqliteErr.Code == sqlite3.ErrBusy || sqliteErr.Code == sqlite3.ErrLocked)
}
