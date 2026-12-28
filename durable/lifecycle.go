package durable

import (
	"context"
	"errors"
	"time"
)

// Open validates and owns directory until the returned Queue joins. Its context
// controls startup only. A failed publication returns nil and releases all handles.
// It creates directory if needed, but not its parent. It does not check the filesystem.
// Settings that no store allows fail before it creates anything.
// If the WAL has reached SQLiteConfig.CheckpointTrigger, Open first empties it. Meanwhile, it
// ignores ctx, and it can wait for BusyTimeout. If another reader blocks this, Open succeeds, and
// the session starts in maintenance. A full disk returns [ErrStorage].
// It finishes the creation of a store that an earlier Open did not complete. It returns
// [ErrStorage] if the database of a complete store is missing, or if it can tell that the WAL is.
// It counts each attempt that the last session left unresolved as failed, and the record is dead if
// no attempts remain. It drops the canceled records among them. The queue keeps database pages in
// reserve for that. If a store has too few of them, such as after a [Resize] to a lower
// DatabaseLimit, Open returns [ErrStorage]. Call [Resize] with a larger DatabaseLimit, then open
// the store again. It returns [ErrCapacity] if the store has no room for another limit, because
// pending records or the rates of limits that are not in Config.Limits use all 64. It stores
// changed retention periods and limits with the epoch of the session. If it is canceled before
// that, it stores none, and if it fails later, it can have stored them. Directory input and its
// absolute form must each fit 4095 bytes, and its resolved form 490. Longer paths return
// [ErrInvalidInput]. Relative paths and symlinks work.
func Open(ctx context.Context, directory string, config Config) (*Queue, error) {
	opened, err := startStore(ctx, directory, config)
	if err != nil {
		return nil, err
	}
	config = opened.config
	queue := &Queue{
		claims:        make([]claim, config.Runtime.Delivery.Items),
		deliveryDirty: true, opened: opened, config: config,
		ordinary: admissionPool{slots: make([]command, config.Runtime.Ordinary.Commands),
			budget: config.Runtime.Ordinary},
		progress: admissionPool{slots: make([]command, config.Runtime.Progress.Commands),
			budget: config.Runtime.Progress},
		changed: make(chan struct{}), noDelivery: make(chan struct{}),
		stopping: make(chan struct{}), done: make(chan struct{}),
	}
	queue.openGroups(time.Now())
	queue.deliverable = queue.deliverableItems()
	err = errors.Join(queue.refreshNextDue(ctx), queue.refreshOldestDead(ctx), cancellation(ctx))
	if err != nil {
		return nil, errors.Join(err, opened.close())
	}
	queue.snapshot.Store = opened.metadata.info()
	queue.snapshot.RetentionPaused = config.PauseRetention
	queue.snapshot.Recovered = opened.recovered
	queue.snapshot.OpenedAt = time.Now().Round(0)
	queue.snapshot.Validation = opened.validation
	queue.snapshot.Disk.Cache = config.Runtime.SQLite.Cache / 1024 * 1024
	queue.snapshot.Disk.Mmap = config.Runtime.SQLite.Mmap
	queue.snapshot.Disk.WALRefusal = config.Runtime.SQLite.WALRefusal
	go queue.coordinate()
	return queue, nil
}

// StopAdmission rejects later Submit handoffs, including empty batches. Earlier
// handoffs finish and Lookup remains available.
func (q *Queue) StopAdmission() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.admissionStopped = true
	q.refuseWaitersLocked()
	q.signalLocked()
}

func (q *Queue) cutoffLocked() {
	if q.closing {
		return
	}
	q.publishStoppingLocked()
	q.stopDeliveryLocked()
	q.closing = true
	q.admissionStopped = true
	q.cacheCauseLocked()
	q.cacheStateLocked()
	q.refuseWaitersLocked()
	q.signalLocked()
}

// Stopping closes after a terminal cutoff. Resource ownership lasts until Done.
// Close, Abort, a fault, and maintenance cause it, and [Queue.Err] then returns the reason.
func (q *Queue) Stopping() <-chan struct{} { return q.stopping }

// Err returns nil until Stopping closes, also after StopDelivery alone. Then it returns the error
// that Receive returns too, which matches [ErrStopped] and, except after a plain Close, the cause.
func (q *Queue) Err() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.stopping:
		return errors.Join(ErrStopped, q.terminal)
	default:
		return nil
	}
}

// DeliveryStopped closes once Receive takes no more records, because of StopDelivery, Close, Abort,
// a fault, or maintenance. A Receive that already took records can still return them. Except
// after StopDelivery, Stopping closes too, and [Queue.Err] returns the reason.
func (q *Queue) DeliveryStopped() <-chan struct{} { return q.noDelivery }

// Done closes after the coordinator releases the connection and directory lock.
func (q *Queue) Done() <-chan struct{} { return q.done }

// Abort requests terminal shutdown without a new explicit checkpoint. Executing
// storage finishes at a safe boundary. Wait joins and returns the terminal cause.
// Attempts still held count as failed, as for [Queue.Close]. The queue keeps cause in full.
// A nil cause stands for [ErrStopped]. Only the first cause counts, and an Abort of a closed queue
// does nothing.
func (q *Queue) Abort(cause error) {
	if cause == nil {
		cause = ErrStopped
	}
	detail := describeCause(cause)
	detail.Operation = AbortOperation
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.done:
		return
	default:
	}
	if q.terminal == nil {
		q.terminal = cause
		q.snapshot.Cause = detail
		q.faulted = detail.Storage
		q.exhausted = detail.Exhausted
	}
	q.aborting = true
	q.cutoffLocked()
	q.signalLocked()
}

// Wait joins the coordinator and returns terminal and observable closure errors.
func (q *Queue) Wait() error {
	<-q.done
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.terminal
}

// Close refuses new calls, finishes the ones that it already accepted, syncs all data to the
// database file, and empties the WAL. If ctx ends first, it aborts the queue but still waits, so it
// can return after the deadline, such as while the disk is slow. The directory is then released.
// The next Open counts each attempt still held as failed, so call [Queue.Release] for unfinished
// work first.
//
// The final sync is not guaranteed after an abort or a fault, or if another reader blocks the
// checkpoint. Close returns [ErrMaintenanceRequired] for the reader, but also if the session
// needed maintenance before and the final sync succeeded.
//
// Close returns every error that it can observe. SQLite hides some errors at close, and a canceled
// ctx can hide an SQL error, so cancellation alone does not prove that the storage is healthy.
//
// A later call waits for the end of the queue too, and returns the same result.
func (q *Queue) Close(ctx context.Context) error {
	if ctx == nil {
		return errNilContext
	}
	q.mu.Lock()
	q.cutoffLocked()
	q.mu.Unlock()
	select {
	case <-q.done:
		return q.Wait()
	case <-ctx.Done():
		q.Abort(cancellation(ctx))
		return q.Wait()
	}
}

func (q *Queue) publishStoppingLocked() {
	select {
	case <-q.stopping:
	default:
		close(q.stopping)
	}
}
