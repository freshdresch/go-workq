package durable

import (
	"context"
	"errors"

	"github.com/freshdresch/go-workq/workq"
)

// Open validates and owns directory until the returned Queue joins. Its context
// controls startup only. A failed publication returns nil and releases all handles.
// It creates directory if needed, but not its parent. It does not check the filesystem.
// It finishes the creation of a store that an earlier Open did not complete. It returns
// [ErrStorage] if the database of a complete store is missing, or if it can tell that the WAL is.
// On sqlite-wal-v2, it counts each attempt that the last session left unresolved as failed
// and makes records with no attempts left dead. The queue keeps database pages in
// reserve for that. If a store has used them up, such as one that an earlier build filled, Open
// returns [ErrStorage]. Call [Resize] with a larger DatabaseLimit, then open the store again.
// Directory input and its absolute form must each fit 4095 bytes, and its resolved form 490.
// Longer paths return [ErrInvalidInput]. See the package path-resolution memory boundary.
func Open(ctx context.Context, directory string, config Config) (*Queue, error) {
	config = normalizeConfig(config)
	opened, err := startStore(ctx, directory, config)
	if err != nil {
		return nil, err
	}
	capacity, err := deliveryRingCapacity(config.Runtime.Delivery.Items)
	if err != nil {
		return nil, errors.Join(err, opened.close())
	}
	deliveryQueue, err := workq.New[int](capacity)
	if err != nil {
		return nil, errors.Join(err, opened.close())
	}
	queue := &Queue{
		deliveryQueue: deliveryQueue, claims: make([]claim, config.Runtime.Delivery.Items),
		deliveryDirty: true, deliverable: opened.metadata.deliverableItems(),
		opened: opened, config: config,
		ordinary: admissionPool{slots: make([]command, config.Runtime.Ordinary.Commands),
			budget: config.Runtime.Ordinary},
		progress: admissionPool{slots: make([]command, config.Runtime.Progress.Commands),
			budget: config.Runtime.Progress},
		changed: make(chan struct{}), noDelivery: make(chan struct{}),
		stopping: make(chan struct{}), done: make(chan struct{}),
	}
	err = errors.Join(queue.refreshNextDue(ctx), queue.refreshOldestDead(ctx), cancellation(ctx))
	if err != nil {
		return nil, errors.Join(err, opened.close())
	}
	queue.snapshot.Store = StoreInfo{UUID: opened.metadata.uuid, Epoch: opened.metadata.epoch,
		Policy: config.Policy, Durability: config.Durability, Counts: opened.metadata.counts,
		Retries: opened.metadata.retries, Delayed: opened.metadata.delayed}
	queue.snapshot.Outcomes = OutcomeStats{Interrupted: opened.interrupted, Dead: opened.dead}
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
	q.signalLocked()
}

func (q *Queue) cutoffLocked() {
	if q.closing {
		return
	}
	q.stopDeliveryLocked()
	q.closing = true
	q.admissionStopped = true
	q.cacheCauseLocked()
	q.cacheStateLocked()
	q.publishStoppingLocked()
	q.signalLocked()
}

// Stopping closes after a terminal cutoff. Resource ownership lasts until Done.
func (q *Queue) Stopping() <-chan struct{} { return q.stopping }

// DeliveryStopped closes once Receive takes no more records, because of StopDelivery, Close, Abort,
// a fault, or maintenance. A Receive that already took records can still return them. Except
// after StopDelivery, Stopping closes too.
func (q *Queue) DeliveryStopped() <-chan struct{} { return q.noDelivery }

// Done closes after the coordinator releases the connection and directory lock.
func (q *Queue) Done() <-chan struct{} { return q.done }

// Abort requests terminal shutdown without a new explicit checkpoint. Executing
// storage finishes at a safe boundary. Wait joins and returns the terminal cause.
// Attempts still held count as failed, as for [Queue.Close].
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

// Close cuts off handoffs, settles earlier commands, explicitly synchronizes the
// store, and joins. Context cancellation requests Abort and still waits for join.
// On sqlite-wal-v2, the next Open counts each attempt still held as failed, so call
// [Queue.Release] for unfinished work first.
func (q *Queue) Close(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidInput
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
