package durable

import (
	"context"
	"errors"
	"time"
)

func (q *Queue) nextLocked() (*admissionPool, *command) {
	return q.nextAfterLocked(0)
}

func (q *Queue) nextAfterLocked(after uint64) (*admissionPool, *command) {
	var selected *command
	var selectedPool *admissionPool
	for _, pool := range []*admissionPool{&q.ordinary, &q.progress} {
		for index := range pool.slots {
			slot := &pool.slots[index]
			if !slot.used || !slot.handed || slot.finished || slot.sequence <= after {
				continue
			}
			if selected == nil || slot.sequence < selected.sequence {
				selected, selectedPool = slot, pool
			}
		}
	}
	return selectedPool, selected
}

func (q *Queue) coordinate() {
	// This is the session execution lifetime, independent of every caller context.
	ctx := context.Background()
	ticker := time.NewTicker(q.config.Runtime.SQLite.CheckpointInterval)
	defer ticker.Stop()
	q.sampleOrFault(ctx)
	q.mu.Lock()
	var commandTurns Count
	for {
		// Moving one batch in each turn starves neither the commands nor the due records.
		if q.awaitingDueLocked() && !time.Now().Before(q.nextDue) {
			q.mu.Unlock()
			err := q.moveDueRecords(ctx)
			detail := describeCause(err)
			q.mu.Lock()
			if err != nil && !detail.Maintenance {
				q.faultLocked(err, detail)
			}
		}
		q.wakeForRoomLocked()
		if q.deliveryDirty && !q.deliveryStopped {
			q.dispatchLocked(ctx)
		}
		q.updateBacklogLocked(ctx)
		if q.deliveryStopped && !q.deliveryClosed {
			q.closeDeliveryLocked()
		}
		pool, slot := q.nextLocked()
		if slot == nil || commandTurns >= q.config.Runtime.Maintenance.MaxCommandTurns {
			// One batch of each in a turn starves none of them, nor the commands.
			expired := q.maintainLocked(ctx, q.expiryDue(time.Now()), q.expireDeadRecords)
			cleanupDue := q.opened.metadata.counts.CleanupMarkers > 0
			cleaned := q.maintainLocked(ctx, cleanupDue, q.cleanupTurn)
			swept := q.maintainLocked(ctx, q.sweepDue(time.Now()), q.sweepReceipts)
			// A pass takes many turns without a wait, and a tick must not wait for its end.
			idlePass := swept && slot == nil
			if idlePass {
				select {
				case <-ticker.C:
					q.mu.Unlock()
					q.idleTurn(ctx)
					q.mu.Lock()
				default:
				}
			}
			if expired || cleaned || swept {
				commandTurns = 0
				continue
			}
		}
		if slot == nil {
			if q.closing {
				break
			}
			if q.deliveryDirty && !q.deliveryStopped {
				continue
			}
			room := q.wakeForRoomLocked()
			if q.deliveryDirty && !q.deliveryStopped {
				continue
			}
			changed, due := q.changed, q.dueTimerLocked()
			q.mu.Unlock()
			select {
			case <-changed:
			case <-timerAt(room):
			case <-due:
				// If the clock moved back, nothing is due anymore, and a drain can end.
				q.mu.Lock()
				q.signalLocked()
				q.mu.Unlock()
			case <-ticker.C:
				q.idleTurn(ctx)
				q.mu.Lock()
				if q.admissionStopped {
					// Ticks can keep the timer above from ever firing, and a drain needs its signal.
					q.signalLocked()
				}
				q.mu.Unlock()
			}
			q.mu.Lock()
			continue
		}
		if slot.mutation() && !q.aborting && !q.maintenance {
			group := q.collectGroupLocked(ctx, pool, slot)
			if !q.aborting {
				q.mu.Unlock()
				err := q.executeGroup(ctx, &group)
				detail := describeCause(err)
				q.mu.Lock()
				if err != nil && !detail.Maintenance {
					q.faultLocked(err, detail)
				}
				q.snapshot.LastGroup = q.snapshot.CurrentGroup
				q.snapshot.CurrentGroup = GroupStats{}
				q.deliverable = q.deliverableItems()
				for index := range group.count {
					command := &group.commands[index]
					if command.err == nil && command.slot.kind != startCommand {
						q.deliveryDirty = true
					}
					q.finishLocked(command.pool, command.slot, command.result, nil, command.err)
				}
				if commandTurns < q.config.Runtime.Maintenance.MaxCommandTurns {
					commandTurns++
				}
				continue
			}
		}
		reject := q.aborting || (q.maintenance && slot.mutation())
		cause := errors.Join(ErrStopped, q.terminal)
		// Nobody gets the result of a read whose caller has given up.
		unwanted := slot.kind == readCommand && slot.abandoned
		q.mu.Unlock()
		result := CommitResult{Decision: NotApplied}
		var statuses []Status
		var err error
		if reject {
			err = cause
		} else if !unwanted {
			if slot.observer != nil {
				slot.observer.BeforeExecute()
			}
			switch slot.kind {
			case releaseCommand:
				result, err = q.executeRelease(ctx, slot)
			case readCommand:
				err = q.opened.storage.readTogether(ctx, slot.read)
			default:
				statuses, err = q.opened.storage.lookup(ctx, q.config.Policy.Format, slot.ids)
			}
		}
		detail := describeCause(err)
		q.mu.Lock()
		if !reject && detail.Storage {
			q.faultLocked(err, detail)
		}
		if err == nil && slot.kind == releaseCommand {
			q.deliveryDirty = true
		}
		q.finishLocked(pool, slot, result, statuses, err)
		if commandTurns < q.config.Runtime.Maintenance.MaxCommandTurns {
			commandTurns++
		}
	}
	q.closeDeliveryLocked()
	for index := range q.claims {
		q.clearClaimLocked(index)
	}
	// This locked decision admits the barrier, including healthy maintenance shutdown.
	graceful := !q.aborting
	q.mu.Unlock()
	var err error
	if graceful {
		err = q.shutdownBarrier(ctx)
	}
	if closeErr := q.opened.close(); closeErr != nil {
		err = errors.Join(err, ErrStorage, closeErr)
	}
	detail := describeCause(err)
	q.mu.Lock()
	if err != nil {
		q.terminal = errors.Join(q.terminal, err)
		q.faulted = q.faulted || detail.Storage
		if q.snapshot.Cause.Detail == "" {
			q.snapshot.Cause = detail
			q.snapshot.Cause.Operation = CloseOperation
		}
	}
	q.cacheCauseLocked()
	q.cacheStateLocked()
	q.snapshot.CurrentGroup = GroupStats{}
	q.snapshot.State = StateClosed
	close(q.done)
	q.signalLocked()
	q.mu.Unlock()
}

// dispatchLocked releases the mutex while it reads.
func (q *Queue) dispatchLocked(ctx context.Context) {
	q.mu.Unlock()
	err := q.dispatch(ctx)
	detail := describeCause(err)
	q.mu.Lock()
	if err != nil && !detail.Maintenance {
		q.faultLocked(err, detail)
	}
	q.backlogStale = true
}

func (q *Queue) healthy() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.healthyLocked()
}

func (q *Queue) healthyLocked() bool { return !q.aborting && !q.closing && !q.maintenance }

// idleTurn samples the storage and checkpoints the WAL of a healthy session.
func (q *Queue) idleTurn(ctx context.Context) {
	if !q.healthy() {
		return
	}
	err := q.sampleStorage(ctx)
	if err == nil {
		err = q.idleCheckpoint(ctx)
		if errors.Is(err, ErrStopped) {
			err = nil
		}
	}
	detail := describeCause(err)
	if err != nil && !detail.Maintenance {
		q.mu.Lock()
		q.faultLocked(err, detail)
		q.mu.Unlock()
	}
}

// maintainLocked runs work without the mutex if it is due and the session is healthy.
func (q *Queue) maintainLocked(
	ctx context.Context,
	due bool,
	work func(context.Context) error,
) (ran bool) {
	if !due || !q.healthyLocked() {
		return false
	}
	q.mu.Unlock()
	err := work(ctx)
	detail := describeCause(err)
	q.mu.Lock()
	if err != nil && !detail.Maintenance {
		q.faultLocked(err, detail)
	}
	return true
}

func (q *Queue) commitMaintenance(
	ctx context.Context,
	durability Durability,
	change func() (storeMetadata, error),
	publishLocked func(previous storeMetadata),
) error {
	_, err := q.commitChange(ctx, durability, change, publishLocked)
	return err
}

// commitChange commits the metadata that change returns in a transaction of its own. publishLocked
// gets the metadata from before the commit. An error without ErrStorage means that nothing was
// written, because the session needs maintenance or has ended.
func (q *Queue) commitChange(
	ctx context.Context,
	durability Durability,
	change func() (storeMetadata, error),
	publishLocked func(previous storeMetadata),
) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
	if err := q.beforeWrite(ctx); err != nil {
		return refused, err
	}
	defer q.sampleOrFault(ctx)
	storage := q.opened.storage
	if err := storage.begin(ctx, durability); err != nil {
		return refused, err
	}
	metadata, err := change()
	if err == nil {
		err = storage.writeSubmitMetadata(ctx, metadata)
	}
	if err != nil {
		return q.rollbackSubmit(ctx, errors.Join(ErrStorage, err))
	}
	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return CommitResult{Decision: Unknown}, errors.Join(ErrStorage, err)
	}

	previous := q.opened.metadata
	q.opened.metadata = metadata
	q.mu.Lock()
	defer q.mu.Unlock()
	q.cacheCountsLocked()
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	q.addLatencyLocked(&q.snapshot.CommitLatency, time.Since(commitStarted))
	publishLocked(previous)
	return CommitResult{Decision: Applied}, nil
}

func (q *Queue) rollbackSubmit(ctx context.Context, cause error) (CommitResult, error) {
	if err := q.opened.storage.rollbackBeforeCommit(ctx); err != nil {
		return CommitResult{Decision: Unknown}, errors.Join(cause, err)
	}

	q.mu.Lock()
	q.addCounterLocked(&q.snapshot.Outcomes.Rollbacks, 1)
	q.mu.Unlock()
	return CommitResult{Decision: NotApplied}, cause
}

func (q *Queue) faultLocked(err error, detail CauseInfo) {
	if q.terminal == nil {
		q.terminal = err
		q.snapshot.Cause = detail
		if detail.Exhausted {
			q.snapshot.Cause.Operation = DeliveryOperation
		} else {
			q.snapshot.Cause.Operation = StorageOperation
		}
		q.exhausted = detail.Exhausted
	} else if detail.Storage {
		q.terminal = errors.Join(q.terminal, err)
	}
	q.faulted = q.faulted || detail.Storage
	q.cacheCauseLocked()
	q.aborting = true
	q.cutoffLocked()
}

func (q *Queue) finishLocked(
	pool *admissionPool,
	slot *command,
	result CommitResult,
	statuses []Status,
	err error,
) {
	if slot.kind == startCommand && err != nil {
		q.releaseStartLocked(slot.deliveries)
	}
	cancel := slot.cancel
	unknown := result.Decision == Unknown && slot.reportsDecision()
	if unknown && !slot.abandoned {
		q.addCounterLocked(&q.snapshot.Outcomes.UnknownResponses, 1)
	}
	if slot.kind == ackCommand && !slot.submit {
		q.addLatencyLocked(&q.snapshot.AckLatency, time.Since(slot.handedAt))
		if err == nil {
			q.addCounterLocked(&q.snapshot.Outcomes.Acks, uint64(len(slot.tokens)))
		}
	}
	slot.tokens, slot.entries, slot.ids, slot.observer = nil, nil, nil, nil
	slot.deliveries, slot.failure, slot.read, slot.order = nil, nil, nil, nil
	slot.snooze, slot.keys, slot.found, slot.promoted = nil, nil, nil, promotions{}
	slot.limits, slot.limitedLanes = nil, nil
	slot.cancel, slot.released = nil, nil
	slot.result, slot.statuses, slot.err = result, statuses, err
	slot.finished = true
	if cancel != nil && cancel.closing != nil {
		// A handler can cancel its own record with its own context, so the answer comes first.
		close(cancel.closing)
	}
	if slot.abandoned {
		q.clearLocked(pool, slot)
	} else {
		q.signalLocked()
	}
}
