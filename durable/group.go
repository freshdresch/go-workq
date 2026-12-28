package durable

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// transactionObserver adds deterministic commit boundaries to a per-call test observer.
type transactionObserver interface {
	ObserveTransaction(string)
}

func (g *commandGroup) observeTransaction(stage string) {
	for index := range g.count {
		if observer, ok := g.commands[index].slot.observer.(transactionObserver); ok {
			observer.ObserveTransaction(stage)
		}
	}
}

type groupedCommand struct {
	pool   *admissionPool
	slot   *command
	result CommitResult
	err    error
}

type commandGroup struct {
	commands   []groupedCommand
	count      int
	operations Count
	encoded    Bytes
}

// mutation reports whether the command joins a group commit, which maintenance refuses.
func (c *command) mutation() bool {
	switch c.kind {
	case ackCommand, retireCommand, startCommand, failCommand, retryNowCommand, dropCommand,
		snoozeCommand:
		return true
	}
	return c.submit
}

// reportsDecision reports whether an Unknown can reach the caller. Receive reports no decision.
func (c *command) reportsDecision() bool {
	if c.kind == releaseCommand {
		return true
	}
	return c.mutation() && c.kind != startCommand
}

func (c *command) work() (Count, Bytes) {
	if c.submit {
		var encoded Bytes
		for _, entry := range c.entries {
			encoded += 88 + Bytes(len(entry.Codec)) + Bytes(len(entry.Payload))
		}
		return Count(len(c.entries)), encoded
	}
	switch c.kind {
	case ackCommand:
		return Count(len(c.tokens)), 56 * Bytes(len(c.tokens))
	case startCommand:
		return Count(len(c.deliveries)), 24 * Bytes(len(c.deliveries))
	case failCommand:
		return 1, 56 + Bytes(len(c.failure.text))
	case snoozeCommand:
		return 1, 56
	default:
		return 1, 24
	}
}

// committedGroup describes the last commit that was not only Starts. Its callers are those that
// it released and those already queued. Without a wait, the two would form groups that take turns.
type committedGroup struct {
	callers  int
	duration time.Duration
}

// wait is zero after a fast commit, because callers with work of their own seldom return in time.
func (g committedGroup) wait() time.Duration {
	if g.duration < time.Millisecond {
		return 0
	}
	return min(g.duration/8, time.Millisecond)
}

func (g *commandGroup) onlyStarts() bool {
	for index := range g.count {
		if g.commands[index].slot.kind != startCommand {
			return false
		}
	}
	return true
}

// collectGroupLocked holds references to admitted storage. It neither copies
// public batches nor releases reservations while callers can abandon results.
func (q *Queue) collectGroupLocked(
	ctx context.Context,
	pool *admissionPool,
	first *command,
) commandGroup {
	started := time.Now()
	limits := q.config.Runtime.Group
	group := commandGroup{commands: make([]groupedCommand, limits.Commands)}
	defer func() {
		q.snapshot.CurrentGroup = GroupStats{Commands: Count(group.count), Operations: group.operations,
			Encoded: group.encoded, CollectionDelay: time.Since(started)}
	}()
	operations, encoded := first.work()
	group.commands[0] = groupedCommand{pool: pool, slot: first}
	group.count, group.operations, group.encoded = 1, operations, encoded
	delay, expected := limits.MaxDelay, int(limits.Commands)
	if delay == 0 {
		delay, expected = q.lastGroup.wait(), q.lastGroup.callers
	}
	delay = max(delay, 0)
	if first.kind == startCommand {
		delay = 0
	}
	var expired <-chan time.Time
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		expired = timer.C
	}
	last := first.sequence
	for group.count < int(limits.Commands) {
		full := group.operations >= limits.Operations || group.encoded >= limits.Encoded
		if full || q.aborting {
			break
		}
		pool, next := q.nextAfterLocked(last)
		if next != nil {
			if !next.mutation() {
				break
			}
			operations, encoded := next.work()
			if operations > limits.Operations-group.operations || encoded > limits.Encoded-group.encoded {
				break
			}
			group.commands[group.count] = groupedCommand{pool: pool, slot: next}
			group.count++
			group.operations += operations
			group.encoded += encoded
			last = next.sequence
			continue
		}
		if delay == 0 || group.count >= expected || q.closing {
			break
		}
		room := q.wakeForRoomLocked()
		now := time.Now()
		if now.Sub(started) < delay && q.rateLoadsLocked(now) {
			// A long wait would otherwise keep limited records from starting in time.
			q.dispatchLocked(ctx)
			continue
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-expired:
			delay = 0
		case <-changed:
		case <-timerAt(room):
		}
		q.mu.Lock()
	}
	return group
}

func (q *Queue) applyCommand(
	ctx context.Context,
	slot *command,
	metadata storeMetadata,
	nearLimit bool,
) (storeMetadata, error) {
	storage := q.opened.storage
	if slot.submit {
		now := time.Now()
		plan, err := q.validateStoredSubmit(
			ctx,
			slot.entries,
			slot.keys,
			slot.limits,
			now,
			metadata,
		)
		if err != nil {
			return storeMetadata{}, err
		}
		insert := func() error {
			if err := storage.insertProducers(ctx, plan.producers); err != nil {
				return err
			}
			return storage.insertFresh(ctx, slot, plan.roles, now, plan.metadata)
		}
		slot.records = uint64(plan.metadata.counts.Receipts - metadata.counts.Receipts)
		if nearLimit && slot.records > 0 {
			filled := filledPages(slot.entries, plan.roles)
			err = storage.insertNew(ctx, plan.metadata, filled, insert)
		} else {
			err = insert()
		}
		if err != nil {
			return storeMetadata{}, err
		}
		slot.dueAt = earliestDue(slot.entries, plan.roles, now)
		slot.readyLanes, slot.limitedLanes = readyLanes(slot, plan.roles, now)
		if len(plan.found.existing)+len(plan.found.skipped) > 0 {
			*slot.found = plan.found
		}
		return plan.metadata, nil
	}
	switch slot.kind {
	case retireCommand:
		return q.applyRetirement(ctx, slot.retirement, metadata, nearLimit)
	case startCommand:
		return metadata, q.applyStart(ctx, slot.deliveries)
	case failCommand:
		return q.applyFail(ctx, slot, metadata, nearLimit)
	case snoozeCommand:
		return q.applySnooze(ctx, slot, metadata)
	case retryNowCommand:
		return q.applyRetryNow(ctx, slot, metadata)
	case dropCommand:
		return q.applyDrop(ctx, slot, metadata)
	case ackCommand:
		counts, work, err := q.validateAck(ctx, slot.tokens, metadata.counts)
		if err != nil {
			return storeMetadata{}, err
		}
		metadata.counts = counts
		metadata, err = q.applyAck(ctx, slot, work, metadata)
		if err != nil {
			return storeMetadata{}, errors.Join(ErrStorage, err)
		}
		return metadata, nil
	default:
		return storeMetadata{}, fmt.Errorf("command kind %d writes nothing: %w", slot.kind, ErrStorage)
	}
}

func (g *commandGroup) fail(attempted int, result CommitResult, err error) {
	for index := range g.count {
		command := &g.commands[index]
		// An expected validation rejection remains authoritative even if the
		// transaction containing other commands later fails.
		if command.err == nil || errors.Is(command.err, ErrStorage) {
			command.result, command.err = result, err
			if index >= attempted {
				command.result = CommitResult{Decision: NotApplied}
			}
		}
	}
}

func (q *Queue) clearAttemptLocked(token Token) {
	id, _ := decodeID(token.bytes[24:48])
	if index := q.currentClaimLocked(id, token); index >= 0 {
		q.clearClaimLocked(index)
	}
}

func (q *Queue) executeGroup(ctx context.Context, group *commandGroup) error {
	if err := q.beforeWrite(ctx); err != nil {
		refusal := err
		if !describeCause(err).Storage {
			q.mu.Lock()
			refusal = errors.Join(ErrStopped, q.terminal)
			q.mu.Unlock()
		}
		group.fail(0, CommitResult{Decision: NotApplied}, refusal)
		return err
	}
	q.mu.Lock()
	closing := q.closing
	use := pageUse{total: q.snapshot.Store.PageCount, free: q.snapshot.Store.FreePages}
	q.mu.Unlock()
	nearLimit := group.nearLimit(use, q.opened.metadata)
	for index := range group.count {
		if observer := group.commands[index].slot.observer; observer != nil {
			observer.BeforeExecute()
		}
	}
	defer q.sampleOrFault(ctx)
	storage := q.opened.storage
	onlyStarts := group.onlyStarts()
	durability := q.config.Durability
	if onlyStarts {
		durability = ProcessCrash
	}
	if err := storage.begin(ctx, durability); err != nil {
		group.fail(0, CommitResult{Decision: NotApplied}, err)
		return err
	}
	metadata := q.opened.metadata
	for index := range group.count {
		command := &group.commands[index]
		// The caller of this Start could no longer resolve its attempts.
		if closing && command.slot.kind == startCommand {
			command.result, command.err = CommitResult{Decision: NotApplied}, ErrStopped
			continue
		}
		next, err := q.applyCommand(ctx, command.slot, metadata, nearLimit)
		if errors.Is(err, ErrStorage) {
			result, failure := q.rollbackSubmit(ctx, err)
			group.fail(index+1, result, failure)
			return failure
		}
		if err != nil {
			receiptsHelp := errors.Is(err, ErrCapacity) && !errors.Is(err, errPendingFull)
			if command.slot.submit && receiptsHelp {
				q.hurrySweep()
			}
			command.result, command.err = CommitResult{Decision: NotApplied}, err
			continue
		}
		metadata = next
		if observer, ok := command.slot.observer.(transactionObserver); ok {
			observer.ObserveTransaction("after-mutation")
		}
		command.result = CommitResult{Decision: Applied}
	}
	if !onlyStarts {
		if err := storage.writeSubmitMetadata(ctx, metadata); err != nil {
			result, failure := q.rollbackSubmit(ctx, errors.Join(ErrStorage, err))
			group.fail(group.count, result, failure)
			return failure
		}
	}
	commitStarted := time.Now()
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		err = errors.Join(ErrStorage, err)
		group.fail(group.count, CommitResult{Decision: Unknown}, err)
		return err
	}
	group.observeTransaction("after-commit")
	q.opened.metadata = metadata
	q.mu.Lock()
	q.cacheCountsLocked()
	q.addCounterLocked(&q.snapshot.Outcomes.Commits, 1)
	duration := time.Since(commitStarted)
	q.addLatencyLocked(&q.snapshot.CommitLatency, duration)
	if !onlyStarts {
		q.lastGroup = committedGroup{callers: q.callersLocked(), duration: duration}
	}
	for index := range group.count {
		command := &group.commands[index]
		if command.err != nil {
			continue
		}
		if command.slot.found != nil {
			skipped := uint64(len(command.slot.found.skipped))
			q.addCounterLocked(&q.snapshot.Outcomes.Skipped, skipped)
		}
		if command.slot.submit {
			q.addCounterLocked(&q.snapshot.Outcomes.Accepted, command.slot.records)
		}
		q.expectDueLocked(command.slot.dueAt)
		for each, ready := range command.slot.readyLanes {
			if ready {
				q.wakeLane(0, lane(each))
			}
		}
		for _, ready := range command.slot.limitedLanes {
			q.wakeLane(ready.limit, ready.lane)
		}
		switch command.slot.kind {
		case ackCommand:
			q.addCounterLocked(&q.snapshot.Outcomes.Acks, command.slot.records)
			for _, token := range command.slot.tokens {
				q.clearAttemptLocked(token)
			}
		case snoozeCommand:
			q.clearAttemptLocked(command.slot.token)
			if command.slot.snooze.canceled {
				q.addCounterLocked(&q.snapshot.Outcomes.Canceled, 1)
			}
		case failCommand:
			q.clearAttemptLocked(command.slot.token)
			result := command.slot.failure.result
			q.expectDueLocked(result.RetryAt)
			q.expectDeadLocked(command.slot.failure.deadAt)
			q.addCounterLocked(&q.snapshot.Outcomes.Failures, 1)
			if result.Dead {
				q.addCounterLocked(&q.snapshot.Outcomes.Dead, 1)
			}
			if result.Canceled {
				q.addCounterLocked(&q.snapshot.Outcomes.Canceled, 1)
			}
		case retryNowCommand:
			if command.slot.order != nil {
				q.wakeLane(command.slot.limit, laneOf(command.slot.priority)).
					addReady(command.slot.order)
			}
		case dropCommand:
			if command.slot.order != nil {
				group := q.groupOf(command.slot.limit)
				group.lanes[laneOf(command.slot.priority)].removeReady(command.slot.order)
			}
			q.addCounterLocked(&q.snapshot.Outcomes.Dropped, command.slot.records)
			q.markCanceledLocked(command.slot)
		}
		q.publishPromotionsLocked(command.slot.promoted)
	}
	q.mu.Unlock()
	return nil
}
