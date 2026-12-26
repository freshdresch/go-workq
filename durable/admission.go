package durable

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/workq"
)

type admissionPool struct {
	slots    []command
	budget   CommandBudget
	retained Bytes
	waiters  uint64
}

type commandObserver interface {
	BeforeExecute()
}

type commandKind uint8

const (
	lookupCommand commandKind = iota
	ackCommand
	releaseCommand
	retireCommand
	startCommand
	failCommand
	retryNowCommand
	dropCommand
	snoozeCommand
	readFailuresCommand
)

type command struct {
	used       bool
	handed     bool
	finished   bool
	abandoned  bool
	sequence   uint64
	charge     Bytes
	handedAt   time.Time
	submit     bool
	kind       commandKind
	tokens     []Token
	token      Token
	deliveries []Delivery
	failure    *failure
	snooze     *snooze
	read       *failureRead
	// id is the record that RetryNow or Drop changes.
	id ID
	// order is the acceptance order of a record that RetryNow made ready or that Drop ended while
	// it was ready and not loaded, or nil.
	order      []byte
	retirement ID
	entries    []Entry
	// dueAt is the earliest due time of the records that a submission or Snooze scheduled, or zero.
	dueAt    time.Time
	ids      []ID
	result   CommitResult
	statuses []Status
	err      error
	// A private per-call gate lets tests stop execution after ownership transferred.
	observer commandObserver
}

// Queue owns a validated store and one coordinator. It is safe for concurrent use.
// Its zero value is invalid. Call Close or Abort and Wait to release ownership.
type Queue struct {
	snapshot         Snapshot
	maintenance      bool
	faulted          bool
	exhausted        bool
	walObserver      walObserver
	opened           *validatedStore
	config           Config
	mu               sync.Mutex
	ordinary         admissionPool
	progress         admissionPool
	changed          chan struct{}
	stopping         chan struct{}
	done             chan struct{}
	lastSequence     uint64
	admissionStopped bool
	closing          bool
	aborting         bool
	terminal         error
	deliveryStopped  bool
	// noDelivery closes when deliveryStopped becomes true.
	noDelivery       chan struct{}
	deliveryDirty    bool
	deliveryClosed   bool
	claims           []claim
	deliveryQueue    *workq.Queue[int]
	deliveryRetained Bytes
	lastAttempt      uint64
	scan             deliveryScan
	// nextDue is when the first scheduled record is due, or earlier if that record is no longer
	// scheduled. It is zero without one. Only Open and the coordinator change it, with mu held.
	nextDue time.Time
	// oldestDead is when the longest-dead record died, or earlier if that record is no longer
	// dead. It is zero only without a dead record. Only the coordinator uses it.
	oldestDead time.Time
	sweep      receiptSweep
	// backlogStale is set by each dispatch until BacklogSince is current. Only the coordinator
	// uses it and nextBacklogRead.
	backlogStale    bool
	nextBacklogRead time.Time
	deliverable     Count
	// Only the coordinator uses lastGroup.
	lastGroup        committedGroup
	receiveSlot      [1]int
	deliveryObserver deliveryReadObserver
}

func (q *Queue) signalLocked() {
	q.cacheStateLocked()
	close(q.changed)
	q.changed = make(chan struct{})
}

func cancellation(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	return errors.Join(ctx.Err(), context.Cause(ctx))
}

func (q *Queue) gateLocked(submit bool) error {
	if q.closing {
		return errors.Join(ErrStopped, q.terminal)
	}
	if submit && q.admissionStopped {
		return ErrStopped
	}
	return nil
}

func (q *Queue) reserve(
	ctx context.Context,
	pool *admissionPool,
	charge Bytes,
	submit bool,
) (*command, error) {
	if ctx == nil {
		return nil, ErrInvalidInput
	}
	q.mu.Lock()
	waiting := false
	defer func() {
		if waiting {
			pool.waiters--
			q.signalLocked()
		}
		q.mu.Unlock()
	}()
	for {
		if err := cancellation(ctx); err != nil {
			return nil, err
		}
		if err := q.gateLocked(submit); err != nil {
			return nil, err
		}
		if charge > pool.budget.Retained {
			return nil, ErrInvalidInput
		}
		if slot := pool.freeSlot(charge); slot != nil {
			*slot = command{used: true, charge: charge, submit: submit}
			pool.retained += charge
			q.cacheStateLocked()
			return slot, nil
		}
		if !waiting {
			waiting = true
			pool.waiters++
			q.signalLocked()
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		q.mu.Lock()
	}
}

// freeSlot returns nil while the pool has no unused slot or no room for charge.
func (p *admissionPool) freeSlot(charge Bytes) *command {
	if p.retained > p.budget.Retained-charge {
		return nil
	}
	for index := range p.slots {
		if !p.slots[index].used {
			return &p.slots[index]
		}
	}
	return nil
}

// callersLocked counts the callers that wait for a commit.
func (q *Queue) callersLocked() int {
	callers := 0
	for _, pool := range []*admissionPool{&q.ordinary, &q.progress} {
		for index := range pool.slots {
			slot := &pool.slots[index]
			waiting := slot.handed && !slot.finished && !slot.abandoned
			if waiting && slot.mutation() {
				callers++
			}
		}
	}
	return callers
}

func (q *Queue) clearLocked(pool *admissionPool, slot *command) {
	pool.retained -= slot.charge
	*slot = command{}
	q.signalLocked()
}

func (q *Queue) handoff(ctx context.Context, slot *command) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := cancellation(ctx); err != nil {
		return err
	}
	if err := q.gateLocked(slot.submit); err != nil {
		return err
	}
	if q.lastSequence == math.MaxUint64 {
		return ErrExhausted
	}
	q.handoffLocked(slot)
	return nil
}

// run hands off a reserved command and waits for its result.
func (q *Queue) run(
	ctx context.Context,
	pool *admissionPool,
	slot *command,
) (CommitResult, error) {
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(pool, slot)
		q.mu.Unlock()
		return CommitResult{Decision: NotApplied}, err
	}
	result, _, err := q.await(ctx, pool, slot)
	return result, err
}

func (q *Queue) handoffLocked(slot *command) {
	q.lastSequence++
	slot.sequence = q.lastSequence
	slot.handed = true
	slot.handedAt = time.Now()
	q.signalLocked()
}

func (q *Queue) await(
	ctx context.Context,
	pool *admissionPool,
	slot *command,
) (CommitResult, []Status, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for {
		if slot.finished {
			result, statuses, err := slot.result, slot.statuses, slot.err
			q.clearLocked(pool, slot)
			return result, statuses, err
		}
		if err := cancellation(ctx); err != nil {
			slot.abandoned = true
			if slot.mutation() {
				q.addCounterLocked(&q.snapshot.Outcomes.UnknownResponses, 1)
			}
			return CommitResult{Decision: Unknown}, nil, err
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		q.mu.Lock()
	}
}
