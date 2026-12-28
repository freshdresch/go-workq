package durable

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

type admissionPool struct {
	slots    []command
	budget   CommandBudget
	retained Bytes
	waiting  list.List
}

// admissionWaiter is a caller in line for a slot. Once ready closes, slot is its slot, or nil if
// the queue stopped admitting it.
type admissionWaiter struct {
	charge Bytes
	submit bool
	slot   *command
	ready  chan struct{}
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
	readCommand
)

type command struct {
	used      bool
	handed    bool
	finished  bool
	abandoned bool
	// readyLanes marks the lanes in which a submission stored a ready record without a limit.
	readyLanes [laneCount]bool
	// priority and limit are those of the record in order.
	priority   Priority
	limit      limitNumber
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
	// read is what a readCommand runs on the coordinator. It keeps its results where the caller finds
	// them after a success.
	read func(context.Context) error
	// cancel is nil for a Drop.
	cancel *cancelRequest
	// released is what Release returns.
	released *ReleaseResult
	// id is the record that RetryNow, Drop, or Cancel changes.
	id ID
	// order is the acceptance order of a record that RetryNow made ready, or that Drop or Cancel ended
	// while it was ready and not loaded, or nil.
	order      []byte
	retirement ID
	entries    []Entry
	// keys holds the hash of each entry's SerialKey.
	keys []serialKey
	// limits holds the limit of each entry. It is nil if none has one.
	limits []limitNumber
	// limitedLanes are the lanes of limits in which a submission stored a ready record.
	limitedLanes []limitLane
	// found is where the coordinator leaves what a submission did not store. The caller reads it only
	// after a success.
	found *foundWork
	// records counts those that a submission stored anew, an Ack finished, or a Drop or Cancel ended.
	records uint64
	// promoted is what the coordinator publishes after the commit that ended a record.
	promoted promotions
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
	noDelivery     chan struct{}
	deliveryDirty  bool
	deliveryClosed bool
	claims         []claim
	// loaded holds the claims that Receive can take, in one line for each lane.
	loaded           [laneCount]loadedLine
	receiveTurns     laneTurns
	deliveryRetained Bytes
	lastAttempt      uint64
	// unlimited holds the records without a limit. limited has one group for each limit, and numbered
	// finds it by its number.
	unlimited deliveryGroup
	limited   []*deliveryGroup
	numbered  [maxStoredLimits + 1]*deliveryGroup
	// Only the coordinator uses loadTurns and lastServed, the place of the group that last loaded a
	// record in the turn of each priority.
	loadTurns  laneTurns
	lastServed [laneCount]int
	// pausedLane is the most urgent lane that could load at the last choice, or the low lane, which
	// can unload nothing.
	pausedLane lane
	// waitsForMemory means that the last dispatch paused because its next record did not fit in the
	// free memory. Only the coordinator uses it.
	waitsForMemory bool
	// receivers counts the Receive calls that wait.
	receivers int
	// blockedStarts counts the Receive calls that wait for room for their Start.
	blockedStarts int
	// nextDue is when the first scheduled record is due, or earlier if that record is no longer
	// scheduled. It is zero without one. Only Open and the coordinator change it, with mu held.
	nextDue time.Time
	// oldestDead is when the longest-dead record died, or earlier if that record is no longer
	// dead. It is zero only without a dead record. Only Open and the coordinator change it, with mu
	// held.
	oldestDead time.Time
	sweep      receiptSweep
	// backlogStale is set by each dispatch until BacklogSince is current. Only the coordinator
	// uses it and nextBacklogRead.
	backlogStale    bool
	nextBacklogRead time.Time
	deliverable     Count
	// Only the coordinator uses lastGroup.
	lastGroup        committedGroup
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
	cause := context.Cause(ctx)
	if errors.Is(cause, ctx.Err()) {
		return cause // A joined error would say the same twice.
	}
	return errors.Join(ctx.Err(), cause)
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

// reserve returns an unused slot. Callers that find none wait in line, and admitLocked gives each
// freed slot to the first of them, so that a commit does not wake all of them.
func (q *Queue) reserve(
	ctx context.Context,
	pool *admissionPool,
	charge Bytes,
	submit bool,
) (*command, error) {
	if ctx == nil {
		return nil, errNilContext
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.refusalLocked(ctx, submit); err != nil {
		return nil, err
	}
	if charge > pool.budget.Retained {
		return nil, fmt.Errorf(
			"the call needs %d bytes, above the Retained of %d of its budget: %w",
			charge, pool.budget.Retained, ErrInvalidInput,
		)
	}
	if pool.waiting.Len() == 0 {
		if slot := q.takeLocked(pool, charge, submit); slot != nil {
			q.cacheStateLocked()
			return slot, nil
		}
	}

	waiter := &admissionWaiter{charge: charge, submit: submit, ready: make(chan struct{})}
	place := pool.waiting.PushBack(waiter)
	q.cacheStateLocked()
	q.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-waiter.ready:
	}
	q.mu.Lock()

	err := q.refusalLocked(ctx, submit)
	if err == nil {
		return waiter.slot, nil
	}
	if waiter.slot != nil {
		q.clearLocked(pool, waiter.slot)
		return nil, err
	}
	pool.waiting.Remove(place)
	q.admitLocked(pool)
	q.cacheStateLocked()
	return nil, err
}

func (q *Queue) refusalLocked(ctx context.Context, submit bool) error {
	if err := cancellation(ctx); err != nil {
		return err
	}
	return q.gateLocked(submit)
}

// admitLocked gives free slots to the first callers in line.
func (q *Queue) admitLocked(pool *admissionPool) {
	for front := pool.waiting.Front(); front != nil; front = pool.waiting.Front() {
		waiter := front.Value.(*admissionWaiter)
		slot := q.takeLocked(pool, waiter.charge, waiter.submit)
		if slot == nil {
			break
		}
		waiter.slot = slot
		pool.waiting.Remove(front)
		close(waiter.ready)
	}
}

// refuseWaitersLocked wakes the callers in line whom the queue no longer admits. As they leave,
// they let in the callers behind them.
func (q *Queue) refuseWaitersLocked() {
	for _, pool := range []*admissionPool{&q.ordinary, &q.progress} {
		var next *list.Element
		for place := pool.waiting.Front(); place != nil; place = next {
			next = place.Next()
			waiter := place.Value.(*admissionWaiter)
			if q.gateLocked(waiter.submit) != nil {
				pool.waiting.Remove(place)
				close(waiter.ready)
			}
		}
	}
}

func (p *admissionPool) unused() int {
	unused := 0
	for index := range p.slots {
		if !p.slots[index].used {
			unused++
		}
	}
	return unused
}

// takeLocked reserves a free slot, or returns nil. It leaves room for the Start of a Receive that
// waits for it, because a long line of Acks would otherwise hold up the next deliveries.
func (q *Queue) takeLocked(pool *admissionPool, charge Bytes, submit bool) *command {
	slot := pool.freeSlot(charge)
	if slot == nil {
		return nil
	}
	if pool == &q.progress && q.blockedStarts > 0 {
		spare := pool.budget.Retained - pool.retained - charge
		if spare < fixedCharge || pool.unused() < 2 {
			return nil
		}
	}
	*slot = command{used: true, charge: charge, submit: submit}
	pool.retained += charge
	return slot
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
	q.admitLocked(pool)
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
			if slot.reportsDecision() {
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
