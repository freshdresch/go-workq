package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

const (
	leastPeriodicProducers = 3
	leastPeriodicReceipts  = time.Hour
	// mostSteps is more than a schedule needs at one moment, so only a rule that breaks its contract
	// reaches it.
	mostSteps = 5
)

// storing stores the runs of all schedules during one call of Run, in one goroutine.
type storing struct {
	queue *Queue
	// planned belongs to the storing goroutine, and has the hash of the name as its key.
	planned map[uint64]*planned
	// wake has a value after a run started or a schedule changed.
	wake chan struct{}

	mu sync.Mutex
	// started has the runs that Dispatch got since the storing goroutine last took them.
	started []durable.ID
	// changed has the names whose schedules started since then.
	changed map[*nameState]struct{}
}

// planned is the plan for a name. It stays after a removal, because its runs still wait.
type planned struct {
	state *nameState
	// schedule is the one that the plan follows.
	schedule *schedule
	plan     plan
	// lookAt has the monotonic clock, so a change of the wall clock does not move it.
	lookAt time.Time
	// quietUntil is the earliest moment for a look after a problem was reported.
	quietUntil time.Time
}

// lookFrom plans the next look. A callback can change the schedule after each problem, so the pause
// after a problem also holds for a change.
func (p *planned) lookFrom(at time.Time) {
	if at.Before(p.quietUntil) {
		at = p.quietUntil
	}
	p.lookAt = at
}

func (q *Queue) runWithSchedules(ctx context.Context) error {
	scheduled := q.hasSchedules()
	if scheduled {
		// After the end of ctx, worker.Run says how the queue is.
		if err := q.checkPeriodicStore(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}

	if q.onProblem == nil {
		return worker.Run(ctx, q.durable, q.worker)
	}

	storing := q.beginStoring()
	defer q.endStoring()
	storingCtx, stop := context.WithCancel(ctx)
	defer stop()
	var goroutine sync.WaitGroup
	goroutine.Go(func() { storing.run(storingCtx) })
	err := worker.Run(ctx, q.durable, q.worker)
	stop()
	goroutine.Wait()
	return err
}

// checkPeriodicStore refuses a store on which the runs of schedules would fail sooner or later.
func (q *Queue) checkPeriodicStore(ctx context.Context) error {
	info := q.durable.Snapshot().Store
	if info.Policy.MaxProducers < leastPeriodicProducers {
		return fmt.Errorf(
			"MaxProducers of %d, but jobs with schedules need %d: %w",
			info.Policy.MaxProducers, leastPeriodicProducers, durable.ErrInvalidInput,
		)
	}
	if info.ReceiptRetention < leastPeriodicReceipts {
		return fmt.Errorf(
			"ReceiptRetention of %v, but schedules need %v: %w",
			info.ReceiptRetention, leastPeriodicReceipts, durable.ErrInvalidInput,
		)
	}
	if err := checkRetirement(ctx, q.durable, periodicProducer); err != nil {
		return err
	}
	q.storeChecked.Store(true)
	return nil
}

func (q *Queue) beginStoring() *storing {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := wallClock()
	q.storing = &storing{
		queue: q, planned: make(map[uint64]*planned), wake: make(chan struct{}, 1),
		changed: make(map[*nameState]struct{}),
	}
	for _, state := range q.names {
		state.latest = time.Time{}
		if state.present == nil {
			continue
		}
		restarted := *state.present
		restarted.setStart(now)
		state.present = &restarted
		q.storing.changed[state] = struct{}{}
	}
	return q.storing
}

func (q *Queue) endStoring() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.storing = nil
}

// noteStart is called from the goroutines of the workers.
func (s *storing) noteStart(id durable.ID) {
	s.mu.Lock()
	s.started = append(s.started, id)
	s.mu.Unlock()
	s.wakeUp()
}

func (s *storing) noteChange(state *nameState) {
	s.mu.Lock()
	s.changed[state] = struct{}{}
	s.mu.Unlock()
	s.wakeUp()
}

func (s *storing) wakeUp() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *storing) takeStartsAndChanges() (
	started []durable.ID,
	changed map[*nameState]struct{},
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	started = s.started
	changed = s.changed
	s.started = nil
	s.changed = make(map[*nameState]struct{})
	return started, changed
}

// run ends with ctx, or once the queue accepts no more records.
func (s *storing) run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-timer.C:
		}
		s.applyStartsAndChanges()
		for _, each := range s.planned {
			if time.Until(each.lookAt) > 0 {
				continue
			}
			if s.ended(ctx) {
				return
			}
			wait := s.look(ctx, each)
			each.lookFrom(time.Now().Add(wait))
		}
		if len(s.planned) > 0 {
			timer.Reset(s.untilNextLook())
		}
	}
}

func (s *storing) ended(ctx context.Context) bool {
	return ctx.Err() != nil || s.queue.durable.Snapshot().AdmissionStopped
}

// applyStartsAndChanges lets run look at once at each schedule that has one.
func (s *storing) applyStartsAndChanges() {
	started, changed := s.takeStartsAndChanges()
	for _, id := range started {
		hash, at, _ := splitPeriodicID(id)
		if each := s.planned[hash]; each != nil {
			each.plan.remove(at)
			each.lookFrom(time.Time{})
		}
	}
	for state := range changed {
		hash := hashName(state.name)
		if s.planned[hash] == nil {
			s.planned[hash] = &planned{state: state}
		}
		s.planned[hash].lookFrom(time.Time{})
	}
}

func (s *storing) untilNextLook() time.Duration {
	wait := longestLook
	for _, each := range s.planned {
		wait = min(wait, time.Until(each.lookAt))
	}
	return wait
}

// updatePlan reports whether there is a schedule. After a removal, only the waiting runs stay.
func (s *storing) updatePlan(each *planned) bool {
	present := s.queue.presentSchedule(each.state)
	if present == nil {
		each.schedule = nil
		each.plan.restartWith(nil, time.Time{})
		return false
	}
	switch {
	case present.restartedSince(each.schedule):
		each.plan.restartWith(present.times, present.start.at)
	case each.schedule != present:
		each.plan.replaceRule(present.times, wallClock())
	}
	each.schedule = present
	return true
}

// look does what the plan of a schedule wants now, and returns how long to wait. The schedule can
// change during each step.
func (s *storing) look(ctx context.Context, each *planned) time.Duration {
	if !s.updatePlan(each) {
		return longestLook
	}
	s.removeEnded(ctx, each)
	for range mostSteps {
		if !s.updatePlan(each) {
			return longestLook
		}
		next := each.plan.look(wallClock())
		if next.problem != nil {
			s.report(ctx, each, next.at, next.problem)
			return firstPause
		}
		if next.store.IsZero() {
			return next.wait
		}
		anew, err := s.store(ctx, each.schedule, next.store)
		if err == nil {
			each.plan.addStored(next.store, anew, wallClock())
			continue
		}
		each.plan.addFailure(next.store, wallClock())
		s.report(ctx, each, next.store, err)
		return firstPause
	}
	return firstPause
}

// report leaves out what the end of Run causes.
func (s *storing) report(ctx context.Context, each *planned, at time.Time, err error) {
	if !s.ended(ctx) {
		s.queue.onProblem(ctx, each.schedule.problem(at, err))
		each.quietUntil = time.Now().Add(firstPause)
	}
}

// store submits the run of a time. anew is false if the queue had it already. ErrConflict also says
// that, for one from a release with other Args or another kind.
func (s *storing) store(
	ctx context.Context,
	schedule *schedule,
	at time.Time,
) (anew bool, err error) {
	entry := schedule.entry
	entry.ID, entry.RunAt = PeriodicID(schedule.name, at), at
	result, err := s.queue.submit(ctx, []durable.Entry{entry})
	if errors.Is(err, durable.ErrConflict) {
		return false, nil
	}
	return len(result.Existing) == 0, err
}

// removeEnded looks up the oldest overdue run, because it can end without a start, such as by a
// Drop. The others do not matter before, and there can be more of them than a lookup takes.
func (s *storing) removeEnded(ctx context.Context, each *planned) {
	for {
		oldest := each.plan.oldestOverdue(wallClock())
		if oldest == nil {
			return
		}
		id := PeriodicID(each.state.name, oldest.at)
		statuses, err := s.queue.durable.Lookup(ctx, []durable.ID{id})
		if err != nil {
			s.report(ctx, each, oldest.at, err)
			return
		}
		if statuses[0].Kind == durable.StatusPending {
			return
		}
		each.plan.remove(oldest.at)
	}
}
