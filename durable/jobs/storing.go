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

// runStorer stores the runs of all schedules during one call of Run, in one goroutine.
type runStorer struct {
	queue *Queue
	// plans belongs to the storing goroutine, and has the hash of the name as its key.
	plans map[uint64]*namePlan
	// wake has a value after a run started or a schedule restarted.
	wake chan struct{}

	mu sync.Mutex
	// startedRuns has the runs that Dispatch got since the storing goroutine last took them.
	startedRuns []durable.ID
	// restarted has the names whose schedules restarted since then.
	restarted map[*nameState]struct{}
}

// namePlan is the plan for a name. It stays after a removal, because its runs still wait.
type namePlan struct {
	state *nameState
	plan  plan
	// followed is the schedule that the plan follows, or nil after a removal.
	followed *schedule
	// lookAt has the monotonic clock, so a change of the wall clock does not move it.
	lookAt time.Time
	// quietUntil is the earliest moment for a look after a problem was reported, unless a run starts.
	quietUntil time.Time
}

// lookFrom plans the next look. A callback can change the schedule after each problem, so the pause
// after a problem also holds for a change.
func (p *namePlan) lookFrom(at time.Time) {
	if at.Before(p.quietUntil) {
		at = p.quietUntil
	}
	p.lookAt = at
}

func (q *Queue) runWithSchedules(ctx context.Context) error {
	if q.hasSchedules() {
		// After the end of ctx, worker.Run says how the queue is.
		if err := q.checkPeriodicStore(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}
	if q.onScheduleProblem == nil {
		return worker.Run(ctx, q.durable, q.worker)
	}

	storer := q.restartSchedulesAndBeginStoring()
	defer q.endStoring()
	storingCtx, stop := context.WithCancel(ctx)
	defer stop()
	var goroutine sync.WaitGroup
	goroutine.Go(func() { storer.run(storingCtx) })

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
	q.periodicStoreChecked.Store(true)
	return nil
}

func (q *Queue) restartSchedulesAndBeginStoring() *runStorer {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := wallClock()
	q.storer = &runStorer{
		queue:     q,
		plans:     make(map[uint64]*namePlan),
		wake:      make(chan struct{}, 1),
		restarted: make(map[*nameState]struct{}),
	}

	for _, state := range q.nameStates {
		state.latest = time.Time{}
		if state.present == nil {
			continue
		}
		restarted := *state.present
		restarted.beginEpoch(now)
		state.present = &restarted
		q.storer.restarted[state] = struct{}{}
	}
	return q.storer
}

func (q *Queue) endStoring() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.storer = nil
}

// noteStart is called from the goroutines of the workers.
func (s *runStorer) noteStart(id durable.ID) {
	s.mu.Lock()
	s.startedRuns = append(s.startedRuns, id)
	s.mu.Unlock()
	s.wakeUp()
}

func (s *runStorer) noteRestart(state *nameState) {
	s.mu.Lock()
	s.restarted[state] = struct{}{}
	s.mu.Unlock()
	s.wakeUp()
}

func (s *runStorer) wakeUp() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *runStorer) takeStartsAndRestarts() (
	startedRuns []durable.ID,
	restarted map[*nameState]struct{},
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	startedRuns = s.startedRuns
	restarted = s.restarted
	s.startedRuns = nil
	s.restarted = make(map[*nameState]struct{})
	return startedRuns, restarted
}

// run ends with ctx, or once the queue accepts no more records.
func (s *runStorer) run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-timer.C:
		}

		s.applyStartsAndRestarts()
		for _, each := range s.plans {
			if time.Until(each.lookAt) > 0 {
				continue
			}
			if s.mustStop(ctx) {
				return
			}
			wait := s.look(ctx, each)
			each.lookFrom(time.Now().Add(wait))
		}

		if len(s.plans) > 0 {
			timer.Reset(s.untilNextLook())
		}
	}
}

func (s *runStorer) mustStop(ctx context.Context) bool {
	return ctx.Err() != nil || s.queue.durable.Snapshot().AdmissionStopped
}

// applyStartsAndRestarts lets run look at once at each schedule that has one.
func (s *runStorer) applyStartsAndRestarts() {
	startedRuns, restarted := s.takeStartsAndRestarts()
	for state := range restarted {
		hash := hashName(state.name)
		if s.plans[hash] == nil {
			s.plans[hash] = &namePlan{state: state}
		}
		s.plans[hash].lookFrom(time.Time{})
	}

	// The starts come second, because they also end the pause after a problem.
	for _, id := range startedRuns {
		hash, at, _ := splitPeriodicID(id)
		if each := s.plans[hash]; each != nil {
			each.plan.removeWaiting(at)
			each.lookAt = time.Time{}
		}
	}
}

func (s *runStorer) untilNextLook() time.Duration {
	wait := lookInterval
	for _, each := range s.plans {
		wait = min(wait, time.Until(each.lookAt))
	}
	return wait
}

// updatePlan reports whether there is a schedule. After a removal, only the waiting runs stay.
func (s *runStorer) updatePlan(each *namePlan) bool {
	present := s.queue.presentSchedule(each.state)
	if present == nil {
		each.followed = nil
		each.plan.restartWith(nil, time.Time{})
		return false
	}

	switch {
	case !inSameEpoch(each.followed, present):
		each.plan.restartWith(present.rule, present.epoch.beganAt)
	case each.followed != present:
		each.plan.replaceRule(present.rule, wallClock())
	}
	each.followed = present
	return true
}

// look does what the plan of a schedule wants now, and returns how long to wait. The schedule can
// change during each step.
func (s *runStorer) look(ctx context.Context, each *namePlan) time.Duration {
	if !s.updatePlan(each) {
		return lookInterval
	}
	s.removeEnded(ctx, each)

	for range mostSteps {
		if !s.updatePlan(each) {
			return lookInterval
		}

		next := each.plan.nextDecision(wallClock())
		if next.problem != nil {
			s.report(ctx, each, next.at, next.problem)
			return firstPause
		}
		if next.storeAt.IsZero() {
			return next.wait
		}

		isNew, err := s.store(ctx, each.followed, next.storeAt)
		if err != nil {
			each.plan.addFailure(next.storeAt, wallClock())
			s.report(ctx, each, next.storeAt, err)
			return firstPause
		}
		each.plan.addStored(next.storeAt, isNew, wallClock())
	}
	return firstPause
}

// report leaves out what the end of Run causes.
func (s *runStorer) report(ctx context.Context, each *namePlan, at time.Time, err error) {
	if s.mustStop(ctx) {
		return
	}
	s.queue.onScheduleProblem(ctx, each.followed.problem(at, err))
	each.quietUntil = time.Now().Add(firstPause)
}

// store submits the run of a time. isNew is false if the queue had it already. ErrConflict also
// says that, for one from a release with other Args or another kind.
func (s *runStorer) store(
	ctx context.Context,
	schedule *schedule,
	at time.Time,
) (isNew bool, err error) {
	entry := schedule.entry
	entry.ID = PeriodicID(schedule.name, at)
	entry.RunAt = at
	result, err := s.queue.submitEntries(ctx, []durable.Entry{entry})
	if errors.Is(err, durable.ErrConflict) {
		return false, nil
	}
	return len(result.Existing) == 0, err
}

// removeEnded looks up the oldest overdue run, because it can end without a start, such as by a
// Drop. The others do not matter before, and there can be more of them than a lookup takes.
func (s *runStorer) removeEnded(ctx context.Context, each *namePlan) {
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
		each.plan.removeWaiting(oldest.at)
	}
}
