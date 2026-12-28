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
	// planned belongs to the storing goroutine, except what the mutex of the queue guards.
	planned []*planned
	// wake has a value after a run started.
	wake chan struct{}

	mu sync.Mutex
	// started has the runs that Dispatch got since the storing goroutine last took them.
	started []durable.ID
}

type planned struct {
	*schedule
	plan plan
	// lookAt has the monotonic clock, so a change of the wall clock does not move it.
	lookAt time.Time
}

func (q *Queue) runWithSchedules(ctx context.Context) error {
	scheduled := q.hasSchedules()
	if scheduled {
		// After the end of ctx, worker.Run says how the queue is.
		if err := q.checkPeriodicStore(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}

	storing := q.beginStoring()
	defer q.endStoring()
	storingCtx, stop := context.WithCancel(ctx)
	defer stop()
	var goroutine sync.WaitGroup
	if scheduled {
		goroutine.Go(func() { storing.run(storingCtx) })
	}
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
	return checkRetirement(ctx, q.durable, periodicProducer)
}

func (q *Queue) beginStoring() *storing {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := wallClock()
	added := &storing{queue: q, wake: make(chan struct{}, 1)}
	for _, state := range q.names {
		state.latest = time.Time{}
		if state.present == nil {
			continue
		}
		restarted := *state.present
		restarted.restart(now)
		state.present = &restarted
		added.planned = append(
			added.planned, &planned{schedule: &restarted, plan: plan{times: restarted.times}},
		)
	}
	if len(added.planned) > 0 {
		q.storing = added
	}
	return added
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
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *storing) takeStarted() []durable.ID {
	s.mu.Lock()
	defer s.mu.Unlock()
	started := s.started
	s.started = nil
	return started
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
		s.applyStarted()
		for _, each := range s.planned {
			if time.Until(each.lookAt) > 0 {
				continue
			}
			if s.ended(ctx) {
				return
			}
			wait := s.look(ctx, each)
			each.lookAt = time.Now().Add(wait)
		}
		timer.Reset(s.untilNextLook())
	}
}

func (s *storing) ended(ctx context.Context) bool {
	return ctx.Err() != nil || s.queue.durable.Snapshot().AdmissionStopped
}

// applyStarted passes the starts to the plans, and lets it look at those schedules at once.
func (s *storing) applyStarted() {
	for _, id := range s.takeStarted() {
		hash, at, _ := splitPeriodicID(id)
		for _, each := range s.planned {
			if each.hash == hash {
				each.plan.remove(at)
				each.lookAt = time.Time{}
			}
		}
	}
}

func (s *storing) untilNextLook() time.Duration {
	wait := longestLook
	for _, each := range s.planned {
		wait = min(wait, time.Until(each.lookAt))
	}
	return wait
}

// look does what the plan of a schedule wants now, and returns how long to wait.
func (s *storing) look(ctx context.Context, each *planned) time.Duration {
	s.removeEnded(ctx, each)
	for range mostSteps {
		next := each.plan.look(wallClock())
		if next.problem != nil {
			s.report(ctx, each.problem(next.at, next.problem))
			continue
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
		s.report(ctx, each.problem(next.store, err))
	}
	return firstPause
}

// report leaves out what the end of Run causes.
func (s *storing) report(ctx context.Context, problem ScheduleProblem) {
	if !s.ended(ctx) {
		s.queue.onProblem(ctx, problem)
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

// removeEnded looks up the overdue runs, because one can end without a start, such as by a Drop.
func (s *storing) removeEnded(ctx context.Context, each *planned) {
	overdue := each.plan.overdue(wallClock())
	if len(overdue) == 0 {
		return
	}
	ids := make([]durable.ID, len(overdue))
	for index, at := range overdue {
		ids[index] = PeriodicID(each.name, at)
	}
	statuses, err := s.queue.durable.Lookup(ctx, ids)
	if err != nil {
		s.report(ctx, each.problem(overdue[0], err))
		return
	}
	for index, status := range statuses {
		if status.Kind != durable.StatusPending {
			each.plan.remove(overdue[index])
		}
	}
}
