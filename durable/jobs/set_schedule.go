package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// SetSchedule adds a schedule, or replaces the one with the same name, also one from
// [Queue.Schedule]. It works from [Open] on, while [Queue.Run] is active and not, and from a
// function of a job or a callback. The queue does not store schedules, so after a restart, the
// program must set them again before Run, or their stored runs finish without a call.
//
// The new Args, kind, function, and LatestOnly apply at once, also to stored runs and to retries.
// The maximum of attempts, the priority, and the limit of a stored run stay as stored. If the next
// two times are those of the old rule, everything else goes on, so a loop can set all rows of a
// table again and again. Otherwise, the schedule restarts as after a restart of the program, and
// a stored run that is still ahead and does not fit the new rule finishes without a call. A run
// that has failed before keeps its retries.
//
// Concurrent calls take effect in no promised order, so make them from one goroutine. SetSchedule
// asks the old rule, too, so it hangs if that one does. See [Times] for what a rule must not do.
//
// After an error, nothing has changed. The errors are [durable.ErrInvalidInput] for what Schedule
// panics for and for a store that [Queue.Run] would refuse, [ErrUnknownKind] for a kind without a
// function, [durable.ErrRetired] as for Run, [durable.ErrStopped] if the queue accepts no more
// records, and that of ctx. A name keeps its hash and a small state until the queue is closed, also
// after a removal, so do not generate names without end.
func (q *Queue) SetSchedule(ctx context.Context, periodic Periodic) error {
	if ctx == nil {
		return fmt.Errorf("nil context: %w", durable.ErrInvalidInput)
	}
	added, err := q.newSchedule(periodic)
	if err != nil {
		return asInvalidInput(err)
	}

	if q.durable.Snapshot().AdmissionStopped {
		return fmt.Errorf("schedule %q: %w", added.name, durable.ErrStopped)
	}
	if !q.periodicStoreChecked.Load() {
		if err := q.checkPeriodicStore(ctx); err != nil {
			return err
		}
	}

	for ctx.Err() == nil {
		q.mu.Lock()
		old, err := q.findPresent(added)
		q.mu.Unlock()
		if err != nil {
			return asInvalidInput(err)
		}

		next := *added
		// The central step: if the times do not change, the schedule stays in its epoch, so its runs,
		// its plan, and what was reported stay as they are.
		next.epoch = epochAfterSet(old, added.rule, wallClock())
		swapped, err := q.swapSchedule(old, &next)
		if err != nil {
			return asInvalidInput(err)
		}
		if swapped {
			return nil
		}
	}
	return contextError(ctx)
}

// epochAfterSet returns the epoch of old if its times do not change, or else a new one. An epoch
// that began after now comes from a clock that was ahead, so it must not last.
func epochAfterSet(old *schedule, rule Times, now time.Time) *epoch {
	if old != nil && !old.epoch.beganAt.After(now) && haveSameNextTimes(old.rule, rule, now) {
		return old.epoch
	}
	return &epoch{beganAt: now, rule: rule}
}

func asInvalidInput(err error) error {
	if errors.Is(err, ErrUnknownKind) || errors.Is(err, durable.ErrInvalidInput) {
		return err
	}
	return fmt.Errorf("%w: %w", err, durable.ErrInvalidInput)
}

// swapSchedule reports whether old was still the present schedule.
func (q *Queue) swapSchedule(old, next *schedule) (swapped bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	present, err := q.findPresent(next)
	if err != nil || present != old {
		return false, err
	}

	next.ruleSince = wallClock()
	state := q.setPresent(next)
	if q.storer != nil && !inSameEpoch(old, next) {
		q.storer.noteRestart(state)
	}
	return true, nil
}

// RemoveSchedule removes a schedule and reports whether there was one. After it has returned, no
// further run starts, and one that is just starting counts as running. Functions that are running
// go on. Stored runs, also failed ones, finish without a call when they come due, unless the name
// is set again before, and Config.OnScheduleProblem gets [ErrStaleRun]. To replace a schedule, call
// only [Queue.SetSchedule], or a run that comes due in between is lost.
func (q *Queue) RemoveSchedule(name string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	state := q.nameStates[hashName(name)]
	if state == nil || state.name != name || state.present == nil {
		return false
	}
	state.present = nil
	return true
}

// Schedules returns the names of the schedules, sorted.
func (q *Queue) Schedules() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	var names []string
	for _, state := range q.nameStates {
		if state.present != nil {
			names = append(names, state.name)
		}
	}
	slices.Sort(names)
	return names
}
