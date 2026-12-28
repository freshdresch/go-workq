package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"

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
// a stored run that is still ahead and does not fit the new rule finishes without a call.
//
// Concurrent calls take effect in no promised order, so make them from one goroutine. A rule must
// not call the queue. SetSchedule asks the old rule, too, so one that hangs can only be removed.
//
// After an error, nothing has changed. The errors are [durable.ErrInvalidInput] for what Schedule
// panics for and for a store that [Queue.Run] would refuse, [ErrUnknownKind] for a kind without a
// function, [durable.ErrRetired] as for Run, [durable.ErrStopped] if the queue accepts no more
// records, and that of ctx. A name also keeps its hash after a removal, until the queue is closed.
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
	if !q.storeChecked.Load() {
		if err := q.checkPeriodicStore(ctx); err != nil {
			return err
		}
	}

	q.mu.Lock()
	state, err := q.findOrCreateState(added)
	q.mu.Unlock()
	if err != nil {
		return asInvalidInput(err)
	}

	for ctx.Err() == nil {
		old := q.presentSchedule(state)
		next := *added
		next.setStart(wallClock())
		if old != nil && haveSameNextTimes(old.times, next.times, next.start.at) {
			next.start = old.start
		}
		if q.swapSchedule(state, old, &next) {
			return nil
		}
	}
	return contextError(ctx)
}

func asInvalidInput(err error) error {
	if errors.Is(err, ErrUnknownKind) || errors.Is(err, durable.ErrInvalidInput) {
		return err
	}
	return fmt.Errorf("%w: %w", err, durable.ErrInvalidInput)
}

// swapSchedule reports whether old was still the present schedule.
func (q *Queue) swapSchedule(state *nameState, old, next *schedule) bool {
	q.mu.Lock()
	if state.present != old {
		q.mu.Unlock()
		return false
	}
	next.since = wallClock()
	state.present = next
	storing := q.storing
	q.mu.Unlock()

	if storing != nil && next.restartedSince(old) {
		storing.noteChange(state)
	}
	return true
}

// RemoveSchedule removes a schedule and reports whether there was one. After it has returned, no
// further run of the schedule calls its function. Stored runs finish without a call when they come
// due, and Config.OnScheduleProblem gets [ErrStaleRun]. Functions that are running go on. To
// replace a schedule, call only [Queue.SetSchedule], or a run that comes due in between is lost.
func (q *Queue) RemoveSchedule(name string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	state := q.names[hashName(name)]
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
	for _, state := range q.names {
		if state.present != nil {
			names = append(names, state.name)
		}
	}
	slices.Sort(names)
	return names
}
