package jobs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// The sequence of a run has a hash of the name in its upper bits, and the time in Unix seconds in
// its lower ones, which reach the year 2242. The store holds these IDs, so the layout must never
// change.
const (
	secondsBits = 33
	maxSeconds  = 1<<secondsBits - 1
)

// Periodic is a schedule for [Queue.Schedule] and [Queue.SetSchedule]. Each of its times has a run,
// which is a job. The maximum of attempts, the priority, and the limit of the runs are those of the
// kind, from [HandleWith]. A schedule that needs others needs a kind of its own.
type Periodic struct {
	// Name identifies the schedule in the store, so do not change it. A run whose name has no schedule
	// anymore finishes without a call. All schedules share one set of names, so give those that come
	// from operators a prefix. See [PeriodicID] for services that share a destination.
	Name string
	// Times is the rule for the times of the runs, such as [Daily] or [Every]. The queue does not
	// store it.
	Times Times
	// Args is the data of each run. Schedule and SetSchedule encode it once, and the present Args also
	// apply to the runs that were stored with other ones.
	Args Args
	// LatestOnly is for a function that does all work that there is, such as a cleanup. An attempt
	// then finishes without a call if another run of the schedule is running, which
	// Config.OnScheduleProblem gets as [ErrSkippedRun], or if a later run has started at its time or
	// after it since [Queue.Run] began, also across changes of the schedule. So runs do not overlap,
	// and old failures do not repeat the work. If the run that is running fails for good, or read its
	// data before new work came, that work waits for the next time.
	//
	// Without LatestOnly, each run is independent, such as for a report about each day. Runs can then
	// overlap.
	LatestOnly bool
}

// ScheduleProblem says what a schedule did not do as it should, for Config.OnScheduleProblem.
type ScheduleProblem struct {
	// ID is that of the run, or zero if the problem is not about one run.
	ID durable.ID
	// Name is empty for a run whose schedule this program never had, because the ID holds only a hash
	// of it, and for a problem of the whole queue. A removed schedule still has its name.
	Name string
	// ScheduledAt is the time of the run in time.Local, or zero if the problem is not about one run.
	ScheduledAt time.Time
	// Kind is that of the schedule, or the stored one for a run without a schedule.
	Kind string
	// Err is [ErrSkippedRun], [ErrStaleRun], or why the queue did not store a run or could not use the
	// answer of Times, and the queue tries both again. It also reports a rule that has no time when
	// the schedule starts, and once that Dispatch was called without [Queue.Run]. Match it with
	// errors.Is.
	Err error
}

var (
	// ErrSkippedRun identifies a time without a call of the function, because an earlier run had not
	// started yet, or with Periodic.LatestOnly because another one was still running.
	ErrSkippedRun = errors.New("skipped run")
	// ErrStaleRun identifies a stored run that finished without a call, because the program has no
	// schedule with its name, such as after [Queue.RemoveSchedule], or because its time does not
	// belong to the schedule anymore, such as after [Queue.SetSchedule] with other Times. A run that
	// has failed before is stale only without a schedule.
	ErrStaleRun = errors.New("stale run")

	errNotRunning = errors.New(
		"Dispatch was called without Queue.Run, so nothing stores the runs of the schedules",
	)
)

// schedule is a checked Periodic. A change replaces it as a whole, so it needs no lock.
type schedule struct {
	name       string
	hash       uint64
	latestOnly bool
	// entry is a run without its ID and its time.
	entry durable.Entry
	run   func(ctx context.Context, delivery durable.Delivery) error

	rule Times
	// ruleSince is when rule took its place, which is after the start of the epoch if a set did not
	// change the times.
	ruleSince time.Time
	epoch     *epoch
}

// epoch lasts from one restart of a schedule to the next. A restart is a start of Run or a change
// of the times. The pointer is its identity, so a restart always makes a new one.
type epoch struct {
	beganAt time.Time
	// rule is the one at the start. A later one of the same epoch can lack some of its past times.
	rule Times
}

// nameState is what the queue keeps for a name until it is closed, also without a schedule. The
// mutex of the queue guards all but the name.
type nameState struct {
	name string
	// present is nil after a removal.
	present *schedule
	// running is how many calls of the function have not returned.
	running int
	// latest is the time of the latest run that has started since Run began. One that is still ahead
	// does not count, because it started early, or the clock moved back.
	latest time.Time
}

// Schedule runs a job at each time of a rule. Register its kind first, with [Handle] or
// [HandleWith]. [Queue.Run] stores the next run ahead of its time, so a restart does not lose it.
//
// After a downtime, a schedule runs once and not once for each missed time. If the program ended
// shortly before one time and stayed down past the one after it, two runs are late. The first start
// runs nothing at once. Times are also skipped while an earlier run waits for a worker or for its
// limit, and Config.OnScheduleProblem then gets [ErrSkippedRun]. Job.ScheduledAt is the time of a
// run, so a function can skip one that comes too late.
//
// A run is a job with the retries and the time limit of any other, and a dead one does not stop
// its schedule. A stored run is only a marker for its time. It calls the function that the
// schedule has now, with the Args that it has now, while the maximum of attempts, the priority,
// the limit, and the kind in durable.FailedAttempt.Codec stay as stored. A run that is still ahead
// when Run starts finishes without a call if its time no longer belongs to the schedule.
// Config.OnScheduleProblem then gets [ErrStaleRun].
//
// Schedule is for the schedules in the source code. [Queue.SetSchedule] changes them while the
// program runs, and returns an error for a mistake in the input.
//
// Schedule panics if the name is empty or repeated, if the kind has no function, if Submit would
// refuse Args, if Times is nil or breaks its contract, without a Config.OnScheduleProblem, and
// after Run, RelayOutbox, or Close. It also panics if two names have the same hash of 31 bits, and
// another name then helps.
func (q *Queue) Schedule(periodic Periodic) {
	added, err := q.newSchedule(periodic)
	if err != nil {
		panic("jobs: " + err.Error())
	}
	added.beginEpoch(wallClock())

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sealedBy != "" {
		panic(fmt.Sprintf("jobs: Schedule %q after %s, so use SetSchedule", added.name, q.sealedBy))
	}
	present, err := q.findPresent(added)
	if err != nil {
		panic("jobs: " + err.Error())
	}
	if present != nil {
		panic(fmt.Sprintf("jobs: schedule %q exists already", added.name))
	}
	q.setPresent(added)
}

// newSchedule checks a Periodic. Apart from [ErrUnknownKind], its errors are mistakes in the input,
// also those that do not wrap durable.ErrInvalidInput.
func (q *Queue) newSchedule(periodic Periodic) (*schedule, error) {
	name := periodic.Name
	if name == "" {
		return nil, errors.New("Schedule with an empty name")
	}
	if q.onScheduleProblem == nil {
		return nil, fmt.Errorf("schedule %q needs a Config.OnScheduleProblem", name)
	}
	entry, err := q.newEntry(Request{Args: periodic.Args})
	if err != nil {
		return nil, fmt.Errorf("Args of schedule %q: %w", name, err)
	}
	size := durable.Bytes(len(entry.Payload))
	limit := q.durable.Snapshot().Store.Policy.MaxPayload
	if size > limit {
		return nil, fmt.Errorf(
			"Args of schedule %q have %d bytes, above MaxPayload of %d", name, size, limit,
		)
	}

	if periodic.Times == nil {
		return nil, fmt.Errorf("schedule %q without Times", name)
	}
	// A rule with a fault at a single moment, such as at a change of the clocks, must not keep a
	// program from starting at that moment.
	reference := time.Date(2025, time.June, 15, 12, 0, 0, 0, time.UTC)
	if err := checkRule(periodic.Times, wallClock()); err != nil {
		if checkRule(periodic.Times, reference) != nil {
			return nil, fmt.Errorf("Times of schedule %q: %w", name, err)
		}
	}

	found, err := q.registered(entry.Codec)
	if err != nil {
		return nil, fmt.Errorf("schedule %q: %w", name, err)
	}
	return &schedule{
		name:       name,
		hash:       hashName(name),
		latestOnly: periodic.LatestOnly,
		entry:      entry,
		run:        found.run,
		rule:       periodic.Times,
	}, nil
}

// beginEpoch is for a schedule that no other goroutine has yet.
func (s *schedule) beginEpoch(now time.Time) {
	s.epoch = &epoch{beganAt: now, rule: s.rule}
	s.ruleSince = now
}

// inSameEpoch reports whether the schedule of a name was neither restarted nor removed between two
// moments. Nil stands for no schedule, which is in no epoch.
func inSameEpoch(earlier, later *schedule) bool {
	return earlier != nil && later != nil && earlier.epoch == later.epoch
}

// findPresent returns the schedule that added would replace, or nil, and refuses a name with the
// hash of another one. It needs the mutex of the queue.
func (q *Queue) findPresent(added *schedule) (*schedule, error) {
	state := q.nameStates[added.hash]
	if state == nil {
		return nil, nil
	}
	if state.name != added.name {
		return nil, fmt.Errorf(
			"schedules %q and %q have the same hash, so rename one of them", state.name, added.name,
		)
	}
	return state.present, nil
}

// setPresent needs the mutex of the queue, and a name that findPresent has accepted.
func (q *Queue) setPresent(added *schedule) *nameState {
	state := q.nameStates[added.hash]
	if state == nil {
		state = &nameState{name: added.name}
		q.nameStates[added.hash] = state
	}
	state.present = added
	return state
}

func (q *Queue) presentSchedule(state *nameState) *schedule {
	q.mu.Lock()
	defer q.mu.Unlock()
	return state.present
}

func (q *Queue) hasSchedules() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, state := range q.nameStates {
		if state.present != nil {
			return true
		}
	}
	return false
}

func hashName(name string) uint64 {
	hash := sha256.Sum256([]byte(name))
	return binary.BigEndian.Uint64(hash[:8]) >> secondsBits
}

// PeriodicID returns the ID that the run of a schedule has, such as for Lookup of [Queue.Durable]
// or for a link to its status page. It does not say whether the queue has such a run. It drops a
// fraction of a second of at, which must be a time from 1970 to 2241.
//
// The ID is the same in every store. If the queues of several services give their IDs to one
// destination as idempotency keys, use different names.
func PeriodicID(name string, at time.Time) durable.ID {
	seconds := uint64(at.Unix()) & maxSeconds
	return durable.ID{Producer: periodicProducer, Sequence: hashName(name)<<secondsBits | seconds}
}

func splitPeriodicID(id durable.ID) (hash uint64, at time.Time, ok bool) {
	if id.Producer != periodicProducer {
		return 0, time.Time{}, false
	}
	return id.Sequence >> secondsBits, time.Unix(int64(id.Sequence&maxSeconds), 0), true
}

// PeriodicRun is the inverse of [PeriodicID] for the schedules that this program has or has
// removed, such as to name the one that failed in Config.OnFailure. The time is in time.Local. ok
// is false for any other job.
func (q *Queue) PeriodicRun(id durable.ID) (name string, at time.Time, ok bool) {
	hash, at, ok := splitPeriodicID(id)
	if !ok {
		return "", time.Time{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	found := q.nameStates[hash]
	if found == nil {
		return "", time.Time{}, false
	}
	return found.name, at, true
}

// wallClock leaves out the monotonic clock, because the times of schedules follow the wall clock.
func wallClock() time.Time { return time.Now().Round(0) }

func (q *Queue) warnWithoutRun(ctx context.Context) {
	if q.running.Load() || q.warned.Load() {
		return
	}
	if q.hasSchedules() && q.warned.CompareAndSwap(false, true) {
		q.onScheduleProblem(ctx, ScheduleProblem{Err: errNotRunning})
	}
}

var (
	// errRestarted says that the schedule changed while Dispatch asked its rule, so the answer does
	// not count.
	errRestarted = errors.New("the schedule has restarted or was removed")
	// errSuperseded says that a later run has started, which needs no report.
	errSuperseded = errors.New("a later run has started")
	// errNoAnswer says that the rule failed, so it is not known whether the run is stale.
	errNoAnswer = errors.New("the run waits, because the schedule gave no answer about its time")
)

// dispatchRun handles an attempt of a run. The schedule decides what to call, whatever the stored
// kind and the stored payload are.
func (q *Queue) dispatchRun(
	ctx context.Context,
	delivery durable.Delivery,
	hash uint64,
	at time.Time,
) error {
	q.mu.Lock()
	state := q.nameStates[hash]
	storer := q.storer
	q.mu.Unlock()
	if storer != nil {
		storer.noteStart(delivery.ID)
	}
	if state == nil {
		state = &nameState{}
	}

	present, err := q.admitRun(ctx, state, at, delivery.Attempt)
	problem := ScheduleProblem{
		ID: delivery.ID, Name: state.name, ScheduledAt: at, Kind: delivery.Codec, Err: err,
	}
	if present != nil {
		problem.Kind = present.entry.Codec
	}
	switch {
	case errors.Is(err, errNoAnswer):
		q.reportRunProblem(ctx, problem)
		// A failed attempt would count, and the next one would then not ask the rule.
		return Snooze(longestPause)
	case errors.Is(err, errSuperseded):
		return nil
	case errors.Is(err, ErrStaleRun), errors.Is(err, ErrSkippedRun):
		q.reportRunProblem(ctx, problem)
		return nil
	case err != nil:
		return err
	}
	defer q.endRun(state)

	delivery.Codec = present.entry.Codec
	delivery.Payload = bytes.Clone(present.entry.Payload)
	// Someone can submit or dispatch a run without its time, but its ID always has it.
	delivery.RunAt = at
	return present.run(ctx, delivery)
}

// reportRunProblem does nothing without a callback, which a queue without schedules can lack.
func (q *Queue) reportRunProblem(ctx context.Context, problem ScheduleProblem) {
	if q.onScheduleProblem != nil {
		q.onScheduleProblem(ctx, problem)
	}
}

// admitRun judges a run again for as long as the schedule restarts meanwhile. Without an error, the
// run counts as running, and endRun must follow. The schedule comes also with an error if there is
// one.
func (q *Queue) admitRun(
	ctx context.Context,
	state *nameState,
	at time.Time,
	attempt durable.Count,
) (*schedule, error) {
	for {
		present, err := q.tryToAdmitRun(state, at, attempt)
		if !errors.Is(err, errRestarted) {
			return present, err
		}
		if ctx.Err() != nil {
			return nil, contextError(ctx)
		}
	}
}

// tryToAdmitRun asks the rule without the lock, because a rule can be slow. So it compares the
// schedule again under the lock with which it counts the run. After RemoveSchedule has returned, no
// run can therefore get past it.
func (q *Queue) tryToAdmitRun(
	state *nameState,
	at time.Time,
	attempt durable.Count,
) (*schedule, error) {
	asked := q.presentSchedule(state)
	if asked == nil {
		return nil, ErrStaleRun
	}
	var verdict error
	if attempt == 1 { // A run that has failed before keeps its retries.
		verdict = asked.checkTimeBelongs(at)
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	present := state.present
	if !inSameEpoch(asked, present) {
		return nil, errRestarted
	}
	if verdict != nil {
		return present, verdict
	}

	if state.latest.After(wallClock()) {
		state.latest = time.Time{}
	}
	if present.latestOnly && state.latest.After(at) {
		return present, errSuperseded
	}
	if present.latestOnly && state.running > 0 {
		return present, fmt.Errorf("another run is still running: %w", ErrSkippedRun)
	}

	state.running++
	if at.After(state.latest) {
		state.latest = at
	}
	return present, nil
}

// checkTimeBelongs returns ErrStaleRun, or errNoAnswer, or nil if the run is to start.
func (s *schedule) checkTimeBelongs(at time.Time) error {
	if !at.After(s.epoch.beganAt) {
		return nil
	}

	found, err := hasTime(s.rule, at)
	if err == nil && !found && !at.After(s.ruleSince) {
		// The time had passed when the present rule took its place, so the old one also counts.
		found, err = hasTime(s.epoch.rule, at)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errNoAnswer, err)
	}
	if !found {
		return ErrStaleRun
	}
	return nil
}

func (q *Queue) endRun(state *nameState) {
	q.mu.Lock()
	defer q.mu.Unlock()
	state.running--
}

// problem describes a problem of the run at a time, or of the whole schedule if at is zero.
func (s *schedule) problem(at time.Time, err error) ScheduleProblem {
	problem := ScheduleProblem{Name: s.name, Kind: s.entry.Codec, Err: err}
	if !at.IsZero() {
		problem.ID, problem.ScheduledAt = PeriodicID(s.name, at), at.Local()
	}
	return problem
}
