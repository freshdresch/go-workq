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
// its lower ones. The store holds these IDs, so the layout must never change.
const (
	secondsBits = 35
	maxSeconds  = 1<<secondsBits - 1
)

// Periodic is a schedule for [Queue.Schedule]. Each of its times has a run, which is a job. The
// maximum of attempts, the priority, and the limit of the runs are those of the kind, from
// [HandleWith]. A schedule that needs others needs a kind of its own.
type Periodic struct {
	// Name identifies the schedule in the store, so do not change it. A run whose name has no schedule
	// anymore finishes without a call. See [PeriodicID] for services that share a destination.
	Name string
	// Times is the rule for the times of the runs, such as [Daily] or [Every].
	Times Times
	// Args is the data of each run. Schedule encodes it once, and a new release also applies to the
	// runs that an older one stored.
	Args Args
	// LatestOnly is for a function that does all work that there is, such as a cleanup. An attempt
	// then finishes without a call if another run of the schedule is running, which
	// Config.OnScheduleProblem gets as [ErrSkippedRun], or if a later run has started at its time or
	// after it since [Queue.Run] began. So runs do not overlap, and old failures do not repeat the
	// work. If the run that is running fails for good, or read its data before new work came, that
	// work waits for the next time.
	//
	// Without LatestOnly, each run is independent, such as for a report about each day. Runs can then
	// overlap.
	LatestOnly bool
}

// ScheduleProblem says what a schedule did not do as it should, for Config.OnScheduleProblem.
type ScheduleProblem struct {
	// ID is that of the run, or zero if the problem is not about one run.
	ID durable.ID
	// Name is empty for a run whose schedule is gone, because the ID holds only a hash of it, and for
	// a problem of the whole queue.
	Name string
	// ScheduledAt is the time of the run in time.Local, or zero if the problem is not about one run.
	ScheduledAt time.Time
	// Kind is that of the schedule, or the stored one for a run whose schedule is gone.
	Kind string
	// Err is [ErrSkippedRun], [ErrStaleRun], or why the queue did not store a run or could not use the
	// answer of Times, and the queue tries both again. It also reports a rule that has no time at the
	// start, and once that Dispatch was called without [Queue.Run]. Match it with errors.Is.
	Err error
}

var (
	// ErrSkippedRun identifies a time without a call of the function, because an earlier run had not
	// started yet, or with Periodic.LatestOnly because another one was still running.
	ErrSkippedRun = errors.New("skipped run")
	// ErrStaleRun identifies a stored run that finished without a call, because the program has no
	// schedule with its name, or because its time does not belong to the schedule anymore.
	ErrStaleRun = errors.New("stale run")

	errNotRunning = errors.New(
		"Dispatch was called without Queue.Run, so nothing stores the runs of the schedules",
	)
)

// schedule is a registered Periodic.
type schedule struct {
	name       string
	hash       uint64
	times      Times
	latestOnly bool
	// entry is a run without its ID and its time.
	entry durable.Entry
	run   func(ctx context.Context, delivery durable.Delivery) error

	// The mutex of the queue guards the fields below, which are for LatestOnly.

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
// A run is a job with the retries and the time limit of any other, and a dead one does not stop its
// schedule. A stored run is only a marker for its time. It calls the function that the schedule has
// now, with the Args that it has now, while the maximum of attempts, the priority, and the limit
// stay as stored. A run that is still ahead when Run starts finishes without a call if its time no
// longer belongs to the schedule. Config.OnScheduleProblem then gets [ErrStaleRun].
//
// Schedule panics if the name is empty or repeated, if the kind has no function, if Submit would
// refuse Args, if Times is nil or breaks its contract, without a Config.OnScheduleProblem, and
// after Run, RelayOutbox, or Close. It also panics if two names have the same hash of 29 bits, and
// another name then helps.
func (q *Queue) Schedule(periodic Periodic) {
	if periodic.Name == "" {
		panic("jobs: Schedule with an empty name")
	}
	if q.onProblem == nil {
		panic(fmt.Sprintf(
			"jobs: schedule %q needs a Config.OnScheduleProblem", periodic.Name,
		))
	}
	entry, err := q.entry(Request{Args: periodic.Args})
	if err != nil {
		panic(fmt.Sprintf("jobs: Args of schedule %q: %v", periodic.Name, err))
	}
	size, limit := durable.Bytes(len(entry.Payload)), q.durable.Snapshot().Store.Policy.MaxPayload
	if size > limit {
		panic(fmt.Sprintf(
			"jobs: Args of schedule %q have %d bytes, above MaxPayload of %d",
			periodic.Name, size, limit,
		))
	}
	if periodic.Times == nil {
		panic(fmt.Sprintf("jobs: schedule %q without Times", periodic.Name))
	}
	// A rule with a fault at a single moment, such as at a change of the clocks, must not keep a
	// program from starting at that moment.
	reference := time.Date(2025, time.June, 15, 12, 0, 0, 0, time.UTC)
	if err := checkRule(periodic.Times, wallClock()); err != nil {
		if checkRule(periodic.Times, reference) != nil {
			panic(fmt.Sprintf("jobs: Times of schedule %q: %v", periodic.Name, err))
		}
	}
	found, err := q.registered(entry.Codec)
	if err != nil {
		panic(fmt.Sprintf("jobs: schedule %q: %v", periodic.Name, err))
	}
	q.addSchedule(&schedule{
		name:       periodic.Name,
		hash:       hashName(periodic.Name),
		times:      periodic.Times,
		latestOnly: periodic.LatestOnly,
		entry:      entry,
		run:        found.run,
	})
}

func (q *Queue) addSchedule(added *schedule) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sealed != "" {
		panic(fmt.Sprintf("jobs: Schedule %q after %s", added.name, q.sealed))
	}
	if existing, found := q.schedules[added.hash]; found {
		if existing.name == added.name {
			panic(fmt.Sprintf("jobs: schedule %q exists already", added.name))
		}
		panic(fmt.Sprintf(
			"jobs: schedules %q and %q have the same hash, so rename one of them",
			existing.name, added.name,
		))
	}
	q.schedules[added.hash] = added
}

func hashName(name string) uint64 {
	hash := sha256.Sum256([]byte(name))
	return binary.BigEndian.Uint64(hash[:8]) >> secondsBits
}

// PeriodicID returns the ID that the run of a schedule has, such as for Lookup of [Queue.Durable]
// or for a link to its status page. It does not say whether the queue has such a run. It drops a
// fraction of a second of at, which must be a time from 1970 on.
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

// PeriodicRun is the inverse of [PeriodicID] for the schedules of this program, such as to name the
// one that failed in Config.OnFailure. The time is in time.Local. ok is false for any other job.
func (q *Queue) PeriodicRun(id durable.ID) (name string, at time.Time, ok bool) {
	hash, at, ok := splitPeriodicID(id)
	if !ok {
		return "", time.Time{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	found := q.schedules[hash]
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
	q.mu.Lock()
	scheduled := len(q.schedules) > 0
	q.mu.Unlock()
	if scheduled && q.warned.CompareAndSwap(false, true) {
		q.onProblem(ctx, ScheduleProblem{Err: errNotRunning})
	}
}

// dispatchRun handles an attempt of a run. The schedule decides what to call, whatever the stored
// kind and the stored payload are.
func (q *Queue) dispatchRun(
	ctx context.Context,
	delivery durable.Delivery,
	hash uint64,
	at time.Time,
) error {
	q.mu.Lock()
	found, began, storing := q.schedules[hash], q.began, q.storing
	q.mu.Unlock()
	if storing != nil {
		storing.noteStart(delivery.ID)
	}
	if found == nil {
		if q.onProblem != nil {
			q.onProblem(ctx, ScheduleProblem{
				ID: delivery.ID, ScheduledAt: at, Kind: delivery.Codec, Err: ErrStaleRun,
			})
		}
		return nil
	}
	if at.After(began) {
		next, err := nextTime(found.times, at.Add(-time.Second))
		if err != nil {
			return err
		}
		if !next.Equal(at) {
			q.onProblem(ctx, found.problem(at, ErrStaleRun))
			return nil
		}
	}

	start, err := q.startRun(found, at)
	if err != nil {
		q.onProblem(ctx, found.problem(at, err))
	}
	if !start {
		return nil
	}
	defer q.endRun(found)
	delivery.Codec, delivery.Payload = found.entry.Codec, bytes.Clone(found.entry.Payload)
	return found.run(ctx, delivery)
}

// startRun reports whether to call the function. An error says that the callback must know why not.
func (q *Queue) startRun(found *schedule, at time.Time) (start bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if found.latest.After(wallClock()) {
		found.latest = time.Time{}
	}
	if found.latestOnly && found.latest.After(at) {
		return false, nil
	}
	if found.latestOnly && found.running > 0 {
		return false, fmt.Errorf("another run is still running: %w", ErrSkippedRun)
	}
	found.running++
	if at.After(found.latest) {
		found.latest = at
	}
	return true, nil
}

func (q *Queue) endRun(found *schedule) {
	q.mu.Lock()
	defer q.mu.Unlock()
	found.running--
}

// problem describes a problem of the run at a time, or of the whole schedule if at is zero.
func (s *schedule) problem(at time.Time, err error) ScheduleProblem {
	problem := ScheduleProblem{Name: s.name, Kind: s.entry.Codec, Err: err}
	if !at.IsZero() {
		problem.ID, problem.ScheduledAt = PeriodicID(s.name, at), at.Local()
	}
	return problem
}
