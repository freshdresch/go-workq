package jobs

import (
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/freshdresch/go-workq/durable/worker"
)

// Times is the rule for the times of a [Periodic]. [Every] and [Daily] return one, and the
// schedules of github.com/robfig/cron/v3 are others. A cron expression without CRON_TZ means local
// time.
//
// A rule describes a fixed set of times in whole seconds. If Next(a) is t, then Next(b) is t for
// each b from a up to, but not including, t. The times must not depend on the moment of the call,
// as those of @every in a cron expression do. Use Every instead.
//
// A rule must keep its past times while their runs can still wait, or a run that is late or snoozed
// can finish without a call. So a list of dates must not lose its past dates at once. The same can
// happen after two changes that leave the next two times as they are, such as on a Monday from
// weekdays to daily and a week later back, for the run of Sunday.
type Times interface {
	// Next returns the first time after the given one, from 1970 to 2241. Zero means that no
	// further run comes. It must support concurrent calls and return soon, because Queue.Run and
	// Queue.Close wait for it. One that hangs stops the storing for all schedules, without a
	// report, until it returns or the program restarts, also after a removal of its schedule. Next
	// must not call the queue, and it can still be called for a moment after a change. The queue
	// always passes a time in time.Local.
	Next(after time.Time) time.Time
}

type every struct{ seconds int64 }

// Every returns the multiples of interval since midnight UTC on January 1, 1970. Every(time.Hour)
// thus has each full hour in UTC, a restart does not move the times, and a whole week falls on a
// Thursday. Every panics unless interval is a whole number of seconds and at least one.
func Every(interval time.Duration) Times {
	if interval < time.Second || interval%time.Second != 0 {
		panic(fmt.Sprintf("jobs: Every(%v), use a whole number of seconds, at least one", interval))
	}
	return every{seconds: int64(interval / time.Second)}
}

func (e every) Next(after time.Time) time.Time {
	seconds := after.Unix()
	sinceLast := seconds % e.seconds
	if sinceLast < 0 {
		sinceLast += e.seconds
	}
	return time.Unix(seconds-sinceLast+e.seconds, 0).In(after.Location())
}

type daily struct {
	hour, minute int
	location     *time.Location
}

// Daily returns one time for each day in location. If a change of the clocks skips the time, it is
// the first moment after the gap, and a date that does not exist has none. If a day has the time
// twice, it is the first one. Daily panics if hour is not from 0 to 23, if minute is not from 0 to
// 59, and if location is nil.
func Daily(hour, minute int, location *time.Location) Times {
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		panic(fmt.Sprintf("jobs: Daily(%d, %d) is not a time of day", hour, minute))
	}
	if location == nil {
		panic("jobs: Daily with a nil location")
	}
	return daily{hour: hour, minute: minute, location: location}
}

func (d daily) Next(after time.Time) time.Time {
	year, month, day := after.In(d.location).Date()
	// After a gap across midnight, the time of yesterday can still be ahead.
	for date := day - 1; ; date++ {
		next, exists := d.on(year, month, date)
		if exists && next.After(after) {
			return next
		}
	}
}

// on returns the first moment of the date at which the clocks show the time or a later one.
func (d daily) on(year int, month time.Month, day int) (first time.Time, exists bool) {
	// Clock readings are written as if they were in UTC, so that they can be compared.
	wanted := time.Date(year, month, day, d.hour, d.minute, 0, 0, time.UTC)
	midnight := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)

	// No zone is a whole day away from UTC, so the search starts before the time.
	inPeriod := wanted.Add(-24 * time.Hour).In(d.location)
	previousOffset := offsetOf(inPeriod)
	for {
		start, end := inPeriod.ZoneBounds()
		offset := offsetOf(inPeriod)
		moment := wanted.Add(-offset)
		if !end.IsZero() && !moment.Before(end) {
			inPeriod = end
			previousOffset = offset
			continue
		}
		if start.IsZero() || !moment.Before(start) {
			return moment.In(d.location), true
		}

		// A gap from one midnight to the next skips the whole date, such as when a country moves across
		// the date line.
		gapStart := start.Add(previousOffset).UTC()
		gapEnd := start.Add(offset).UTC()
		skipped := !gapStart.After(midnight) && !gapEnd.Before(midnight.Add(24*time.Hour))
		return start, !skipped
	}
}

func offsetOf(moment time.Time) time.Duration {
	_, seconds := moment.Zone()
	return time.Duration(seconds) * time.Second
}

// nextTime asks a rule and refuses an answer that breaks the contract. A panic of the rule becomes
// an error.
func nextTime(rule Times, after time.Time) (next time.Time, err error) {
	defer func() {
		if value := recover(); value != nil {
			panicked := &worker.PanicError{Value: value, Stack: debug.Stack()}
			next, err = time.Time{}, fmt.Errorf("Times.Next after %v: %w", after, panicked)
		}
	}()
	next = rule.Next(after.Local())
	if next.IsZero() {
		return time.Time{}, nil
	}
	if err := checkUsable(next, after); err != nil {
		return time.Time{}, fmt.Errorf("Times.Next after %v returned %v: %w", after, next, err)
	}
	return time.Unix(next.Unix(), 0), nil
}

func hasTime(rule Times, at time.Time) (bool, error) {
	next, err := nextTime(rule, at.Add(-time.Second))
	return next.Equal(at), err
}

// haveSameNextTimes compares the first two times after a moment, because normally the queue has
// stored no others. Two rules that both give an error count as equal.
func haveSameNextTimes(oldRule, newRule Times, after time.Time) bool {
	for range 2 {
		oldNext, oldErr := nextTime(oldRule, after)
		newNext, newErr := nextTime(newRule, after)
		if oldErr != nil || newErr != nil {
			return oldErr != nil && newErr != nil
		}
		if !oldNext.Equal(newNext) {
			return false
		}

		if oldNext.IsZero() {
			return true
		}
		after = oldNext
	}
	return true
}

func checkUsable(next, after time.Time) error {
	if !next.After(after) {
		return errors.New("the time is not later")
	}
	if next.Nanosecond() != 0 {
		return errors.New("the time has a fraction of a second")
	}
	if seconds := next.Unix(); seconds < 0 || seconds > maxSeconds {
		return errors.New("the time must be from 1970 to 2241")
	}
	return nil
}

// checkRule asks for the time after a moment, and again from two moments just before that time.
func checkRule(rule Times, after time.Time) error {
	next, err := nextTime(rule, after)
	if err != nil || next.IsZero() {
		return err
	}
	for _, ahead := range []time.Duration{time.Second, time.Nanosecond} {
		later := next.Add(-ahead)
		if later.Before(after) {
			continue
		}
		again, err := nextTime(rule, later)
		if err != nil {
			return err
		}
		if !again.Equal(next) {
			return fmt.Errorf(
				"Times.Next returned %v after %v, but %v after %v, so its times are not fixed",
				next, after, again, later,
			)
		}
	}
	return nil
}
