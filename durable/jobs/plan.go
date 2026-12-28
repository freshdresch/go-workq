package jobs

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	longestLook = 5 * time.Second
	longestNear = time.Hour
	firstPause  = time.Second
	longestWait = time.Minute
)

var errNoTimes = errors.New(
	"the schedule has no time, although it just started, so its Times is probably a mistake",
)

// plan decides what to store for one schedule during one call of Run. It gets the wall clock and
// what happened, and has no lock, no store, and no goroutine. The storing goroutine owns it.
type plan struct {
	times Times
	// start is when the schedule started, or an earlier moment to which the clock moved back since.
	start time.Time
	// waiting has the runs that this call stored anew and that have neither started nor ended. Some
	// can be from before the start.
	waiting []waitingRun
	// stored has the times that need no submission. It forgets those that no decision needs.
	stored []time.Time
	// failing is the time whose submission failed last, or zero.
	failing    time.Time
	storePause pause
	rulePause  pause
	// skipped is the last time that was reported as skipped.
	skipped time.Time
	// asked is set once the rule gave its first answer.
	asked bool
}

type waitingRun struct {
	at time.Time
	// blocks is from when the run holds up its schedule. It is later than at for a run that was stored
	// after its time.
	blocks time.Time
	// reported is set once the run made the schedule skip a time and the callback knows of it.
	reported bool
}

// decision has a problem, a time to store, or how long to wait. After the first two, the owner asks
// again.
type decision struct {
	// problem is about the time at, or about the whole schedule if at is zero.
	problem error
	at      time.Time
	store   time.Time
	wait    time.Duration
}

// pause grows with each failure in a row. It also ends when the clock moves back.
type pause struct {
	length time.Duration
	since  time.Time
}

func (p *pause) extend(now time.Time) {
	p.length = min(max(2*p.length, firstPause), longestWait)
	p.since = now
}

func (p *pause) left(now time.Time) time.Duration {
	elapsed := now.Sub(p.since)
	if elapsed < 0 {
		return 0
	}
	return max(p.length-elapsed, 0)
}

// restartWith begins anew with a rule. The waiting runs stay, because they can still hold up the
// schedule.
func (p *plan) restartWith(times Times, start time.Time) {
	*p = plan{times: times, start: start, waiting: p.waiting}
}

// replaceRule goes on with a rule that has the same next times. It forgets the times ahead that
// the rule does not have, or they would look like a fault of the rule.
func (p *plan) replaceRule(times Times, now time.Time) {
	isGone := func(at time.Time) bool {
		if !at.After(now) {
			return false
		}
		// After an error, the time counts as gone, and storing it again changes nothing.
		found, _ := hasTime(times, at)
		return !found
	}

	p.times = times
	p.stored = slices.DeleteFunc(p.stored, isGone)
	if isGone(p.failing) {
		p.failing = time.Time{}
	}
}

// addStored notes that the queue has the run. It counts as waiting only if this call stored it.
func (p *plan) addStored(at time.Time, anew bool, now time.Time) {
	p.stored = append(p.stored, at)
	if anew {
		blocks := at
		if now.After(at) {
			blocks = now
		}
		p.waiting = append(p.waiting, waitingRun{at: at, blocks: blocks})
	}
	p.failing, p.storePause = time.Time{}, pause{}
}

func (p *plan) addFailure(at, now time.Time) {
	if !p.failing.Equal(at) {
		p.failing, p.storePause = at, pause{}
	}
	p.storePause.extend(now)
}

// remove notes that a run has started or ended.
func (p *plan) remove(at time.Time) {
	p.waiting = slices.DeleteFunc(p.waiting, func(run waitingRun) bool { return run.at.Equal(at) })
}

func (p *plan) isStored(at time.Time) bool {
	return slices.ContainsFunc(p.stored, at.Equal)
}

func (p *plan) isWaiting(at time.Time) bool {
	return slices.ContainsFunc(p.waiting, func(run waitingRun) bool { return run.at.Equal(at) })
}

func (p *plan) storedBetween(after, before time.Time) time.Time {
	for _, at := range p.stored {
		if at.After(after) && at.Before(before) {
			return at
		}
	}
	return time.Time{}
}

func (p *plan) look(now time.Time) decision {
	if left := p.rulePause.left(now); left > 0 {
		return decision{wait: min(left, longestLook)}
	}
	next, err := p.nextDecision(now)
	if err != nil {
		p.rulePause.extend(now)
		return decision{problem: err}
	}
	if next.problem == nil && next.store.IsZero() {
		p.rulePause = pause{}
	}
	return next
}

func (p *plan) nextDecision(now time.Time) (decision, error) {
	if p.start.After(now) {
		p.start = now
	}

	from := now
	if !p.asked {
		// A time that passed since the start is stored late.
		from = p.start
	}
	first, err := nextTime(p.times, from)
	if err != nil {
		return decision{}, err
	}

	if !p.asked {
		p.asked = true
		if first.IsZero() {
			return decision{problem: errNoTimes}, nil
		}
	}

	p.forget(now)
	if between := p.storedBetween(now, first); !between.IsZero() {
		return decision{}, fmt.Errorf(
			"Times.Next returned %v after %v, but earlier it had %v, so its times are not fixed",
			first, now, between,
		)
	}
	if oldest := p.oldestOverdue(now); oldest != nil {
		return p.skipTimes(oldest, first, now)
	}

	if !p.failing.IsZero() {
		movedBack := !first.IsZero() && first.Before(p.failing) && !p.isStored(first)
		if !movedBack {
			if left := p.storePause.left(now); left > 0 {
				return decision{wait: min(left, longestLook)}, nil
			}
			return decision{store: p.failing}, nil
		}
		p.failing = time.Time{}
	}
	if first.IsZero() {
		return decision{wait: longestLook}, nil
	}
	if !p.isStored(first) {
		return decision{store: first}, nil
	}

	second, err := nextTime(p.times, first)
	if err != nil {
		return decision{}, err
	}
	if second.IsZero() || p.isStored(second) {
		return decision{wait: min(first.Sub(now), longestLook)}, nil
	}
	near := min(second.Sub(first)/2, longestNear)
	if untilNear := first.Sub(now) - near; untilNear > 0 {
		return decision{wait: min(untilNear, longestLook)}, nil
	}
	return decision{store: second}, nil
}

func (p *plan) oldestOverdue(now time.Time) *waitingRun {
	var oldest *waitingRun
	for index := range p.waiting {
		run := &p.waiting[index]
		if !run.at.After(now) && (oldest == nil || run.at.Before(oldest.at)) {
			oldest = run
		}
	}
	return oldest
}

// skipTimes stores nothing, because an overdue run waits. It reports the first time that passes
// meanwhile.
func (p *plan) skipTimes(overdue *waitingRun, first, now time.Time) (decision, error) {
	if !p.failing.After(now) {
		p.failing = time.Time{}
	}
	if !overdue.reported {
		missed := overdue.blocks
		if p.start.After(missed) {
			missed = p.start
		}
		if p.skipped.After(missed) && !p.skipped.After(now) {
			missed = p.skipped
		}
		for {
			var err error
			if missed, err = nextTime(p.times, missed); err != nil {
				return decision{}, err
			}
			if !p.isStored(missed) && !p.isWaiting(missed) {
				break
			}
		}
		if !missed.IsZero() && !missed.After(now) {
			overdue.reported, p.skipped = true, missed
			problem := fmt.Errorf("the run of %v has not started: %w", overdue.at, ErrSkippedRun)
			return decision{problem: problem, at: missed}, nil
		}
	}
	if first.IsZero() {
		return decision{wait: longestLook}, nil
	}
	return decision{wait: min(first.Sub(now), longestLook)}, nil
}

// forget drops the times that have passed, except those after an overdue run, which count as not
// skipped.
func (p *plan) forget(now time.Time) {
	oldest := now
	if overdue := p.oldestOverdue(now); overdue != nil {
		oldest = overdue.at
	}
	p.stored = slices.DeleteFunc(p.stored, func(at time.Time) bool { return at.Before(oldest) })
}
