package jobs

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// lookInterval is the longest time between two looks at a schedule, so that a jump of the wall
// clock has its effect soon.
const lookInterval = 5 * time.Second

// longestLead is how long before the first time ahead the second one is stored, at most.
const longestLead = time.Hour

// The pause after an error doubles with each further one, from the first to the longest.
const (
	firstPause   = time.Second
	longestPause = time.Minute
)

var errNoTimes = errors.New(
	"the schedule has no time, although it just started, so its Times is probably a mistake",
)

// plan decides what to store for one schedule during one call of Run. It gets the wall clock and
// what happened, and has no lock, no store, and no goroutine. The storing goroutine owns it.
type plan struct {
	rule Times
	// beganAt is that of the epoch, or an earlier moment to which the clock moved back since.
	beganAt time.Time

	// waiting has the runs that this call stored anew and that have neither started nor ended. Some
	// can be from before beganAt.
	waiting []waitingRun
	// stored has the times that need no submission. It forgets those that no decision needs.
	stored []time.Time

	// failedTime is the time whose submission failed last, or zero.
	failedTime time.Time
	storePause pause
	rulePause  pause

	// lastSkipped is the last time that was reported as skipped.
	lastSkipped time.Time
	// asked is set once the rule gave its first answer.
	asked bool
}

type waitingRun struct {
	at time.Time
	// blocksFrom is when the run begins to hold up its schedule. It is later than at for a run that
	// was stored after its time.
	blocksFrom time.Time
	// reported is set once the run made the schedule skip a time and the callback knows of it.
	reported bool
}

// decision has a problem, a time to store, or how long to wait. After the first two, the owner asks
// again.
type decision struct {
	// problem is about the time at, or about the whole schedule if at is zero.
	problem error
	at      time.Time
	storeAt time.Time
	wait    time.Duration
}

// pause grows with each failure in a row. It also ends when the clock moves back.
type pause struct {
	length time.Duration
	since  time.Time
}

func (p *pause) extend(now time.Time) {
	p.length = min(max(2*p.length, firstPause), longestPause)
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
func (p *plan) restartWith(rule Times, beganAt time.Time) {
	*p = plan{rule: rule, beganAt: beganAt, waiting: p.waiting}
}

// replaceRule goes on with a rule that has the same next times. It forgets the times ahead that
// the rule does not have, or they would look like a fault of the rule.
func (p *plan) replaceRule(rule Times, now time.Time) {
	isGone := func(at time.Time) bool {
		if !at.After(now) {
			return false
		}
		// After an error, the time counts as gone, and storing it again changes nothing.
		found, _ := hasTime(rule, at)
		return !found
	}

	p.rule = rule
	p.stored = slices.DeleteFunc(p.stored, isGone)
	if isGone(p.failedTime) {
		p.failedTime = time.Time{}
	}
}

// addStored notes that the queue has the run. It counts as waiting only if this call stored it.
func (p *plan) addStored(at time.Time, isNew bool, now time.Time) {
	p.stored = append(p.stored, at)
	if isNew {
		blocksFrom := at
		if now.After(at) {
			blocksFrom = now
		}
		p.waiting = append(p.waiting, waitingRun{at: at, blocksFrom: blocksFrom})
	}

	p.failedTime = time.Time{}
	p.storePause = pause{}
}

func (p *plan) addFailure(at, now time.Time) {
	if !p.failedTime.Equal(at) {
		p.failedTime = at
		p.storePause = pause{}
	}
	p.storePause.extend(now)
}

// removeWaiting notes that a run has started or ended. Its time still counts as stored.
func (p *plan) removeWaiting(at time.Time) {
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

// nextDecision pauses after an error of the rule, and otherwise returns what decideFromRule wants.
func (p *plan) nextDecision(now time.Time) decision {
	if left := p.rulePause.left(now); left > 0 {
		return decision{wait: min(left, lookInterval)}
	}

	next, err := p.decideFromRule(now)
	if err != nil {
		p.rulePause.extend(now)
		return decision{problem: err}
	}
	if next.problem == nil && next.storeAt.IsZero() {
		p.rulePause = pause{}
	}
	return next
}

// decideFromRule stores the first time ahead always, and the second one from half of the time
// between the two before the first, at most an hour. It stores nothing while a run is overdue.
func (p *plan) decideFromRule(now time.Time) (decision, error) {
	if p.beganAt.After(now) {
		p.beganAt = now
	}

	from := now
	if !p.asked {
		// A time that passed since the start is stored late.
		from = p.beganAt
	}
	first, err := nextTime(p.rule, from)
	if err != nil {
		return decision{}, err
	}
	if !p.asked {
		p.asked = true
		if first.IsZero() {
			return decision{problem: errNoTimes}, nil
		}
	}

	p.forgetPassed(now)
	if between := p.storedBetween(now, first); !between.IsZero() {
		return decision{}, fmt.Errorf(
			"Times.Next returned %v after %v, but earlier it had %v, so its times are not fixed",
			first, now, between,
		)
	}

	if overdue := p.oldestOverdue(now); overdue != nil {
		return p.decideWhileOverdue(overdue, first, now)
	}

	clockMovedBack := !first.IsZero() && first.Before(p.failedTime) && !p.isStored(first)
	if clockMovedBack {
		p.failedTime = time.Time{}
	}
	if !p.failedTime.IsZero() {
		return p.retryFailedTime(now), nil
	}

	if first.IsZero() {
		return decision{wait: lookInterval}, nil
	}
	if !p.isStored(first) {
		return decision{storeAt: first}, nil
	}
	return p.decideSecondTime(first, now)
}

// retryFailedTime comes before any other time, also after the time has passed.
func (p *plan) retryFailedTime(now time.Time) decision {
	if left := p.storePause.left(now); left > 0 {
		return decision{wait: min(left, lookInterval)}
	}
	return decision{storeAt: p.failedTime}
}

// decideSecondTime needs a first time that is stored.
func (p *plan) decideSecondTime(first, now time.Time) (decision, error) {
	second, err := nextTime(p.rule, first)
	if err != nil {
		return decision{}, err
	}
	if second.IsZero() || p.isStored(second) {
		return decision{wait: min(first.Sub(now), lookInterval)}, nil
	}

	lead := min(second.Sub(first)/2, longestLead)
	if untilLead := first.Sub(now) - lead; untilLead > 0 {
		return decision{wait: min(untilLead, lookInterval)}, nil
	}
	return decision{storeAt: second}, nil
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

// decideWhileOverdue stores nothing. It reports the first time that passes while the run waits, and
// gives up a failed time that has passed.
func (p *plan) decideWhileOverdue(
	overdue *waitingRun,
	first, now time.Time,
) (decision, error) {
	if !p.failedTime.After(now) {
		p.failedTime = time.Time{}
	}

	if !overdue.reported {
		missed, err := p.firstMissedTime(overdue, now)
		if err != nil {
			return decision{}, err
		}
		if !missed.IsZero() && !missed.After(now) {
			overdue.reported = true
			p.lastSkipped = missed
			problem := fmt.Errorf("the run of %v has not started: %w", overdue.at, ErrSkippedRun)
			return decision{problem: problem, at: missed}, nil
		}
	}

	if first.IsZero() {
		return decision{wait: lookInterval}, nil
	}
	return decision{wait: min(first.Sub(now), lookInterval)}, nil
}

// firstMissedTime returns the first time without a run since the overdue one holds up the schedule.
// It is zero if there is none, and it can still be ahead.
func (p *plan) firstMissedTime(overdue *waitingRun, now time.Time) (time.Time, error) {
	after := overdue.blocksFrom
	if p.beganAt.After(after) {
		after = p.beganAt
	}
	if p.lastSkipped.After(after) && !p.lastSkipped.After(now) {
		after = p.lastSkipped
	}

	for {
		next, err := nextTime(p.rule, after)
		if err != nil {
			return time.Time{}, err
		}
		if !p.isStored(next) && !p.isWaiting(next) {
			return next, nil
		}
		after = next
	}
}

// forgetPassed keeps the times after an overdue run, which count as not skipped.
func (p *plan) forgetPassed(now time.Time) {
	oldest := now
	if overdue := p.oldestOverdue(now); overdue != nil {
		oldest = overdue.at
	}
	p.stored = slices.DeleteFunc(p.stored, func(at time.Time) bool { return at.Before(oldest) })
}
