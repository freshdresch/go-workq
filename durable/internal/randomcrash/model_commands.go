//go:build unix

package main

import "math"

// apply returns what can happen to a record when the queue runs a command. This file has the rules
// of the queue, so a change of a rule mostly starts here.
func (m *model) apply(run *command, state recordState, now int64) []recordState {
	var nexts []recordState
	switch run.Command {
	case "submit":
		nexts = m.applySubmit(run, state, now)
	case "ack", "release", "snooze", "fail":
		nexts = m.applyEnd(run, state)
	case "retrynow":
		nexts = applyRetryNow(state)
	case "drop", "cancel":
		nexts = applyDrop(run, state)
	case "retire":
		if state.kind.pending() {
			nexts = []recordState{state.returns(refusedConflict)}
		} else {
			floored := recordState{kind: retired, token: state.token, done: state.done}
			nexts = []recordState{floored.returns(applied)}
		}
	case "lookup", "record", "payload":
		if run.Command != "lookup" && !state.kind.pending() {
			return []recordState{state.returns(refusedNotFound)}
		}
		state.seen = observation{
			kind: state.kind, variant: state.variant, failed: state.failed, maximum: state.maximum,
			due: state.due, endedAt: state.endedAt, failure: state.failure, limit: state.limit,
			leaves: state.leaves, cancel: state.cancel,
		}
		return []recordState{state.returns(applied)}
	}
	if run.batch {
		nexts = append(nexts, state.returns(refusedByOther))
	}
	return nexts
}

// returns gives a state the outcome of the command that led to it.
func (s recordState) returns(result outcome) recordState {
	s.outcome = result
	return s
}

func (m *model) applySubmit(run *command, state recordState, now int64) []recordState {
	variant := uint8(run.Variants[run.index])
	switch {
	case state.kind == retired:
		return []recordState{state.returns(refusedRetired)}
	case state.kind != absent && state.variant == variant:
		state.seen.kind = state.kind
		return []recordState{state.returns(repeated)}
	case state.kind != absent:
		return []recordState{state.returns(refusedConflict)}
	}

	var nexts []recordState
	work := m.session.job(run.Records[run.index], int(variant))
	if work.flagged { // checkSubmit requires that equal work waits.
		nexts = append(nexts, state.returns(absorbed))
	}
	limit := limitID(run.Limits[run.index])
	if !m.session.starts(limit) {
		return append(nexts, state.returns(refusedLimit))
	}
	nexts = append(nexts, state.returns(refusedCapacity))

	stored := recordState{
		variant: variant, maximum: run.Maximums[run.index], limit: limit,
		leaves: run.Leave[run.index], done: state.done, outcome: applied,
	}
	runAt := run.RunAt[run.index]
	due := exactly((runAt + 999_999) / 1e6)
	if runAt <= now*1e6 {
		stored.kind = ready
		nexts = append(nexts, stored)
		if work.key != "" {
			stored.kind = blocked
			nexts = append(nexts, stored)
		}
	}
	if runAt > run.Time {
		stored.kind, stored.due = scheduled, due
		nexts = append(nexts, stored)
		if work.key != "" {
			stored.kind = blocked
			nexts = append(nexts, stored)
		}
	}
	return nexts
}

// applyEnd applies the report of a holder. Only the token of the current attempt counts.
func (m *model) applyEnd(run *command, state recordState) []recordState {
	from, token := run.Time/1e6, run.Tokens[run.index]
	if state.kind != held || state.token != token {
		again := run.Command == "ack" && state.token == token
		switch {
		case again && state.kind == acked:
			return []recordState{state.returns(applied)}
		case again && state.kind == retired: // The receipt stays until the cleanup.
			return []recordState{state.returns(applied), state.returns(refusedStale)}
		}
		return []recordState{state.returns(refusedStale)}
	}
	if run.Command == "ack" {
		state = state.ended(acked, from).returns(applied)
		state.token = token
		return []recordState{state}
	}
	if state.cancel != notCanceled {
		nexts := []recordState{state.ended(dropped, from).returns(appliedDropped)}
		if run.Command == "release" && m.mayRefuse() {
			state.kind, state.token = ready, 0 // Maintenance only gives up the attempt.
			nexts = append(nexts, state.returns(appliedDropped))
		}
		return nexts
	}

	state.token = 0
	switch run.Command {
	case "release":
		state.kind = ready
	case "snooze":
		state.kind, state.due = scheduled, dueAfter(from, run.Delay, state.failed)
	case "fail":
		// The queue cuts the text to its share of the budget.
		most := int(m.session.Runtime.Progress.Retained-384) / 2
		state.failure = errorNumber(run.Text[:min(len(run.Text), most)])
		if !m.countFailure(&state, run.Final) {
			state.kind, state.endedAt = dead, from
			return []recordState{state.returns(appliedDead)}
		}
		state.kind, state.due = scheduled, dueAfter(from, run.Delay, state.failed)
	}
	return []recordState{state.returns(applied)}
}

// countFailure counts an attempt that failed or was interrupted, and reports whether the record can
// run again. With one attempt left, the record takes the place of no equal work anymore.
func (m *model) countFailure(state *recordState, final bool) bool {
	state.failed++
	again := !final && state.failed < m.maximum(*state)
	if !again || state.failed+1 >= m.maximum(*state) {
		state.spent = true
	}
	return again
}

// dueAfter returns when a record is due if its delay in ns counts from some time after from in ms.
// A negative delay is the default one, n^4 seconds after n failed attempts with 10% jitter.
func dueAfter(from, delay int64, failed int) dueTime {
	if delay >= 0 {
		return dueTime{at: from + delay/1e6, delay: delay/1e6 + 1}
	}
	usual := 1000 * math.Pow(float64(failed), 4)
	return dueTime{at: from + int64(0.9*usual) - 1, delay: int64(1.1*usual) + 1}
}

func applyRetryNow(state recordState) []recordState {
	if state.cancel != notCanceled {
		return []recordState{state.returns(refusedConflict)}
	}
	switch state.kind {
	case ready, taken, held:
		return []recordState{state.returns(applied)}
	case scheduled, dead:
		left := state.left()
		state.kind, state.due, state.endedAt = ready, dueTime{}, 0
		nexts := []recordState{state.returns(applied)}
		if left { // checkKeys and checkAlone require that the right one of the two happened.
			state.kind = blocked
			nexts = append(nexts, state.returns(applied))
		}
		return nexts
	case blocked:
		if state.failed > 0 { // An earlier RetryNow already put it there.
			return []recordState{state.returns(applied)}
		}
	case absent:
		return []recordState{state.returns(refusedNotFound)}
	case retired:
		return []recordState{state.returns(refusedRetired)}
	}
	return []recordState{state.returns(refusedConflict)}
}

func applyDrop(run *command, state recordState) []recordState {
	isHeld := state.kind == held || state.kind == taken
	if isHeld && run.Command == "cancel" {
		state.cancel = max(state.cancel, cancelStored)
		return []recordState{state.returns(appliedHeld)}
	}
	switch state.kind {
	case ready, scheduled, blocked, dead:
		return []recordState{state.ended(dropped, run.Time/1e6).returns(applied)}
	case dropped, expired:
		return []recordState{state.returns(applied)}
	case absent:
		return []recordState{state.returns(refusedNotFound)}
	case retired:
		return []recordState{state.returns(refusedRetired)}
	}
	return []recordState{state.returns(refusedConflict)}
}

// open applies what Open does to the attempts that the last session left. Without the event opened,
// Open may not have finished.
func (m *model) open(at int64, opened *Event) {
	interrupted, died, canceled := 0, 0, 0
	for _, rec := range m.records {
		states := map[recordState]struct{}{}
		for state := range rec.states {
			if opened == nil {
				states[state] = struct{}{}
			}
			switch {
			case state.cancel != notCanceled:
				interrupted++
				canceled++
				state = state.ended(dropped, at/1e6)
			case state.kind == held:
				interrupted++
				state.token, state.failure = 0, errInterrupted
				if m.countFailure(&state, false) {
					state.kind, state.due = scheduled, dueAfter(at/1e6, -1, state.failed)
				} else {
					died++
					state.kind, state.endedAt = dead, at/1e6
				}
			}
			states[state] = struct{}{}
		}
		rec.states = states
	}
	m.outcomes.dead.sure += died
	m.cancels.opened, m.openedAt, m.started = canceled, at, true
	if opened == nil {
		return
	}

	counted := opened.Snapshot.Outcomes
	shown := [3]int{int(counted.Interrupted), int(counted.Dead), int(counted.Canceled)}
	if want := [3]int{interrupted, died, canceled}; shown != want {
		m.fail("Open reports %v interrupted, dead, and canceled records, but the model expects %v",
			shown, want)
	}
	if canceled > 0 {
		m.round.saw("sessions whose Open dropped canceled records")
	}
}
