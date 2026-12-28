//go:build unix

package main

import (
	"math"

	"github.com/freshdresch/go-workq/durable"
)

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
		nexts = applyRetryNow(run, state)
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
			due: state.due, ready: state.ready, endedAt: state.endedAt, failure: state.failure,
			limit: state.limit, freesKey: state.freesKey, runAt: state.runAt, cancel: state.cancel,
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
		freesKey: run.FreesKey[run.index], done: state.done, outcome: applied,
	}
	runAt := run.RunAt[run.index]
	due := exactly((runAt + 999_999) / 1e6)
	stored.runAt = due.at // Nothing but the end of the record changes it.
	if runAt <= now*1e6 {
		stored.kind, stored.ready.at = ready, run.from()
		nexts = append(nexts, stored)
		if work.key != "" {
			stored.kind = blocked
			nexts = append(nexts, stored)
		}
	}
	if runAt > run.Time {
		stored.kind, stored.due, stored.ready = scheduled, due, dueTime{}
		nexts = append(nexts, stored)
		if work.key != "" {
			stored.kind, stored.ready.at = blocked, run.from()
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
		nexts := []recordState{state.ended(dropped, from).returns(appliedCanceled)}
		if run.Command == "release" && m.mayRefuse() {
			state.kind, state.token = ready, 0 // Maintenance only gives up the attempt.
			nexts = append(nexts, state.returns(appliedCanceled))
		}
		return nexts
	}

	state.token = 0
	if run.Command == "release" {
		state.kind = ready
		return []recordState{state.returns(applied)}
	}
	state.ready = dueTime{}
	switch run.Command {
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

func applyRetryNow(run *command, state recordState) []recordState {
	if state.cancel != notCanceled {
		return []recordState{state.returns(refusedConflict)}
	}
	switch state.kind {
	case ready, taken, held:
		return []recordState{state.returns(applied)}
	case scheduled, dead:
		freed := state.freedKey()
		state.kind, state.due, state.endedAt = ready, dueTime{}, 0
		state.ready.at = run.from()
		nexts := []recordState{state.returns(applied)}
		if freed { // checkKeys and checkAlone require that the right one of the two happened.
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
		return []recordState{state.returns(repeated)}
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
	var found durable.RecoveryStats
	for _, rec := range m.records {
		states := map[recordState]struct{}{}
		for state := range rec.states {
			if opened == nil {
				states[state] = struct{}{}
			}
			switch {
			case state.cancel != notCanceled:
				found.Canceled++
				state = state.ended(dropped, at/1e6)
			case state.kind == held:
				state.token, state.failure, state.ready = 0, errInterrupted, dueTime{}
				if m.countFailure(&state, false) {
					found.Retried++
					state.kind, state.due = scheduled, dueAfter(at/1e6, -1, state.failed)
				} else {
					found.Dead++
					state.kind, state.endedAt = dead, at/1e6
				}
			}
			states[state] = struct{}{}
		}
		rec.states = states
	}
	m.openedAt, m.started = at, true
	if opened == nil {
		return
	}

	if shown := opened.Snapshot.Recovered; shown != found {
		m.fail("Snapshot.Recovered is %+v after Open, but the model expects %+v", shown, found)
	}
	for what, count := range map[string]uint64{
		"retried attempts": found.Retried, "made records dead": found.Dead,
		"dropped canceled records": found.Canceled,
	} {
		if count > 0 {
			m.round.saw("sessions whose Open " + what)
		}
	}
}
