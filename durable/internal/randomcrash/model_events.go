//go:build unix

package main

import (
	"fmt"
	"slices"

	"github.com/freshdresch/go-workq/durable"
)

// event learns from one line of the log, and requires that the model can explain it.
func (m *model) event(event Event) {
	switch event.Kind {
	case "recv":
		m.inflight++
		m.receiving[event.Serial] = event.Began
	case "recvd":
		m.receiveReturned(event)
	case "got":
		m.delivered(event)
	case "op":
		m.called(event)
	case "res":
		m.returned(event)
	case "onfail":
		m.failureReported(event)
	case "ran":
		m.poolReturned(event)
	case "stage":
		m.staged = true
	case "stopadmission":
		m.stopping = event.Time
	case "admissionstopped":
		m.stopped = event.Time
	case "deliverystopped":
		m.undelivered = event.Time
		if !event.Snapshot.DeliveryStopped {
			m.fail("Snapshot does not show that delivery stopped")
		}
	case "stopdelivery":
		m.stopsDelivery = true
	case "abort", "close":
		m.closing = true
	case "quiet", "settle", "slow", "drained", "nodrain", "snapshot":
		// Other checks look for them.
	case "since":
		m.noteSince(event)
	case "limits":
		m.checkLimitStats(event)
	case "listed":
		m.checkListed(event)
	case "keys":
		m.checkKeyCounts(event)
		m.checkHeldSince(event)
	case "explain":
		m.checkExplain(event)
	case "channels":
		m.checkChannels(event, event.Tokens)
	case "wrong":
		m.fail("%v: %s%s", event.Records[0], event.Text, m.history(event.Records[0]))
	default:
		m.fail("the model does not know the event %+v", event)
	}
}

func (m *model) receiveReturned(event Event) {
	m.inflight--
	if event.Code == "drained" {
		m.checkDrained(max(m.receiving[event.Serial], m.stopping), event.Time)
	}
	delete(m.receiving, event.Serial)
	if event.Code == "stopped" && !m.closing && !m.stopsDelivery && !m.mayRefuse() {
		m.fail("a Receive returned ErrStopped before anything stopped it: %s", event.Text)
	}
	switch event.Code {
	case "stopped", "maint", "other":
		m.receiveStop = true
	}
	if m.inflight > 0 || m.receiveStop {
		return
	}
	isTaken := func(state recordState) bool { return state.kind == taken }
	for ref, rec := range m.records {
		if some(rec.states, isTaken) {
			m.closure(ref, rec, event.Time)
			m.keep(ref, rec, "no Receive returned the record", func(state *recordState) bool {
				return !isTaken(*state)
			})
		}
	}
}

func (m *model) delivered(event Event) {
	m.round.deliveries++
	ref := event.Records[0]
	if m.undelivered > 0 && event.Began > m.undelivered {
		m.fail("%v was delivered by a Receive after StopDelivery", ref)
	}
	m.checkSerial(ref, event.Time)
	rec := m.rec(ref)
	m.closure(ref, rec, event.Time)
	rec.note(event)
	readyAt := event.Since[0]
	why := fmt.Sprintf("delivered as attempt %d of %d, ready at %d, planned for %d",
		event.Attempt, event.Maximums[0], readyAt, event.RunAt[0])
	m.keep(ref, rec, why, func(state *recordState) bool {
		fits := (state.kind == ready || state.kind == taken) &&
			int(state.variant) == event.Variants[0] && m.session.starts(state.limit) &&
			state.failed+1 == event.Attempt && m.maximum(*state) == event.Maximums[0] &&
			state.runAt == event.RunAt[0] && state.ready.fits(readyAt, event.At/1e6+1)
		state.kind, state.token, state.ready = held, event.Serial, exactly(readyAt)
		return fits && state.channelFits(event.Closed[0])
	})
	if event.Closed[0] {
		m.round.saw("deliveries that arrived with a closed channel")
	}
	if event.RunAt[0] != 0 && event.Attempt > 1 {
		m.round.saw("deliveries after a failure with a planned time")
	}
	if event.RunAt[0] > event.At/1e6 {
		m.round.saw("deliveries before the planned time")
	}
	if m.staged {
		m.checkOrder(event)
	}
	m.taken[event.Serial] = event
	m.noteStart(event, rec)
	// The reports about earlier attempts must be over.
	rec.remove(func(_ int, run *command) bool { return run.unordered })
}

// targets returns the records that a command is about.
func (m *model) targets(event Event) []recordRef {
	if event.Command != "retire" {
		return event.Records
	}
	var refs []recordRef
	through := event.Records[0]
	for ref := range m.records {
		if ref.Producer == through.Producer && ref.Sequence <= through.Sequence {
			refs = append(refs, ref)
		}
	}
	return refs
}

func (m *model) called(event Event) {
	m.round.calls++
	m.round.saw("calls of " + event.Command)
	m.noteEnd(event)
	if event.Command == "submit" {
		m.startUsage(event)
	}
	targets := m.targets(event)
	// The store must show such a batch completely or not at all, also after a kill.
	whole := len(targets) > 1 && (event.Command == "submit" || event.Command == "ack")
	isNew := func(state recordState) bool { return state.kind == absent }
	var fresh []bool // The entry was certainly not stored before.
	for i, ref := range targets {
		rec := m.rec(ref)
		m.closure(ref, rec, event.Time)
		rec.note(event)
		switch event.Command {
		case "submit":
			whole = whole && every(rec.states, isNew) && len(rec.commands) == 0
			m.track(ref)
			fresh = append(fresh, len(rec.commands) == 0 && every(
				rec.states,
				func(state recordState) bool { return isNew(state) || state.kind == retired },
			))
		case "ack":
			whole = whole && every(rec.states, func(state recordState) bool {
				return state.kind == held && state.token == event.Tokens[i]
			})
		case "retrynow":
			m.startMove(event, rec)
		}
		m.producers[ref.Producer] = true
		if m.staged && !onlyReads(event.Command) {
			m.leaveLine(ref)
		}
		rec.forgetOld()
		run := &command{
			Event: event, index: i, batch: len(targets) > 1 || event.Command == "retire",
			unordered: event.Command == "handled",
		}
		if event.Command == "cancel" {
			m.startCancel(run, rec)
		}
		rec.commands = append(rec.commands, run)
		m.running[event.Serial] = run
	}

	m.checkChannels(event, event.Tokens)
	if whole {
		m.batches = append(m.batches, event)
	}
	switch event.Command {
	case "submit":
		m.startWatch(event, fresh)
	case "handled":
		m.reports[event.Serial] = event
		m.noteHandled(event)
	case "retire":
		through := event.Records[0]
		m.running[event.Serial] = &command{Event: event, known: m.knowsProducer(through.Producer)}
		m.round.maybeFloor[through.Producer] = append(
			m.round.maybeFloor[through.Producer], int64(through.Sequence),
		)
	}
}

// knowsProducer reports whether the store certainly has a producer and keeps it.
func (m *model) knowsProducer(producer int) bool {
	if _, retires := m.floors[producer]; retires {
		return true
	}
	if m.session.Retention > 0 {
		return false
	}
	isStored := func(state recordState) bool { return state.kind != absent }
	for ref, rec := range m.records {
		if ref.Producer == producer && every(rec.states, isStored) {
			return true
		}
	}
	return false
}

// forgetOld bounds the Unknown commands, because each one can double the number of states. A state
// keeps what a forgotten command did to it.
func (rec *recordModel) forgetOld() {
	if len(rec.commands) >= 14 {
		rec.remove(func(i int, _ *command) bool { return i < 6 })
	}
}

func (m *model) failureReported(event Event) {
	ref := event.Records[0]
	rec := m.rec(ref)
	m.closure(ref, rec, event.Time)
	rec.note(event)
	m.checkFailure(event)
	call, reported := m.reports[event.Serial]
	if !reported {
		return
	}
	delete(m.reports, event.Serial)
	failed := m.checkReport(call, event)
	index := slices.IndexFunc(rec.commands, func(run *command) bool {
		return run.Serial == event.Serial
	})
	if index < 0 {
		return // A later delivery already proved it.
	}
	m.keep(ref, rec, "OnFailure reports a stored failure", func(state *recordState) bool {
		counts := !state.kind.pending() || state.failed == failed
		return state.done&(1<<index) != 0 && counts &&
			(event.At == 0 || m.waits(call, event, state))
	})
	rec.remove(func(i int, _ *command) bool { return i == index })
}

// poolReturned requires that worker.Run has reported the result of every handler.
func (m *model) poolReturned(event Event) {
	m.round.covered["calls of OnAttempt compared"] += event.Attempt
	if event.Code != "" {
		m.cancels.partial = true
	}
	for serial, call := range m.reports {
		if call.Pool != event.Serial {
			continue
		}
		delete(m.reports, serial)
		m.countUnreported(call, event.Code == "")
		ref := call.Records[0]
		rec := m.rec(ref)
		index := slices.IndexFunc(rec.commands, func(run *command) bool { return run.Serial == serial })
		if event.Code != "" || index < 0 {
			continue
		}
		m.closure(ref, rec, event.Time)
		m.keep(ref, rec, "worker.Run returned nil", func(state *recordState) bool {
			return state.done&(1<<index) != 0
		})
		rec.remove(func(i int, _ *command) bool { return i == index })
	}
}

func (m *model) returned(event Event) {
	started := m.running[event.Serial]
	call := started.Event
	switch call.Command {
	case "submit":
		m.checkSubmit(event)
		m.checkRefusal(event)
		m.lineUp(call, event)
		refused := event.Decision == durable.NotApplied &&
			slices.Contains([]string{"stopped", "canceled", "maint"}, event.Code)
		if m.stopped > 0 && call.Time > m.stopped && !refused {
			m.fail("%v: a submission after StopAdmission returned decision=%d code=%q",
				call.Records, event.Decision, event.Code)
		}
	case "cancel":
		m.checkCancel(started, event)
	}
	m.refusedEnd(call, event)
	m.count(call, event)
	m.finishMove(event)
	delete(m.running, event.Serial)

	if event.Code == "maint" && !m.mayRefuse() {
		m.fail("%v: %s needed maintenance: %s", call.Records, call.Command, event.Text)
	}
	mayStop := m.closing || m.mayRefuse() || call.Command == "submit" && m.stopping > 0
	if event.Code == "stopped" && !mayStop {
		m.fail("%v: %s returned ErrStopped before anything stopped it: %s",
			call.Records, call.Command, event.Text)
	}
	why := fmt.Sprintf("%s returned decision=%d code=%q", call.Command, event.Decision, event.Code)
	switch event.Code {
	case "storage", "other", "invalid", "unsupported":
		m.fail("%v: %s: %s", call.Records, why, event.Text)
	}
	if call.Command == "retire" {
		m.retireReturned(call.Records[0], event.Decision)
	}

	targets := m.targets(call)
	refusal, refused := refusals[event.Code]
	// checkRefusal compares a refused submission with the limits.
	explained := refusal == refusedCapacity &&
		(call.Command == "submit" || call.Command == "retire" && !started.known)
	for _, ref := range targets {
		if m.settle(ref, call, event, why) {
			explained = true
		}
	}
	for _, ref := range targets {
		m.rec(ref).forgetOutcomes()
	}
	if refused && event.Decision == durable.NotApplied && !explained {
		m.fail("%v: %s, but no record explains it", call.Records, why)
	}

	m.noteEnding(call, event)
	if call.Command == "cancel" {
		seen := event
		seen.Records = call.Records
		m.checkChannels(seen, event.Tokens)
	}
}

func (m *model) retireReturned(through recordRef, decision durable.Decision) {
	producer, floor := through.Producer, int64(through.Sequence)
	if decision == durable.Applied {
		m.floors[producer] = max(m.floors[producer], floor)
	}
	possible := m.round.maybeFloor[producer]
	if i := slices.Index(possible, floor); decision != durable.Unknown && i >= 0 {
		m.round.maybeFloor[producer] = slices.Delete(possible, i, i+1)
	}
}

// settle keeps the states of one record in which its command has this result. It reports whether
// the record can be the reason of a refusal.
func (m *model) settle(ref recordRef, call, result Event, why string) (explains bool) {
	rec := m.rec(ref)
	m.closure(ref, rec, result.Time)
	noted := result
	noted.Command = call.Command
	rec.note(noted)
	index := slices.IndexFunc(rec.commands, func(run *command) bool {
		return run.Serial == result.Serial
	})
	if index < 0 {
		return false // A retirement of a record that appeared later.
	}
	bit := uint32(1) << index
	only := func(i int, _ *command) bool { return i == index }
	upTo := func(i int, run *command) bool { return i <= index && !run.unordered }
	refusal, refused := refusals[result.Code]
	switch {
	case result.Decision == durable.Unknown: // The command stays open, unless it changes nothing.
		if onlyReads(call.Command) {
			rec.remove(only)
		} else {
			rec.commands[index].unknownAt = result.Time
		}
	case result.Decision == durable.Applied:
		skipped := slices.ContainsFunc(result.Skips, func(skip Skip) bool { return skip.Record == ref })
		m.keep(ref, rec, why, func(state *recordState) bool {
			if state.done&bit == 0 {
				return false
			}
			if skipped {
				return state.outcome == absorbed
			}
			return state.outcome.succeeded() && m.confirms(rec.commands[index], result, state)
		})
		rec.remove(upTo)
		switch call.Command {
		case "record":
			m.checkBlocking(ref, rec, result.Blocking)
		case "drop", "cancel":
			m.countDropped(rec)
		}
	case refused:
		m.keep(ref, rec, why, func(state *recordState) bool {
			if state.done&bit == 0 {
				return false
			}
			explains = explains || state.outcome == refusal
			return state.outcome == refusal || state.outcome == refusedByOther
		})
		rec.remove(upTo)
	default: // The command never ran.
		m.keep(ref, rec, why, func(state *recordState) bool { return state.done&bit == 0 })
		rec.remove(only)
	}
	return explains
}

func onlyReads(command string) bool {
	return command == "lookup" || command == "record" || command == "payload"
}

// drainAwaits reports whether a drain waits for a record in this state at a time in ns.
func (m *model) drainAwaits(state recordState, at int64) bool {
	switch state.kind {
	case held:
		return true
	case ready, taken:
		return state.cancel == notCanceled && m.session.starts(state.limit)
	case scheduled:
		return m.session.starts(state.limit) &&
			(state.failed > 0 || state.due.exact && state.due.at < at/1e6)
	}
	return false
}

// checkDrained requires that nothing was left to run when a Receive returned ErrDrained, which it
// decided between two times. A command that returned Unknown before has taken effect by then, or
// never will.
func (m *model) checkDrained(from, to int64) {
	m.round.saw("calls of Receive that returned ErrDrained")
	for ref, rec := range m.records {
		m.closure(ref, rec, to)
		rec.remove(func(_ int, run *command) bool {
			return run.unknownAt != 0 && run.unknownAt < from
		})
		if rec.touched < from && len(rec.commands) == 0 {
			m.keep(ref, rec, "Receive returned ErrDrained", func(state *recordState) bool {
				return !m.drainAwaits(*state, from)
			})
		}
	}
}

func (rec *recordModel) forgetOutcomes() {
	states := map[recordState]struct{}{}
	for state := range rec.states {
		state.outcome, state.seen = noOutcome, observation{}
		states[state] = struct{}{}
	}
	rec.states = states
}

// confirms compares the details of a result. It sets what the result reveals about the state.
func (m *model) confirms(run *command, result Event, state *recordState) bool {
	call := run.Event
	switch call.Command {
	case "submit":
		index := slices.Index(result.Records, call.Records[run.index])
		if index < 0 {
			return state.outcome != repeated
		}
		return state.outcome == repeated &&
			state.seen.kind.status() == durable.StatusKind(result.Statuses[index])
	case "fail", "snooze", "release":
		if result.WasCanceled != (state.outcome == appliedCanceled) ||
			result.Dead != (state.outcome == appliedDead) {
			return false
		}
		if call.Command == "release" || state.outcome != applied {
			return result.At == 0 && m.attemptFits(call, result)
		}
		// Nothing else changes the record during the call.
		waits := state.kind == scheduled || result.At <= result.Time/1e6+1
		return waits && m.attemptFits(call, result) && m.waits(call, result, state)
	case "cancel":
		if result.Held != (state.outcome == appliedHeld) {
			return false
		}
		if state.cancel != notCanceled {
			state.cancel = cancelAnswered
		}
	case "lookup":
		return state.seen.kind.status() == durable.StatusKind(result.Statuses[0]) &&
			m.confirmsTimes(call.Records[0], result, state.seen)
	case "payload":
		return slices.Contains(result.Variants, int(state.seen.variant))
	case "record":
		return m.confirmsRecord(call.Records[0], result, state.seen)
	}
	return true
}

// attemptFits compares the number of the attempt that Fail reports.
func (m *model) attemptFits(call, result Event) bool {
	if call.Command != "fail" || result.WasCanceled && result.Attempt == 0 {
		return true
	}
	return result.Attempt == m.taken[call.Tokens[0]].Attempt
}

// waits compares when a record is due after a failure or a snooze, and gives the state that time.
func (m *model) waits(call, result Event, state *recordState) bool {
	now := result.Time/1e6 + 1
	due := dueAfter(call.Time/1e6, call.Delay, m.taken[call.Tokens[0]].Attempt)
	if !due.fits(result.At, now) {
		return false
	}
	if state.kind != scheduled {
		return true
	}
	fits := state.due.fits(result.At, now)
	state.due = exactly(result.At)
	return fits
}

// confirmsTimes compares the two times of a Status.
func (m *model) confirmsTimes(ref recordRef, result Event, seen observation) bool {
	accepted, finished := result.Times[0][0], result.Times[0][1]
	switch seen.kind {
	case absent, retired:
		return accepted == 0 && finished == 0
	case acked, dropped, expired:
		return m.acceptedFits(ref, accepted) &&
			seen.endedAt <= finished && finished <= result.Time/1e6+1
	}
	return m.acceptedFits(ref, accepted) && finished == 0
}

// acceptedFits compares a reported acceptance time with the one that the store holds.
func (m *model) acceptedFits(ref recordRef, reported int64) bool {
	stored, known := m.round.acceptedAt[ref]
	unclear := !known || m.session.Retention > 0 && m.submitted[ref] > 1
	return reported == stored || unclear && reported > 0
}

func (m *model) confirmsRecord(ref recordRef, result Event, seen observation) bool {
	shown := map[durable.RecordState][]kind{
		durable.RecordReady:     {ready, taken, held},
		durable.RecordScheduled: {scheduled},
		durable.RecordDead:      {dead},
		durable.RecordBlocked:   {blocked},
	}[durable.RecordState(result.Statuses[0])]
	if !slices.Contains(shown, seen.kind) {
		return false
	}
	state := recordState{kind: seen.kind, maximum: seen.maximum, freesKey: seen.freesKey}
	key := m.session.job(ref, 0).key
	fits := seen.failed == result.Statuses[1] && m.maximum(state) == result.Statuses[2] &&
		sameFailure(seen.failure, result.Statuses[3]) &&
		result.Priority == int(priorityOf(m.session.Priorities, ref)) &&
		result.FreesKey[0] == seen.freesKey && result.Stops[0] == state.stops(key) &&
		result.Canceled[0] == (seen.cancel != notCanceled) &&
		(!result.Blocking || key != "" && leads(state)) &&
		result.RunAt[0] == seen.runAt &&
		result.Limits[0] == int(seen.limit) && m.confirmsRecordTimes(ref, result, seen)
	return fits && (seen.kind == taken || result.Held == (seen.kind == held))
}

// confirmsRecordTimes compares the times of a Record. Since has ReadyAt, DueAt, and DeadAt, and
// only the one for the state of the record can be set.
func (m *model) confirmsRecordTimes(ref recordRef, result Event, seen observation) bool {
	accepted, failed, now := result.Times[0][0], result.Times[0][1], result.Time/1e6+1
	readyAt, dueAt, deadAt := result.Since[0], result.Since[1], result.Since[2]
	isReady := seen.kind == ready || seen.kind == taken || seen.kind == held
	fits := m.acceptedFits(ref, accepted) &&
		(readyAt != 0) == isReady && (dueAt != 0) == (seen.kind == scheduled) &&
		(deadAt != 0) == (seen.kind == dead) && (failed != 0) == (seen.failed > 0)
	// A step of the wall clock below clockStep can make the later time the smaller one.
	failedFits := failed == 0 || accepted-1 <= failed && failed <= now
	readyFits := readyAt == 0 || accepted-1 <= readyAt && seen.ready.fits(readyAt, now)
	switch seen.kind {
	case scheduled:
		fits = fits && seen.due.fits(dueAt, now)
	case dead:
		fits = fits && seen.endedAt <= deadAt && deadAt <= now
	}
	return fits && failedFits && readyFits
}

// sameFailure allows that a full database had no room for the text of an error.
func sameFailure(want, stored int) bool {
	return want == stored || stored == errNotStored && (want >= 0 || want == errOther)
}
