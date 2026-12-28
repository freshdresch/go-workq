//go:build unix

package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// kind is the part of a state that decides which commands succeed.
type kind uint8

const (
	absent kind = iota
	ready
	taken // acquired by a Receive whose result is not logged yet
	held
	scheduled
	blocked // behind an earlier record of its key
	dead
	acked
	dropped
	expired
	retired
)

func (k kind) String() string {
	return [...]string{
		"absent", "ready", "taken", "held", "scheduled", "blocked",
		"dead", "acked", "dropped", "expired", "retired",
	}[k]
}

func (k kind) pending() bool { return k >= ready && k <= dead }

// status is what Lookup and Inspect report.
func (k kind) status() durable.StatusKind {
	switch k {
	case absent:
		return durable.StatusAbsent
	case dead:
		return durable.StatusDead
	case acked:
		return durable.StatusAcknowledged
	case dropped:
		return durable.StatusDropped
	case expired:
		return durable.StatusExpired
	case retired:
		return durable.StatusRetired
	}
	return durable.StatusPending
}

// dueTime is when a scheduled record is due, in ms. Unless it is exact, at is only the earliest
// time, and the latest one is delay after the moment at which the queue shows it.
type dueTime struct {
	at, delay int64
	exact     bool
}

func exactly(at int64) dueTime { return dueTime{at: at, exact: true} }

// fits reports whether the queue can show a due time at a time now.
func (d dueTime) fits(shown, now int64) bool {
	return shown == d.at || !d.exact && d.at < shown && shown <= now+d.delay
}

// recordState is one state that a record can be in.
type recordState struct {
	kind    kind
	variant uint8 // of the content
	failed  int
	maximum int // as stored, 0 for the one of the session
	due     dueTime
	// ready is Record.ReadyAt, for a blocked record a time before it, and otherwise zero.
	ready    dueTime
	endedAt  int64 // when it died or finished at the earliest, in ms
	token    int32 // of the attempt that holds or acknowledged it
	failure  int   // errorNumber of the last one
	spent    bool  // It lost the flag SkipIfWaiting through a failure.
	limit    limitID
	freesKey bool  // FreeSerialKeyWhenDead, and false without a key
	runAt    int64 // Record.RunAt in ms, 0 for none
	// cancel can be set in the state ready, which means that nobody holds the record anymore. It then
	// does not start, and the next Open drops it.
	cancel cancelMark

	done    uint32 // a bit for each of the record's open commands that took effect
	outcome outcome
	seen    observation
}

// outcome is what the last command that took effect must return.
type outcome uint8

const (
	noOutcome outcome = iota
	applied
	appliedDead
	appliedHeld     // a Cancel that left the record to its holder
	appliedCanceled // the end of an attempt whose record was canceled
	repeated        // a submission of a record that the queue had, or a Drop of one that had ended
	absorbed        // skipped, because equal work waits
	refusedByOther  // because of another record of the command
	refusedConflict
	refusedStale
	refusedRetired
	refusedNotFound
	refusedCapacity
	refusedLimit
)

var refusals = map[string]outcome{
	"conflict":     refusedConflict,
	"stale":        refusedStale,
	"retired":      refusedRetired,
	"notfound":     refusedNotFound,
	"capacity":     refusedCapacity,
	"unknownlimit": refusedLimit,
}

func (o outcome) succeeded() bool { return o >= applied && o <= repeated }

// observation is the state that a lookup saw.
type observation struct {
	kind     kind
	variant  uint8
	failed   int
	maximum  int
	due      dueTime
	ready    dueTime
	endedAt  int64
	failure  int
	limit    limitID
	freesKey bool
	runAt    int64
	cancel   cancelMark
}

// command is one that may not have taken effect yet, for one of its records.
type command struct {
	Event
	index     int  // of the record in the command
	unordered bool // The report of a handler, which worker.Run sends at any later time.
	batch     bool
	unknownAt int64 // when it returned Unknown, or 0
	alone     bool  // a Cancel of a held record that no other one can have canceled
	known     bool  // a RetireThrough of a producer that the store certainly has
}

type recordModel struct {
	states   map[recordState]struct{}
	commands []*command
	history  []Event
	groups   []string
	canceled bool  // There was a Cancel.
	size     int64 // of the payload
	touched  int64 // the time of the last event about it
}

// model holds every state that each record can be in. It learns from the log of a session and then
// from the store.
type model struct {
	round      *round
	session    *Session
	violations []string
	records    map[recordRef]*recordModel
	ofKey      map[string][]recordRef
	floors     map[int]int64 // by producer, -1 for none

	started     bool
	staged      bool  // Only one goroutine still uses the queue.
	openedAt    int64 // when the session began to open the store
	inflight    int   // calls of Receive and worker.Run
	receiveStop bool
	running     map[int32]*command
	taken       map[int32]Event // of kind "got", by token
	reports     map[int32]Event // the results of handlers that worker.Run has not confirmed yet
	outcomes    outcomeCounts
	usages      map[int32]*usage // of the submissions that run
	producers   map[int]bool     // that can have a receipt or a floor
	pages       int64            // that the database can use, without the reserve
	order       order

	// StopAdmission ran between stopping and stopped, and StopDelivery ended at undelivered. They are
	// 0 without such a call.
	stopping, stopped, undelivered int64
	closing, stopsDelivery         bool    // Close, Abort, or StopDelivery began.
	batches                        []Event // that must be applied to all of their records or to none

	watches   map[int32]*watch
	live      map[string]map[recordRef]struct{} // records that can be pending, by group
	submitted map[recordRef]int                 // by this session, or stored before it

	starts    map[int32]*limitedStart // of this session, by token
	receiving map[int32]int64         // when each call that has not returned began
	unseen    []*limitedStart

	moving map[int32]certainMove // by command
	moved  []certainMove

	cancels cancels
}

func newModel(r *round) *model {
	return &model{
		round: r, records: map[recordRef]*recordModel{}, ofKey: map[string][]recordRef{},
		floors: map[int]int64{}, running: map[int32]*command{}, taken: map[int32]Event{},
		reports: map[int32]Event{}, usages: map[int32]*usage{}, watches: map[int32]*watch{},
		live: map[string]map[recordRef]struct{}{}, starts: map[int32]*limitedStart{},
		receiving: map[int32]int64{}, moving: map[int32]certainMove{}, cancels: newCancels(),
		order: newOrder(), outcomes: newOutcomeCounts(),
	}
}

func (m *model) fail(format string, args ...any) {
	if len(m.violations) < 12 {
		m.violations = append(m.violations, fmt.Sprintf(format, args...))
	}
}

func (m *model) rec(ref recordRef) *recordModel {
	if rec := m.records[ref]; rec != nil {
		return rec
	}
	initial := absent
	if floor, ok := m.floors[ref.Producer]; ok && int64(ref.Sequence) <= floor {
		initial = retired
	}
	rec := &recordModel{
		states: map[recordState]struct{}{{kind: initial}: {}}, groups: m.groups(ref),
	}
	for _, floor := range m.round.maybeFloor[ref.Producer] {
		if int64(ref.Sequence) <= floor {
			rec.states[recordState{kind: retired}] = struct{}{}
		}
	}
	m.records[ref] = rec
	if key := m.session.job(ref, 0).key; key != "" {
		m.ofKey[key] = append(m.ofKey[key], ref)
	}
	return rec
}

func (m *model) countSubmissions(before *storeCopy, events []Event) {
	m.submitted = map[recordRef]int{}
	for ref := range before.records {
		m.submitted[ref]++
	}
	for _, event := range events {
		if event.Kind != "op" || event.Command != "submit" {
			continue
		}
		for _, ref := range event.Records {
			m.submitted[ref]++
		}
	}
}

// maximum returns after how many failed attempts a record is dead.
func (m *model) maximum(state recordState) int {
	const defaultMaximum = 25
	return cmp.Or(state.maximum, m.session.MaxAttempts, defaultMaximum)
}

// mayRefuse reports whether the session can come to need maintenance.
func (m *model) mayRefuse() bool { return m.session.Runtime.SQLite.WALRefusal < 64<<20 }

func every(states map[recordState]struct{}, ok func(recordState) bool) bool {
	return len(states) > 0 && !some(states, func(state recordState) bool { return !ok(state) })
}

func some(states map[recordState]struct{}, ok func(recordState) bool) bool {
	for state := range states {
		if ok(state) {
			return true
		}
	}
	return false
}

func isPending(state recordState) bool { return state.kind.pending() }

// closure adds every state that the background and the open commands can have caused by now.
func (m *model) closure(ref recordRef, rec *recordModel, at int64) {
	defer m.observe(ref, rec)
	defer m.noteCanceled(rec)
	now := at/1e6 + 1
	left := slices.Collect(maps.Keys(rec.states))
	for len(left) > 0 {
		if len(rec.states) > 5000 {
			m.fail("%v: the model has too many states", ref)
			return
		}
		state := left[len(left)-1]
		left = left[:len(left)-1]
		var nexts []recordState
		if m.started {
			nexts = m.background(state, now)
		}
		for i := range rec.commands {
			if rec.canRun(state, i) {
				nexts = append(nexts, m.runCommand(rec.commands[i], 1<<i, state, now)...)
			}
		}
		for _, next := range nexts {
			if _, known := rec.states[next]; !known {
				rec.states[next] = struct{}{}
				left = append(left, next)
			}
		}
	}
}

func (m *model) closureAll(at int64) {
	for ref, rec := range m.records {
		m.closure(ref, rec, at)
	}
}

// background returns what the queue can do to a record without a command.
func (m *model) background(state recordState, now int64) []recordState {
	next := state
	switch state.kind {
	case scheduled:
		if state.due.at <= now {
			next.kind, next.due, next.ready.at = ready, dueTime{}, state.due.at
			return []recordState{next}
		}
	case blocked: // checkSerial and checkKeys require that the head ended first.
		var nexts []recordState
		if state.due.at > 0 { // The promotion can come before the due time, although now is later.
			next.kind, next.due.exact, next.ready = scheduled, true, dueTime{}
			nexts = append(nexts, next)
		}
		if state.due.at <= now {
			next.kind, next.due = ready, dueTime{}
			next.ready.at = max(state.ready.at, state.due.at)
			nexts = append(nexts, next)
		}
		return nexts
	case ready:
		receives := m.inflight > 0 || m.receiveStop
		if receives && m.session.starts(state.limit) && state.cancel == notCanceled {
			next.kind = taken
			return []recordState{next}
		}
	case taken:
		return m.untaken(state)
	case dead:
		keep := m.session.DeadRetention.Milliseconds()
		if m.session.DeadRetention >= 0 && state.endedAt+keep <= now {
			return []recordState{state.ended(expired, state.endedAt+keep)}
		}
	case acked, dropped, expired:
		keep := m.session.Retention.Milliseconds()
		if keep > 0 && state.endedAt+keep <= now {
			return []recordState{{done: state.done, outcome: state.outcome, seen: state.seen}}
		}
	}
	return nil
}

// untaken returns what becomes of a record that no caller gets.
func (m *model) untaken(state recordState) []recordState {
	var nexts []recordState
	if state.cancel != notCanceled && m.session.Worker { // Run does not call its handler.
		nexts = append(nexts, state.ended(dropped, m.openedAt/1e6))
		if !m.mayRefuse() && !m.receiveStop {
			return nexts
		}
	}
	if m.receiveStop || m.session.Worker { // Run gives back what no handler saw.
		state.kind = ready
		nexts = append(nexts, state)
	}
	return nexts
}

// ended keeps of a state only what a receipt has, and what the open commands need.
func (s recordState) ended(kind kind, at int64) recordState {
	return recordState{
		kind: kind, variant: s.variant, endedAt: at,
		done: s.done, outcome: s.outcome, seen: s.seen,
	}
}

// canRun reports whether an open command can take effect next. Ordered ones keep their order.
func (rec *recordModel) canRun(state recordState, index int) bool {
	if state.done&(1<<index) != 0 {
		return false
	}
	if rec.commands[index].unordered {
		return true
	}
	for i, earlier := range rec.commands[:index] {
		if !earlier.unordered && state.done&(1<<i) == 0 {
			return false
		}
	}
	return true
}

func (m *model) runCommand(run *command, bit uint32, state recordState, now int64) []recordState {
	if run.unordered { // Nobody asks for its outcome before "ran", which needs only the bit.
		nexts := m.handled(run, state, now)
		for i := range nexts {
			nexts[i].done |= bit
			nexts[i].outcome, nexts[i].seen = state.outcome, state.seen
		}
		return nexts
	}

	state.seen = observation{}
	nexts := m.apply(run, state, now)
	if m.mayRefuse() { // Maintenance refuses a command that its caller gave up on.
		state.outcome = noOutcome
		nexts = append(nexts, state)
	}
	for i := range nexts {
		nexts[i].done |= bit
	}
	return nexts
}

// handled applies what worker.Run reports for a handler.
func (m *model) handled(run *command, state recordState, now int64) []recordState {
	how, text, _ := strings.Cut(run.Text, "|")
	names := []string{how}
	if how == "failorrelease" {
		names = []string{"fail", "release"}
	}
	if m.mayRefuse() {
		names = append(names, "release") // In maintenance, Run releases what it cannot report.
	}
	var nexts []recordState
	for _, name := range names {
		report := *run
		report.Command, report.Text = name, text
		for _, next := range m.apply(&report, state, now) {
			if next.outcome.succeeded() {
				nexts = append(nexts, next)
			}
		}
	}
	return nexts
}

func (rec *recordModel) describe() string {
	var text strings.Builder
	shown := 0
	for state := range rec.states {
		if shown++; shown > 6 {
			text.WriteString("\n    ...")
			break
		}
		fmt.Fprintf(&text, "\n    {%v variant=%d failed=%d maximum=%d dueAt=%d exact=%t "+
			"readyAt=%d exact=%t endedAt=%d token=%d failure=%d spent=%t limit=%v freesKey=%t "+
			"runAt=%d cancel=%d done=%b outcome=%d}",
			state.kind, state.variant, state.failed, state.maximum, state.due.at, state.due.exact,
			state.ready.at, state.ready.exact, state.endedAt, state.token, state.failure,
			state.spent, state.limit, state.freesKey, state.runAt, state.cancel, state.done,
			state.outcome)
	}
	return text.String()
}

// keep drops the states that fits refuses, and reports a violation if none is left. It may change
// the states that it keeps.
func (m *model) keep(ref recordRef, rec *recordModel, why string, fits func(*recordState) bool) {
	kept := map[recordState]struct{}{}
	for state := range rec.states {
		if fits(&state) {
			kept[state] = struct{}{}
		}
	}
	if len(kept) == 0 {
		m.fail("%v: %s, but the model allows only %s%s", ref, why, rec.describe(), m.history(ref))
		return
	}
	rec.states = kept
}

// remove forgets the commands that gone selects. The outcome of a running one stays.
func (rec *recordModel) remove(gone func(i int, run *command) bool) {
	var kept []*command
	var bits []int
	for i, run := range rec.commands {
		if !gone(i, run) {
			kept, bits = append(kept, run), append(bits, i)
		}
	}
	states := map[recordState]struct{}{}
	for state := range rec.states {
		done := uint32(0)
		for to, from := range bits {
			done |= state.done >> from & 1 << to
		}
		state.done = done
		states[state] = struct{}{}
	}
	rec.commands, rec.states = kept, states
}

func (rec *recordModel) note(event Event) {
	const most = 12
	rec.touched = event.Time
	rec.history = append(rec.history, event)
	if len(rec.history) > most {
		rec.history = slices.Delete(rec.history, 0, 1)
	}
}

func (m *model) history(ref recordRef) string {
	text := "\n    history:"
	for _, event := range m.rec(ref).history {
		event.Records = nil // It can be a long batch.
		line, err := json.Marshal(event)
		if err != nil {
			line = []byte(err.Error())
		}
		text += "\n    " + string(line)
	}
	return text
}
