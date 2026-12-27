//go:build unix

package main

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// Skip is one element of SubmitResult.Skipped. Due is in ms, 0 for none.
type Skip struct {
	Record, Waiting recordRef
	Due             int64
}

// watch collects every state that the records of the same work or key can have had while one
// submission ran. The queue decided about the submission in one of these states.
type watch struct {
	Event
	until  int64  // when the call returned
	fresh  []bool // The entry was certainly not stored before.
	groups map[string]bool
	seen   map[recordRef]map[recordState]struct{}
}

// change is a version that a submission announced. The carrier must read it, unless it is dropped
// or expires.
type change struct {
	announced, carrier recordRef
	work               string
	version            uint64
}

// groups names the sets of records that can decide about each other.
func (m *model) groups(ref recordRef) []string {
	first, second := m.session.job(ref, 0), m.session.job(ref, 1)
	switch {
	case m.session.Jobs == 0:
		return nil
	case first.key != "":
		return []string{first.key}
	case !first.flagged:
		return nil
	}
	return []string{first.name(), second.name()}
}

func (m *model) track(ref recordRef) {
	for _, group := range m.rec(ref).groups {
		if m.live[group] == nil {
			m.live[group] = map[recordRef]struct{}{}
		}
		m.live[group][ref] = struct{}{}
	}
}

func (m *model) startWatch(event Event, fresh []bool) {
	watched := &watch{
		Event: event, fresh: fresh, groups: map[string]bool{},
		seen: map[recordRef]map[recordState]struct{}{},
	}
	for i, ref := range event.Records {
		if work := m.session.job(ref, event.Variants[i]); work.flagged {
			for _, group := range m.groups(ref) {
				watched.groups[group] = true
			}
		}
	}
	if len(watched.groups) == 0 {
		return
	}
	m.watches[event.Serial] = watched
	m.observeAll(watched, event.Time)
}

func (m *model) observeAll(watched *watch, at int64) {
	for group := range watched.groups {
		for ref := range m.live[group] {
			rec := m.rec(ref)
			if len(rec.commands) == 0 && !some(rec.states, isPending) {
				delete(m.live[group], ref) // Only another submission can change that.
				continue
			}
			m.closure(ref, rec, at)
		}
	}
}

func (m *model) observe(ref recordRef, rec *recordModel) {
	for _, watched := range m.watches {
		isWatched := func(group string) bool { return watched.groups[group] }
		if !slices.ContainsFunc(rec.groups, isWatched) {
			continue
		}
		if watched.seen[ref] == nil {
			watched.seen[ref] = map[recordState]struct{}{}
		}
		for state := range rec.states {
			// The other fields do not matter here, and would only make more states.
			watched.seen[ref][recordState{
				kind: state.kind, variant: state.variant, failed: state.failed,
				maximum: state.maximum, dueAt: state.dueAt, exact: state.exact,
				spent: state.spent, limit: state.limit, leaves: state.leaves,
			}] = struct{}{}
		}
	}
}

// wanted is an entry for which a submission looks for equal work.
type wanted struct {
	ref     recordRef
	variant int
	limit   limitID
	leaves  bool
	maximum int
}

func (w *watch) wanted(i int) wanted {
	return wanted{
		ref: w.Records[i], variant: w.Variants[i], limit: limitID(w.Limits[i]),
		leaves: w.Leave[i], maximum: w.Maximums[i],
	}
}

// refusal says why a record in one state cannot take the place of an entry, or returns "".
func (m *model) refusal(ref recordRef, state recordState, entry wanted) string {
	have, want := m.session.job(ref, int(state.variant)), m.session.job(entry.ref, entry.variant)
	switch {
	case !state.kind.pending():
		return "not pending"
	case have.number != want.number || have.key != want.key || !have.flagged:
		return "other work"
	case state.limit != entry.limit:
		return "with another limit"
	case state.maximum != entry.maximum:
		return "with another maximum"
	case state.leaves != entry.leaves:
		return "with another choice to leave the key"
	case state.kind == held || state.kind == taken:
		return "held"
	case state.kind == dead:
		return "dead"
	case state.spent:
		return "without the flag after a failure"
	case priorityOf(m.session.Priorities, ref) < priorityOf(m.session.Priorities, entry.ref):
		return "less urgent"
	}
	return ""
}

// checkSubmit compares what a submission skipped and stored with the states that were possible.
func (m *model) checkSubmit(event Event) {
	watched := m.watches[event.Serial]
	if watched == nil {
		if len(event.Skips) > 0 {
			m.fail("%v: skipped %v without the flag", m.running[event.Serial].Records, event.Skips)
		}
		return
	}
	m.observeAll(watched, event.Time)
	delete(m.watches, event.Serial)
	watched.until = event.Time
	m.round.saw(fmt.Sprintf("submissions with code=%q", event.Code))
	if event.Decision == durable.Unknown {
		for i, ref := range watched.Records {
			if m.session.job(ref, watched.Variants[i]).flagged {
				m.maybeSkips++
			}
		}
	}
	if event.Code == "unknownlimit" && len(watched.Records) == 1 && watched.fresh[0] {
		m.round.saw("unknown limits without equal waiting work")
		m.checkStored(watched, 0, batch{})
	}
	if event.Decision != durable.Applied {
		if len(event.Skips) > 0 {
			m.fail("%v: skipped %v with code=%q", watched.Records, event.Skips, event.Code)
		}
		return
	}
	m.skips += len(event.Skips)

	left := event.Skips
	stored := batch{
		last: map[string]int{}, unsure: map[string]bool{}, skipped: map[recordRef]bool{},
	}
	for i, ref := range watched.Records {
		work := m.session.job(ref, watched.Variants[i])
		announced := change{
			announced: ref, carrier: ref, work: work.name(), version: watched.Versions[i],
		}
		if len(left) > 0 && left[0].Record == ref {
			skip := left[0]
			left = left[1:]
			stored.skipped[ref] = true
			if !work.flagged {
				m.fail("%v: skipped without the flag", ref)
				return
			}
			m.checkSkip(watched, i, skip, stored)
			announced.carrier = skip.Waiting
			m.require(announced)
			continue
		}
		if work.flagged && watched.fresh[i] {
			m.checkStored(watched, i, stored)
			m.require(announced)
		}
		stored.add(watched, i, work)
	}
	if len(left) > 0 {
		m.fail("%v: Skipped is not in the order of the batch: %v", watched.Records, event.Skips)
	}
}

// batch knows which earlier entries of the same batch were stored.
type batch struct {
	last    map[string]int  // by job.line
	unsure  map[string]bool // An entry that may be a repeated one followed.
	skipped map[recordRef]bool
}

func (b batch) add(watched *watch, i int, work job) {
	if work.key == "" && !work.flagged {
		return
	}
	line := work.line(limitID(watched.Limits[i]), watched.Maximums[i])
	if watched.fresh[i] {
		// Without a key, a later stored one is more urgent, because it was not skipped.
		b.last[line], b.unsure[line] = i, false
		return
	}
	b.unsure[line] = true
}

// line names the entries of a batch among which only the last stored one can make a later one
// redundant.
func (j job) line(limit limitID, maximum int) string {
	if j.key != "" {
		return j.key
	}
	return fmt.Sprintf("%s/%s/%d", j.name(), limit, maximum)
}

// earlier returns the last entry that the batch stored before i in the same line.
func (b batch) earlier(work job, want wanted) (index int, found, unsure bool) {
	line := work.line(want.limit, want.maximum)
	index, found = b.last[line]
	return index, found, b.unsure[line]
}

func (m *model) absorbs(watched *watch, earlier, later int) bool {
	have := watched.wanted(earlier)
	state := recordState{
		kind: ready, variant: uint8(have.variant), limit: have.limit,
		maximum: have.maximum, leaves: have.leaves,
	}
	return m.refusal(have.ref, state, watched.wanted(later)) == ""
}

func (m *model) checkSkip(watched *watch, i int, skip Skip, stored batch) {
	ref, variant, want := watched.Records[i], watched.Variants[i], watched.wanted(i)
	name := fmt.Sprintf("%v was skipped because of %v", ref, skip.Waiting)
	m.round.saw("skips")
	if m.session.job(ref, variant).key != "" {
		m.round.saw("skips with a key")
	}
	at := slices.Index(watched.Records, skip.Waiting)
	// A later entry can repeat a record that waits, and an earlier one was then not skipped.
	if at >= i && watched.fresh[at] || stored.skipped[skip.Waiting] {
		m.fail("%s, which is not an earlier stored entry of the batch %v", name, watched.Records)
		return
	}
	if at >= 0 && watched.fresh[at] {
		m.round.saw("skips within a batch")
	}

	states := watched.seen[skip.Waiting]
	fits := func(state recordState) bool {
		if m.refusal(skip.Waiting, state, want) != "" {
			return false
		}
		if state.kind == scheduled {
			return skip.Due == state.dueAt || !state.exact && skip.Due > state.dueAt
		}
		return skip.Due == 0
	}
	if !some(states, fits) {
		m.fail("%s (due %d), but the model allows only %s%s",
			name, skip.Due, m.reasons(skip.Waiting, states, want), m.history(skip.Waiting))
		return
	}
	if work := m.session.job(ref, variant); work.key != "" {
		m.checkSkipWithKey(watched, i, skip, stored, name)
		return
	}
	for other, states := range watched.seen {
		sooner := func(state recordState) bool {
			isSooner := state.kind != scheduled || state.exact && state.dueAt < skip.Due
			return isSooner && m.refusal(other, state, want) == ""
		}
		if skip.Due > 0 && every(states, sooner) {
			m.fail("%s, which is due at %d, but %v waited and is due earlier: %s",
				name, skip.Due, other, m.reasons(other, states, want))
			return
		}
	}
}

// checkSkipWithKey requires that the waiting record was the last one of its key.
func (m *model) checkSkipWithKey(
	watched *watch,
	i int,
	skip Skip,
	stored batch,
	name string,
) {
	want := watched.wanted(i)
	work := m.session.job(want.ref, want.variant)
	earlier, found, unsure := stored.earlier(work, want)
	if found && !unsure && watched.Records[earlier] != skip.Waiting {
		m.fail("%s, but the batch stored %v of the same key before it",
			name, watched.Records[earlier])
	}
	for other, states := range watched.seen {
		if m.session.job(other, 0).key != work.key || m.inBatch(watched, other) {
			continue
		}
		later := m.certainlyLater(other, skip.Waiting, watched.Time, watched.until)
		if later && every(states, inLine) {
			m.fail("%s, but %v is a later pending record of the key %s: %s%s",
				name, other, work.key, m.reasons(other, states, want), m.history(other))
			return
		}
	}
}

// inBatch reports whether the submission itself stored ref.
func (m *model) inBatch(watched *watch, ref recordRef) bool {
	i := slices.Index(watched.Records, ref)
	return i >= 0 && watched.fresh[i]
}

// checkStored requires that nothing certainly waited that made entry i redundant.
func (m *model) checkStored(watched *watch, i int, stored batch) {
	ref, variant, want := watched.Records[i], watched.Variants[i], watched.wanted(i)
	work := m.session.job(ref, variant)
	m.round.saw("entries stored with the flag")
	earlier, found, unsure := stored.earlier(work, want)
	if found && !unsure && m.absorbs(watched, earlier, i) {
		m.fail("%v was stored, but the batch stored the equal %v before it",
			ref, watched.Records[earlier])
		return
	}
	if work.key != "" && (found || unsure) {
		return
	}
	for other, states := range watched.seen {
		if other == ref || m.inBatch(watched, other) {
			continue
		}
		m.countRefusal(other, states, want)
		waits := func(state recordState) bool { return m.refusal(other, state, want) == "" }
		if every(states, waits) && (work.key == "" || m.certainlyLast(watched, other, work.key)) {
			m.fail("%v was stored, but the equal %v waited: %s%s",
				ref, other, m.reasons(other, states, want), m.history(other))
			return
		}
	}
}

func (m *model) certainlyLast(watched *watch, ref recordRef, key string) bool {
	for other, states := range watched.seen {
		if other == ref || m.session.job(other, 0).key != key || m.inBatch(watched, other) {
			continue
		}
		if some(states, inLine) && !m.certainlyLater(ref, other, watched.Time, watched.until) {
			return false
		}
	}
	return true
}

// countRefusal shows how often each rule certainly decided, so that a run without it is noticed.
func (m *model) countRefusal(ref recordRef, states map[recordState]struct{}, entry wanted) {
	reasons := map[string]bool{}
	reason := ""
	for state := range states {
		reason = m.refusal(ref, state, entry)
		reasons[reason] = true
	}
	switch reason {
	case "", "other work", "not pending":
		return
	}
	if len(reasons) == 1 {
		m.round.saw("stored beside a record that was " + reason)
	}
}

func (m *model) reasons(
	ref recordRef,
	states map[recordState]struct{},
	entry wanted,
) string {
	var all []string
	for state := range states {
		why := cmp.Or(m.refusal(ref, state, entry), "waits")
		all = append(all, fmt.Sprintf("{%v variant=%d failed=%d maximum=%d dueAt=%d: %s}",
			state.kind, state.variant, state.failed, state.maximum, state.dueAt, why))
	}
	slices.Sort(all)
	return fmt.Sprintf(
		"%v priority %v, wanted %v priority %v, %s",
		m.session.job(ref, 0), priorityOf(m.session.Priorities, ref),
		m.session.job(entry.ref, entry.variant), priorityOf(m.session.Priorities, entry.ref),
		strings.Join(all[:min(len(all), 8)], " "),
	)
}

func (m *model) require(announced change) {
	if m.rec(announced.carrier).read[announced.work] >= announced.version {
		m.round.saw("changes followed")
		return
	}
	m.changes = append(m.changes, announced)
}

// attempted notes the version that an attempt read when it started.
func (m *model) attempted(ref recordRef, work string, version uint64) {
	rec := m.rec(ref)
	if rec.read == nil {
		rec.read = map[string]uint64{}
	}
	rec.read[work] = max(rec.read[work], version)
	m.forgetReplaced(ref, work)
	m.changes = slices.DeleteFunc(m.changes, func(announced change) bool {
		done := announced.carrier == ref && announced.work == work && announced.version <= version
		if done {
			m.round.saw("changes followed")
		}
		return done
	})
}

// forgetReplaced drops the changes of an earlier record with the same ID. Only new work can have
// another content, so the earlier record had been dropped or had expired, and its receipt was gone.
func (m *model) forgetReplaced(ref recordRef, work string) {
	m.changes = slices.DeleteFunc(m.changes, func(announced change) bool {
		replaced := announced.carrier == ref && announced.work != work
		if replaced {
			m.round.saw("changes whose record was replaced")
		}
		return replaced
	})
}

// acknowledged requires that ref left no change behind.
func (m *model) acknowledged(ref recordRef) {
	for _, announced := range m.changes {
		if announced.carrier == ref {
			m.fail("missed change: %v of %s announced version %d and relied on %v, "+
				"which was acknowledged and read only version %d%s",
				announced.announced, announced.work, announced.version, ref,
				m.rec(ref).read[announced.work], m.history(ref))
			return
		}
	}
}

// checkChanges looks at the changes that no attempt followed yet.
func (m *model) checkChanges(store *storeCopy) {
	m.changes = slices.DeleteFunc(m.changes, func(announced change) bool {
		stored, exists := store.records[announced.carrier]
		work := m.session.job(announced.carrier, max(stored.variant, 0))
		switch {
		case exists && work.name() != announced.work:
			m.round.saw("changes whose record was replaced")
			return true
		case !exists: // The receipt is gone, and a result in the log would have shown an Ack.
			m.round.saw("changes unclear")
			return true
		case stored.state == storedDropped || stored.state == storedExpired:
			m.round.saw("changes dropped or expired")
			return true
		case stored.state == storedAcked:
			m.acknowledged(announced.carrier)
		}
		return false
	})
}

// countChanges shows what holds back the changes that nothing followed at the end of a round.
func (m *model) countChanges(store *storeCopy) {
	for _, announced := range m.changes {
		stored := store.records[announced.carrier]
		m.round.saw(fmt.Sprintf("changes at the end whose record is %v",
			m.stateOf(announced.carrier, stored).kind))
	}
}

// checkSkipCount compares Outcomes.Skipped of a session with its results.
func (m *model) checkSkipCount(counted int) {
	if counted < m.skips || counted > m.skips+m.maybeSkips {
		m.fail("Outcomes.Skipped is %d, but the results list %d skipped entries and %d are unknown",
			counted, m.skips, m.maybeSkips)
	}
	m.round.saw("sessions with a checked count of skipped entries")
}
