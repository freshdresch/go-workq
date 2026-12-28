//go:build unix

package main

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// limitedStart is one attempt of a record with a limit. The queue chose it between from and to.
// Without peek, these are the times before and after the Receive, and with it, both are the time
// that the queue reports.
type limitedStart struct {
	ref      recordRef
	limit    limitID
	from, to int64
	exact    bool
	// ended is when the first call that can have ended the attempt began, or 0. The place was free
	// only later.
	ended   int64
	endedBy int32
}

func (m *model) noteStart(event Event, rec *recordModel) {
	limits := map[limitID]bool{}
	for state := range rec.states {
		limits[state.limit] = true
	}
	if len(limits) != 1 {
		m.round.saw("starts with an unclear limit")
		return
	}
	for id := range limits {
		if id != noLimit {
			m.starts[event.Serial] = &limitedStart{
				ref: event.Records[0], limit: id, from: event.Began, to: event.At,
			}
		}
	}
}

func (m *model) noteSince(event Event) {
	begun := m.starts[event.Serial]
	if begun == nil {
		return
	}
	slack := m.round.clock.slack()
	if event.At < begun.from-slack || event.At > begun.to+slack {
		m.fail("%v: HeldSince is %d, but the Receive ran from %d to %d",
			begun.ref, event.At, begun.from, begun.to)
		return
	}
	begun.from, begun.to, begun.exact = event.At, event.At, true
}

func (m *model) noteEnd(event Event) {
	for _, token := range event.Tokens {
		if begun := m.starts[token]; begun != nil && begun.ended == 0 {
			begun.ended, begun.endedBy = event.Time, event.Serial
		}
	}
}

// refusedEnd keeps the attempts held whose end the queue certainly refused.
func (m *model) refusedEnd(call, result Event) {
	if result.Decision != durable.NotApplied {
		return
	}
	for _, token := range call.Tokens {
		if begun := m.starts[token]; begun != nil && begun.endedBy == call.Serial {
			begun.ended, begun.endedBy = 0, 0
		}
	}
}

// noteUnseen adds a start that the store holds and that no Receive returned before the session
// ended. It used a turn of the rate too.
func (m *model) noteUnseen(ref recordRef, id limitID, at int64) {
	if id == noLimit || len(m.receiving) == 0 {
		return
	}
	from := at
	for _, began := range m.receiving {
		from = min(from, began)
	}
	m.unseen = append(m.unseen, &limitedStart{ref: ref, limit: id, from: from, to: at})
	m.round.saw("starts that only the store shows")
}

// checkBounds runs after each session.
func (m *model) checkBounds() {
	for _, limit := range m.session.Limits {
		id := limitNamed(limit.Name)
		var begun []*limitedStart
		for _, each := range m.starts {
			if each.limit != id {
				continue
			}
			begun = append(begun, each)
			if each.exact {
				m.round.saw("starts with a reported time")
			}
		}
		m.round.covered["starts with a limit"] += len(begun)
		if limit.MaxRunning > 0 {
			m.checkRunning(limit, begun)
		}
		if limit.Starts == 0 {
			continue
		}
		for _, each := range m.unseen {
			if each.limit == id {
				begun = append(begun, each)
			}
		}
		known := len(m.round.rated[id])
		m.round.rated[id] = append(m.round.rated[id], begun...)
		m.checkRate(limit, m.round.rated[id], known)
	}
	clear(m.starts)
	clear(m.receiving)
	m.unseen = nil
}

// checkRunning counts the attempts that were certainly held when each one was certainly held.
func (m *model) checkRunning(limit durable.Limit, begun []*limitedStart) {
	most := 0
	for _, late := range begun {
		var together []*limitedStart
		for _, each := range begun {
			stillHeld := each.ended == 0 || each.ended > late.to
			if each.to <= late.to && stillHeld {
				together = append(together, each)
			}
		}
		most = max(most, len(together))
		if len(together) > int(limit.MaxRunning) {
			m.fail("limit %+v: %d records were held at %d: %s",
				limit, len(together), late.to, describeStarts(together))
			return
		}
	}
	if most == int(limit.MaxRunning) {
		m.round.saw("times that a session reached MaxRunning")
	}
}

// checkRate counts, for every span from the beginning of one interval to the end of another, the
// starts whose intervals lie inside, because those certainly happened in it. The first known
// starts were checked against each other after an earlier session.
func (m *model) checkRate(limit durable.Limit, all []*limitedStart, known int) {
	if len(all) == known {
		return
	}
	interval, slack := limitInterval(limit), m.round.clock.slack()
	newest := all[known].to
	for _, each := range all[known:] {
		newest = min(newest, each.to)
	}
	byEnd := slices.Clone(all)
	slices.SortFunc(byEnd, func(a, b *limitedStart) int { return cmp.Compare(a.to, b.to) })
	reached := false
	for _, opening := range all {
		var inside []*limitedStart
		for _, each := range byEnd {
			if each.from < opening.from {
				continue
			}
			inside = append(inside, each)
			if each.to < newest {
				continue
			}
			span := each.to - opening.from
			allowed := int(limit.Burst) + int((span+slack)/interval)
			if len(inside) > allowed {
				m.fail("limit %+v: %d starts within %v, but at most %d are allowed: %s",
					limit, len(inside), time.Duration(span), allowed, describeStarts(inside))
				return
			}
			reached = reached || len(inside) == allowed && allowed > int(limit.Burst)
		}
	}
	if reached {
		m.round.saw("times that a session reached a rate")
	}
	if known > 0 {
		m.round.saw("rates checked across sessions")
	}
}

func describeStarts(starts []*limitedStart) string {
	text := ""
	for index, each := range starts {
		if index == 12 {
			return text + "..."
		}
		text += fmt.Sprintf("\n    %v %d.%06d +%v exact=%t ended=%d",
			each.ref, each.from/1e9, each.from/1e3%1e6, time.Duration(each.to-each.from),
			each.exact, each.ended)
	}
	return text
}

// leastNextFree folds the starts of a limit into the next free time that the design gives. Leaving
// out a start, or taking one too early, only makes it earlier.
func (m *model) leastNextFree(id limitID, limit durable.Limit) int64 {
	var times []int64
	for _, each := range m.round.rated[id] {
		times = append(times, each.from)
	}
	for _, each := range m.starts {
		if each.limit == id {
			times = append(times, each.from)
		}
	}
	slices.Sort(times)
	next := int64(0)
	for _, at := range times {
		next = max(next, at) + limitInterval(limit)
	}
	return next
}

func (m *model) leastNextStart(id limitID, limit durable.Limit) int64 {
	debt := int64(limit.Burst-1) * limitInterval(limit)
	return m.leastNextFree(id, limit) - debt - m.round.clock.slack()
}

// holding returns the attempts of a limit that are certainly held, and all that can be.
func (m *model) holding(id limitID) (certain, possible []*limitedStart) {
	for ref, rec := range m.records {
		could, must := false, len(rec.states) > 0
		token := int32(0)
		for state := range rec.states {
			holds := state.kind == held && state.limit == id
			could, must = could || holds, must && holds
			if holds {
				token = state.token
			}
		}
		if !could {
			continue
		}
		start := m.starts[token]
		if start == nil {
			start = &limitedStart{ref: ref, limit: id}
		}
		possible = append(possible, start)
		if must {
			certain = append(certain, start)
		}
	}
	return certain, possible
}

// longest returns the attempt that is held the longest, if all of them are certain and reported.
func longest(certain, possible []*limitedStart) (*limitedStart, bool) {
	if len(certain) != len(possible) || len(certain) == 0 {
		return nil, false
	}
	for _, each := range certain {
		if !each.exact {
			return nil, false
		}
	}
	first := slices.MinFunc(certain, func(a, b *limitedStart) int {
		return cmp.Compare(a.from, b.from)
	})
	return first, true
}

func (m *model) checkLimitStats(event Event) {
	m.closureAll(event.Time)
	m.round.saw("Queue.Limits compared")
	var names []limitID
	for index, stats := range event.LimitStats {
		id := limitNamed(stats.Limit.Name)
		names = append(names, id)
		configured := index < len(m.session.Limits)
		wanted := durable.Limit{Name: stats.Limit.Name}
		if configured {
			wanted = m.session.Limits[index]
		}
		if stats.Configured != configured || stats.Limit != wanted {
			m.fail("Limits()[%d] is %+v, but the session has %+v", index, stats, m.session.Limits)
			return
		}
		certain, possible := m.holding(id)
		if int(stats.Held) < len(certain) || int(stats.Held) > len(possible) {
			m.fail("Limits() shows %+v, but %d to %d records are held: %s",
				stats, len(certain), len(possible), describeStarts(possible))
		}
		if first, known := longest(certain, possible); known && nanos(stats.HeldSince) != first.from {
			m.fail("Limits() shows %+v, but %v is held since %d", stats, first.ref, first.from)
		}
		if stats.HeldSince.IsZero() != (stats.Held == 0) {
			m.fail("Limits() shows %+v", stats)
		}
		certainlyReady, possiblyReady := m.countReady(id)
		if int(stats.Ready) < certainlyReady || int(stats.Ready) > possiblyReady {
			m.fail("Limits() shows %+v, but %d to %d records are ready and not held",
				stats, certainlyReady, possiblyReady)
		}
		m.checkNextStart(id, stats, event)
	}
	if len(event.LimitStats) < len(m.session.Limits) {
		m.fail("Limits() shows only %+v of %+v", event.LimitStats, m.session.Limits)
	}
	for ref, rec := range m.records {
		waits := func(state recordState) bool {
			hidden := state.limit != noLimit && !slices.Contains(names, state.limit)
			return state.kind.pending() && hidden
		}
		if every(rec.states, waits) {
			m.fail("%v waits for a limit, but Limits() shows only %v: %s", ref, names, rec.describe())
			return
		}
	}
}

// countReady returns how many records of a limit are certainly ready and not held, and how many can
// be.
func (m *model) countReady(id limitID) (certain, possible int) {
	waits := func(state recordState) bool {
		return state.limit == id && (state.kind == ready || state.kind == taken)
	}
	for _, rec := range m.records {
		if some(rec.states, waits) {
			possible++
		}
		if every(rec.states, waits) {
			certain++
		}
	}
	return certain, possible
}

func (m *model) checkNextStart(id limitID, stats durable.LimitStats, event Event) {
	limit, _ := m.session.limit(id)
	next, slack := nanos(stats.NextStart), m.round.clock.slack()
	if limit.Starts == 0 {
		if next != 0 {
			m.fail("Limits() shows %+v without a rate", stats)
		}
		return
	}
	interval := limitInterval(limit)
	least := m.leastNextStart(id, limit)
	certainlyAhead := least > event.Time
	if certainlyAhead {
		m.round.saw("NextStart certainly ahead")
	}
	most := event.Time + interval + slack
	if certainlyAhead && next < least || next > most {
		m.fail("limit %+v: at %d, NextStart is %d, but the starts allow %d to %d",
			limit, event.Time, next, least, most)
	}
}

func (m *model) checkExplain(event Event) {
	ref, why := event.Records[0], event.Explained
	rec := m.rec(ref)
	m.closure(ref, rec, event.Time)
	unlimited := every(rec.states, func(state recordState) bool { return state.limit == noLimit })
	if event.Code != "notfound" && (why.Reason != durable.ReasonLoaded || !unlimited) {
		m.closureAll(event.Time) // The other records are then part of the reason.
	}
	if event.Code == "notfound" {
		m.keep(ref, rec, "Explain found no pending record", func(state *recordState) bool {
			return !state.kind.pending()
		})
		return
	}
	m.round.saw(fmt.Sprintf("Explain says %v, cause %v", why.Reason, why.Cause))
	seen := fmt.Sprintf("Explain says %v, cause %v: %+v", why.Reason, why.Cause, *why)
	m.keep(ref, rec, seen, func(state *recordState) bool { return m.explains(event, *state) })
	inLine := slices.Contains(m.order.lines[priorityOf(m.session.Priorities, ref)], ref)
	if inLine && why.Reason == durable.ReasonLoaded {
		m.order.loaded[ref] = true
	}
}

// loads reports whether the counts allow what Explain says about the loading of a ready record.
func (m *model) loads(why *Explained) bool {
	delivery := why.Delivery
	if why.Reason == durable.ReasonLoaded {
		return delivery.Loaded > 0
	}
	free := delivery.RetainedLimit - delivery.Retained
	if why.Reason == durable.ReasonMemory && free >= largestDelivery(m.session.Policy) {
		return false
	}
	if !m.staged {
		return true
	}
	waiting := 0
	for _, rec := range m.records {
		if some(rec.states, func(state recordState) bool { return state.kind == ready }) {
			waiting++
		}
	}
	return int(delivery.Loaded) < waiting
}

func (m *model) explains(event Event, state recordState) bool {
	why := event.Explained
	if why.Canceled != (state.cancel != notCanceled) || why.Unnamed {
		return false
	}
	if why.Canceled && state.kind == ready {
		return why.Reason == durable.ReasonReady
	}
	switch why.Reason {
	case durable.ReasonHeld:
		return state.kind == held
	case durable.ReasonScheduled:
		return state.kind == scheduled
	case durable.ReasonBlocked:
		return state.kind == blocked && m.headFits(event.Records[0], why.Head)
	case durable.ReasonDead:
		return state.kind == dead
	}
	if state.kind != ready {
		return false
	}
	limit, configured := m.session.limit(state.limit)
	var certain, possible []*limitedStart
	if state.limit != noLimit {
		certain, possible = m.holding(state.limit)
	}
	full := limit.MaxRunning > 0 && len(certain) >= int(limit.MaxRunning)
	switch why.Reason {
	case durable.ReasonLoaded, durable.ReasonReady, durable.ReasonMemory:
		return m.session.starts(state.limit) && !full && m.loads(why)
	case durable.ReasonLimited:
	default:
		return false
	}

	switch why.Cause {
	case durable.LimitCauseMissing:
		return state.limit != noLimit && !configured
	case durable.LimitCauseRunning:
		if limit.MaxRunning == 0 || len(possible) < int(limit.MaxRunning) {
			return false
		}
		if why.Longest == nil {
			return false
		}
		// Records of one Receive are held for equally long.
		first, known := longest(certain, possible)
		return slices.ContainsFunc(possible, func(each *limitedStart) bool {
			return each.ref == *why.Longest && (!known || each.from == first.from)
		})
	case durable.LimitCauseLoaded:
		if !configured || full || why.Delivery.Loaded == 0 {
			return false
		}
		return limit.Starts == 0 || m.leastNextStart(state.limit, limit) <= event.Time
	case durable.LimitCauseRate:
		if limit.Starts == 0 || full {
			return false
		}
		slack := m.round.clock.slack()
		earliest := max(event.Began-slack, m.leastNextStart(state.limit, limit))
		latest := event.Time + limitInterval(limit) + slack
		return earliest <= why.Next && why.Next <= latest
	}
	return false
}

// waitsForRate reports whether the rate of a limit can have been used up at a time. It then had a
// start, or the session was opened, less than an interval before.
func (r *round) waitsForRate(session *Session, stored storedRecord, openedAt, at int64) bool {
	limit, _ := session.limit(stored.limit)
	if limit.Starts == 0 {
		return false
	}
	last := openedAt
	for _, each := range r.rated[stored.limit] {
		last = max(last, each.to)
	}
	return last+limitInterval(limit) >= at
}

// checkStalled finds a limit that stands still while other records keep a session busy that got no
// new ones. Its ready records must start within the last seconds before at.
func (m *model) checkStalled(store *storeCopy, at int64, events []Event) {
	const window = 6 * time.Second
	settling := find(events, "settle")
	if settling == nil || at-settling.Time < int64(window) {
		return
	}
	if slowDuring(events, at-int64(window), at) {
		return
	}
	last := map[limitID]int64{}
	for _, each := range m.starts {
		last[each.limit] = max(last[each.limit], each.to)
	}
	from := at - int64(window)
	for ref, stored := range store.records {
		waited := stored.state == storedReady && !stored.started && stored.stateAt < from/1e6
		stalled := waited && stored.limit != noLimit && last[stored.limit] < from
		if stalled && m.session.starts(stored.limit) {
			m.fail("%v: %+v waited, but no record of the limit %v started for %v",
				ref, stored, stored.limit, window)
			return
		}
	}
	m.round.saw("busy sessions checked for a stalled limit")
}
