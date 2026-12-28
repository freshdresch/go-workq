//go:build unix

package main

import (
	"fmt"
	"math"
	"slices"

	"github.com/freshdresch/go-workq/durable"
)

// freedKey reports whether a record has freed its key.
func (s recordState) freedKey() bool { return s.kind == dead && s.freesKey }

// stops reports whether a record of a key holds back all later ones until someone acts.
func (s recordState) stops(key string) bool { return key != "" && s.kind == dead && !s.freesKey }

// inLine reports whether a pending record of a key takes part in its order.
func inLine(state recordState) bool { return state.kind.pending() && !state.freedKey() }

// leads reports whether a record of a key is in front of all others in the line.
func leads(state recordState) bool { return inLine(state) && state.kind != blocked }

// checkSerial requires that every earlier record of the key had ended or freed it when ref
// was delivered.
func (m *model) checkSerial(ref recordRef, at int64) {
	key := m.session.job(ref, 0).key
	if key == "" {
		return
	}
	m.checkAlone(ref, at)
	order, known := m.orderDuring(ref, at, at)
	if !known {
		return
	}
	m.round.saw("deliveries whose order was checked")
	for _, other := range m.ofKey[key] {
		earlier, ok := m.orderDuring(other, at, at)
		if !ok || earlier >= order {
			continue
		}
		rec := m.rec(other)
		m.closure(other, rec, at)
		why := fmt.Sprintf("%v of the same key was delivered later", ref)
		m.keep(other, rec, why, func(state *recordState) bool {
			return !inLine(*state)
		})
	}
}

// checkAlone requires that no other record of the key was held when ref was delivered.
func (m *model) checkAlone(ref recordRef, at int64) {
	for _, other := range m.ofKey[m.session.job(ref, 0).key] {
		if other == ref {
			continue
		}
		rec := m.rec(other)
		if !some(rec.states, isPending) && len(rec.commands) == 0 {
			continue
		}
		m.closure(other, rec, at)
		why := fmt.Sprintf("%v of the same key was delivered", ref)
		m.keep(other, rec, why, func(state *recordState) bool {
			return state.kind != held
		})
	}
	m.round.saw("deliveries that were alone")
}

// checkKeys requires that exactly the first record in the line of each key is not blocked.
func (m *model) checkKeys(store *storeCopy) {
	first := map[string]uint64{}
	for ref, stored := range store.records {
		key, priority := m.session.job(ref, 0).key, priorityOf(m.session.Priorities, ref)
		if !stored.pending() {
			key, priority = "", 0
		}
		if (key != "") != (stored.key != nil) || stored.priority != int(priority) {
			m.fail("%v: expected the key %q and the priority %d, but the store holds %+v",
				ref, key, priority, stored)
		}
		if stored.key == nil || stored.freedKey() {
			continue
		}
		if order, ok := first[string(stored.key)]; !ok || stored.order < order {
			first[string(stored.key)] = stored.order
		}
	}
	for ref, stored := range store.records {
		if stored.key == nil || stored.freedKey() {
			continue
		}
		leading := first[string(stored.key)]
		if (stored.order == leading) == (stored.state == storedBlocked) {
			m.fail("%v: %+v, but the first record of its key has order %d", ref, stored, leading)
		}
	}
}

// moveWindow is the time in which RetryNow can have put a record at the end of its line.
type moveWindow struct {
	from, to int64
}

// findMoves runs before the model reads the events, because the order that the store holds after
// the session is the last one. It takes only calls into account that can have found a record dead
// that frees its key.
func (r *round) findMoves(before *storeCopy, events []Event) {
	r.moves = map[recordRef]moveWindow{}
	results, failures := map[int32]Event{}, map[int32]Event{}
	for _, event := range events {
		switch event.Kind {
		case "res":
			results[event.Serial] = event
		case "onfail":
			failures[event.Serial] = event
		}
	}
	freesKey, died := map[recordRef]bool{}, map[recordRef]bool{}
	for ref, stored := range before.records {
		freesKey[ref] = stored.freesKey
		died[ref] = stored.state == storedDead || stored.started
	}
	for _, event := range events {
		if event.Kind != "op" {
			continue
		}
		result, returned := results[event.Serial]
		switch event.Command {
		case "submit":
			for i, ref := range event.Records {
				freesKey[ref] = freesKey[ref] || event.FreesKey[i]
			}
		case "fail":
			unknown := !returned || result.Decision == durable.Unknown
			died[event.Records[0]] = died[event.Records[0]] || unknown || result.Dead
		case "handled":
			reported, known := failures[event.Serial]
			died[event.Records[0]] = died[event.Records[0]] || !known || reported.Dead
		case "retrynow":
			ref := event.Records[0]
			if !freesKey[ref] || !died[ref] || result.Decision == durable.NotApplied {
				continue
			}
			window, again := r.moves[ref]
			if !again {
				window.from = event.Time
			}
			window.to = max(window.to, result.Time)
			if !returned || result.Decision == durable.Unknown {
				window.to = math.MaxInt64
			}
			r.moves[ref] = window
		}
	}
}

// orderDuring returns the acceptance order that a record certainly had during all of a time.
func (m *model) orderDuring(ref recordRef, from, to int64) (uint64, bool) {
	if m.session.Retention > 0 && m.submitted[ref] > 1 {
		return 0, false // The ID can have been stored twice.
	}
	window, moved := m.round.moves[ref]
	if moved && to < window.from {
		order, known := m.round.ordersBefore[ref]
		return order, known
	}
	if moved && from <= window.to {
		return 0, false
	}
	order, known := m.round.orders[ref]
	return order, known
}

// certainlyLater reports whether one certainly had a later place than two.
func (m *model) certainlyLater(one, two recordRef, from, to int64) bool {
	order, known := m.orderDuring(one, from, to)
	other, otherKnown := m.orderDuring(two, from, to)
	return known && otherKnown && order > other
}

// certainMove is a RetryNow that certainly put a record at the end of its line.
type certainMove struct {
	ref recordRef
	at  int64
}

func (m *model) startMove(event Event, rec *recordModel) {
	ref := event.Records[0]
	if len(rec.commands) == 0 && every(rec.states, recordState.freedKey) {
		m.moving[event.Serial] = certainMove{ref: ref, at: event.Time}
	}
}

func (m *model) finishMove(event Event) {
	move, ok := m.moving[event.Serial]
	delete(m.moving, event.Serial)
	if !ok || event.Decision != durable.Applied {
		return
	}
	m.moved = append(m.moved, move)
	head := "no certain head"
	alone := true
	for _, other := range m.ofKey[m.session.job(move.ref, 0).key] {
		if other == move.ref {
			continue
		}
		rec := m.rec(other)
		alone = alone && !some(rec.states, inLine)
		for _, kind := range []kind{held, scheduled, dead} {
			isHead := func(state recordState) bool { return leads(state) && state.kind == kind }
			if every(rec.states, isHead) {
				head = fmt.Sprintf("a head that is %v", kind)
			}
		}
	}
	if alone {
		head = "an empty line"
	}
	m.round.saw("RetryNow after freeing the key, with " + head)
}

// checkMoves requires that a retried record went behind all that were accepted before the call.
func (m *model) checkMoves(before, after *storeCopy, events []Event) {
	last := uint64(0)
	for _, stored := range before.records {
		last = max(last, stored.order)
	}
	submitted := map[int32]Event{}
	for _, event := range events {
		if event.Kind == "op" && event.Command == "submit" {
			submitted[event.Serial] = event
		}
	}
	next := 0
	for _, event := range events {
		for next < len(m.moved) && m.moved[next].at <= event.Time {
			m.checkMove(m.moved[next], after, last)
			next++
		}
		call, ok := submitted[event.Serial]
		if event.Kind != "res" || !ok || event.Decision != durable.Applied {
			continue
		}
		for _, ref := range call.Records {
			skipped := func(skip Skip) bool { return skip.Record == ref }
			if slices.ContainsFunc(event.Skips, skipped) {
				continue // A later submission can have stored it.
			}
			if order, known := m.orderDuring(ref, call.Time, math.MaxInt64); known {
				last = max(last, order)
			}
		}
	}
	m.moved = nil
	clear(m.moving)
}

func (m *model) checkMove(move certainMove, after *storeCopy, last uint64) {
	stored, exists := after.records[move.ref]
	if !exists || m.session.Retention > 0 && m.submitted[move.ref] > 1 {
		return
	}
	m.round.saw("retried records whose new place was checked")
	if stored.order <= last {
		m.fail("%v: after RetryNow at %d, its order is %d, but %d came before%s",
			move.ref, move.at, stored.order, last, m.history(move.ref))
	}
}

// countInLine returns how many records of a key are certainly in line, and how many can be.
func (m *model) countInLine(key string) (certain, possible int) {
	for _, ref := range m.ofKey[key] {
		rec := m.rec(ref)
		if some(rec.states, inLine) {
			possible++
		}
		if every(rec.states, inLine) {
			certain++
		}
	}
	return certain, possible
}

func (m *model) checkKeyCounts(event Event) {
	m.closureAll(event.Time)
	m.round.saw("StoreInfo compared with the keys")
	// One record of each line is not blocked.
	leastBlocked, mostBlocked := 0, 0
	for key := range m.ofKey {
		certain, possible := m.countInLine(key)
		leastBlocked += max(certain-1, 0)
		mostBlocked += max(possible-1, 0)
	}
	leastStopped, mostStopped := 0, 0
	for ref, rec := range m.records {
		stops := func(state recordState) bool { return state.stops(m.session.job(ref, 0).key) }
		if some(rec.states, stops) {
			mostStopped++
		}
		if every(rec.states, stops) {
			leastStopped++
		}
	}
	if leastStopped > 0 {
		m.round.saw("StoreInfo compared with a stopped key")
	}
	shown := event.Snapshot.Store
	if int(shown.Blocked) < leastBlocked || int(shown.Blocked) > mostBlocked {
		m.fail("StoreInfo.Blocked is %d, but the model allows %d to %d",
			shown.Blocked, leastBlocked, mostBlocked)
	}
	if int(shown.StoppedKeys) < leastStopped || int(shown.StoppedKeys) > mostStopped {
		m.fail("StoreInfo.StoppedKeys is %d, but the model allows %d to %d",
			shown.StoppedKeys, leastStopped, mostStopped)
	}
}

// checkBlocking compares Record.Blocking with the line of the key. Outside of a stage, another
// command can have changed the line since the lookup.
func (m *model) checkBlocking(ref recordRef, rec *recordModel, blocking bool) {
	key := m.session.job(ref, 0).key
	if !m.staged || key == "" || !every(rec.states, leads) {
		return
	}
	m.round.saw(fmt.Sprintf("Record.Blocking compared, %t", blocking))
	certain, possible := m.countInLine(key)
	if blocking && possible == 1 || !blocking && certain > 1 {
		m.fail("%v: Record.Blocking is %t, but %d to %d records of the key are in line%s",
			ref, blocking, certain, possible, m.history(ref))
	}
}

// headFits reports whether a record can be the head that Explain names for a blocked one.
func (m *model) headFits(ref recordRef, head *recordRef) bool {
	if head == nil || *head == ref || m.session.job(*head, 0).key != m.session.job(ref, 0).key {
		return false
	}
	return some(m.rec(*head).states, leads)
}
