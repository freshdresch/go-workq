//go:build unix

package main

import (
	"bytes"
	"cmp"
)

// checkListed compares a page through ListRecords with the model.
func (m *model) checkListed(event Event) {
	m.closureAll(event.Time)
	name := event.Command
	m.round.saw("lists of " + name + " records compared")
	wanted := map[string]kind{
		"ready": ready, "held": held, "scheduled": scheduled, "retrying": scheduled,
		"dead": dead, "blocked": blocked,
	}[name]
	var heads map[string]recordRef
	if wanted == blocked {
		m.checkBlockedOrder(event)
		heads = m.certainHeads()
	}
	places := map[recordRef]int{}
	for index, ref := range event.Records {
		if _, twice := places[ref]; twice {
			m.fail("the %s list has %v twice", name, ref)
		}
		places[ref] = index
		if index > 0 {
			m.checkListOrder(event, index)
		}
	}
	for ref, rec := range m.records {
		index, listed := places[ref]
		belongs := func(state recordState) bool {
			return state.kind == wanted && (name != "retrying" || state.failed > 0)
		}
		must := every(rec.states, belongs)
		if wanted == blocked { // The comparison with the store finds one that waits without a head.
			head, known := heads[m.session.job(ref, 0).key]
			must = known && head != ref && every(rec.states, inLine)
		}
		could := some(rec.states, func(state recordState) bool {
			return belongs(state) && (!listed || m.listedAs(event, index, state))
		})
		if listed && !could || !listed && must {
			m.fail("%v: the %s list has it: %t, but the model allows %s%s",
				ref, name, listed, rec.describe(), m.history(ref))
			return
		}
	}
}

// listedAs compares the fields of an element of a list.
func (m *model) listedAs(event Event, index int, state recordState) bool {
	key := m.session.job(event.Records[index], 0).key
	since, now := event.Since[index]/1e6, event.Time/1e6+1
	switch state.kind {
	case scheduled:
		if !state.due.fits(since, now) {
			return false
		}
	case dead:
		if since < state.endedAt || since > now {
			return false
		}
	}
	return int(state.limit) == event.Limits[index] && state.freesKey == event.FreesKey[index] &&
		state.stops(key) == event.Stops[index] && state.runAt == event.RunAt[index] &&
		(state.cancel != notCanceled) == event.Canceled[index]
}

func (m *model) checkListOrder(event Event, index int) {
	before, after := event.Records[index-1], event.Records[index]
	inOrder := true
	switch event.Command {
	case "held", "dead", "scheduled":
		inOrder = event.Since[index-1] <= event.Since[index]
	case "retrying":
		one, two := before.durableID(), after.durableID()
		inOrder = cmp.Or(
			bytes.Compare(one.Producer[:], two.Producer[:]),
			cmp.Compare(one.Sequence, two.Sequence),
		) < 0
	case "ready":
		first := priorityOf(m.session.Priorities, before)
		second := priorityOf(m.session.Priorities, after)
		later := m.certainlyLater(before, after, event.Began, event.Time)
		inOrder = first > second || first == second && !later
	}
	if !inOrder {
		m.fail("the %s list has %v before %v", event.Command, before, after)
	}
}

// certainHeads returns the records that are certainly in front of the others of their key.
func (m *model) certainHeads() map[string]recordRef {
	heads := map[string]recordRef{}
	for key, refs := range m.ofKey {
		for _, ref := range refs {
			if every(m.rec(ref).states, leads) {
				heads[key] = ref
			}
		}
	}
	return heads
}

// checkBlockedOrder requires that the records of each key are together and in their order.
func (m *model) checkBlockedOrder(event Event) {
	seen, last := map[string]bool{}, ""
	for i, ref := range event.Records {
		key := m.session.job(ref, 0).key
		if key != last && seen[key] {
			m.fail("the blocked list has the records of %s in two places: %v", key, event.Records)
			return
		}
		if key == last && i > 0 {
			before := event.Records[i-1]
			if m.certainlyLater(before, ref, event.Began, event.Time) {
				m.fail("the blocked list has %v before %v, which runs earlier", before, ref)
				return
			}
		}
		seen[key], last = true, key
	}
}
