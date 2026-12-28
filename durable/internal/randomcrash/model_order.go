//go:build unix

package main

import (
	"slices"

	"github.com/freshdresch/go-workq/durable"
)

// order is what the model knows in a stage about the records that come next. There, one goroutine
// receives everything, so the log has the order of the deliveries.
type order struct {
	// lines has the records of each priority that were ready since a submission of the stage, in the
	// order of acceptance. They have no key and no limit, and nothing has changed them.
	lines map[durable.Priority][]recordRef
	// loaded has those of lines that Explain found loaded since the last delivery.
	loaded map[recordRef]bool
	high   turns // of high records and all others
	normal turns // of normal and low records, without the high ones
}

func newOrder() order {
	return order{lines: map[durable.Priority][]recordRef{}, loaded: map[recordRef]bool{}}
}

// turns has the last deliveries, at most ten, for which records of two sides were certainly loaded.
// True stands for the lower side.
type turns []bool

// countTurn requires that one of ten deliveries in a row goes to the lower side. Where one side was
// perhaps not loaded, the count begins again.
func (m *model) countTurn(event Event, sides string, last *turns, isLower, otherLoaded bool) {
	const window = 10
	if !otherLoaded {
		*last = nil
		return
	}
	*last = append(*last, isLower)
	if len(*last) < window {
		return
	}
	*last = (*last)[len(*last)-window:]

	m.round.saw("ten deliveries in a row of " + sides)
	lower := 0
	for _, wasLower := range *last {
		if wasLower {
			lower++
		}
	}
	if lower != 1 {
		m.fail("the lower side got %d of the ten deliveries in a row of %s that end with %v: %v",
			lower, sides, event.Records[0], *last)
	}
}

// lineUp notes the records that a submission stored.
func (m *model) lineUp(call, result Event) {
	if !m.staged || result.Decision != durable.Applied {
		return
	}
	for i, ref := range call.Records {
		skipped := slices.ContainsFunc(result.Skips, func(skip Skip) bool { return skip.Record == ref })
		waits := call.Limits[i] != int(noLimit) || call.RunAt[i] != 0 || m.session.job(ref, 0).key != ""
		if skipped || waits || slices.Contains(result.Records, ref) {
			continue
		}
		priority := priorityOf(m.session.Priorities, ref)
		m.order.lines[priority] = append(m.order.lines[priority], ref)
	}
}

func (m *model) leaveLine(ref recordRef) {
	priority := priorityOf(m.session.Priorities, ref)
	m.order.lines[priority] = slices.DeleteFunc(
		m.order.lines[priority],
		func(waiting recordRef) bool { return waiting == ref },
	)
	clear(m.order.loaded)
}

// checkOrder compares a delivery in a stage with the records that waited too.
func (m *model) checkOrder(event Event) {
	ref := event.Records[0]
	priority := priorityOf(m.session.Priorities, ref)
	if index := slices.Index(m.order.lines[priority], ref); index > 0 {
		m.fail("%v was delivered before %v, which the queue accepted earlier with the same priority%s",
			ref, m.order.lines[priority][0], m.history(ref))
	} else if index == 0 {
		m.round.saw("deliveries in the order of acceptance")
	}

	isLoaded := map[durable.Priority]bool{}
	for other := range m.order.loaded {
		if other != ref {
			isLoaded[priorityOf(m.session.Priorities, other)] = true
		}
	}
	defer m.leaveLine(ref)
	limited := some(m.rec(ref).states, func(state recordState) bool { return state.limit != noLimit })
	if limited { // It can have had the turn of another priority.
		m.order.high, m.order.normal = nil, nil
		return
	}

	const highSides, normalSides = "high and other records", "normal and low records"
	highLoaded, normalLoaded := isLoaded[durable.PriorityHigh], isLoaded[durable.PriorityNormal]
	lowLoaded := isLoaded[durable.PriorityLow]
	switch priority {
	case durable.PriorityHigh:
		m.countTurn(event, highSides, &m.order.high, false, normalLoaded || lowLoaded)
	case durable.PriorityNormal:
		m.countTurn(event, highSides, &m.order.high, true, highLoaded)
		m.countTurn(event, normalSides, &m.order.normal, false, lowLoaded)
	case durable.PriorityLow:
		m.countTurn(event, highSides, &m.order.high, true, highLoaded)
		m.countTurn(event, normalSides, &m.order.normal, true, normalLoaded)
	}
}
