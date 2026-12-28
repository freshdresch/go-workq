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
	high   share
	normal share // of the deliveries that high records leave
}

func newOrder() order {
	return order{lines: map[durable.Priority][]recordRef{}, loaded: map[recordRef]bool{}}
}

// share counts the deliveries of one priority, and those of lower ones that came although a record
// of the priority was loaded. Nine of ten go to the priority.
type share struct {
	all, lower int
	row        int // how many the priority got one after the other while lower ones were loaded
	wasLower   bool
}

// add counts a delivery and reports whether it fits. otherWaits means that a record of the other
// side was certainly loaded too.
func (s *share) add(isLower, otherWaits bool) (fits bool) {
	if isLower && !otherWaits {
		s.row, s.wasLower = 0, false
		return true
	}
	inRow := s.wasLower && isLower
	s.all, s.row, s.wasLower = s.all+1, s.row+1, isLower
	if isLower {
		s.lower++
	}
	if isLower || !otherWaits {
		s.row = 0
	}
	// The documentation does not say with which of ten deliveries the count begins.
	return !inRow && s.lower <= (s.all+9)/10+1 && s.row <= 18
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
	if limited {
		return // The shares then also apply among the records of the limit.
	}
	fits := true
	lowerLoaded := isLoaded[durable.PriorityNormal] || isLoaded[durable.PriorityLow]
	switch priority {
	case durable.PriorityHigh:
		fits = m.order.high.add(false, lowerLoaded)
	case durable.PriorityNormal:
		fits = m.order.high.add(true, isLoaded[durable.PriorityHigh]) &&
			m.order.normal.add(false, isLoaded[durable.PriorityLow])
	case durable.PriorityLow:
		fits = m.order.high.add(true, isLoaded[durable.PriorityHigh]) &&
			m.order.normal.add(true, isLoaded[durable.PriorityNormal])
	}
	if len(isLoaded) > 1 || len(isLoaded) == 1 && !isLoaded[priority] {
		m.round.saw("deliveries beside a loaded record of another priority")
	}
	if !fits {
		m.fail("%v with the priority %v was delivered although %v were loaded, after the shares "+
			"%+v of high and %+v of normal records%s", ref, priority, m.order.loaded,
			m.order.high, m.order.normal, m.history(ref))
	}
}
