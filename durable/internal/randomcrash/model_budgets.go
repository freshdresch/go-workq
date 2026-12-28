//go:build unix

package main

import (
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// usage is the most that a store can hold while one submission runs. Each one that begins meanwhile
// adds its entries.
type usage struct {
	items, receipts int
	bytes           int64
}

func (u *usage) add(call Event, records map[recordRef]*recordModel) {
	for i, ref := range call.Records {
		rec := records[ref]
		if rec == nil || !some(rec.states, isPending) {
			u.items, u.receipts, u.bytes = u.items+1, u.receipts+1, u.bytes+call.Sizes[i]
			continue
		}
		// It can have ended, and then come back with a larger payload.
		u.bytes += max(0, call.Sizes[i]-rec.size)
	}
}

// startUsage runs before the model learns that a submission began.
func (m *model) startUsage(call Event) {
	most := &usage{}
	for _, rec := range m.records {
		if some(rec.states, isPending) {
			most.items, most.bytes = most.items+1, most.bytes+rec.size
		}
		// The receipt of a retired record can still be there.
		if !every(rec.states, func(state recordState) bool { return state.kind == absent }) {
			most.receipts++
		}
	}
	for _, run := range m.running {
		if run.Command == "submit" {
			most.add(run.Event, m.records)
		}
	}
	m.usages[call.Serial] = most
	for _, open := range m.usages {
		open.add(call, m.records)
	}
	for i, ref := range call.Records {
		rec := m.rec(ref)
		rec.size = max(rec.size, call.Sizes[i])
		m.pages += call.Sizes[i]/pageBytes + 3 // This is enough for its rows and its error, too.
	}
}

// checkRefusal requires that a submission that returned ErrCapacity can have reached a limit.
func (m *model) checkRefusal(event Event) {
	most, policy := m.usages[event.Serial], m.session.Policy
	delete(m.usages, event.Serial)
	if event.Code != "capacity" {
		return
	}
	limit := int64(policy.DatabaseLimit / pageBytes)
	pages := m.pages + reserve(most.items, len(m.producers)) + limit/16
	for _, each := range []struct {
		name    string
		reached bool
	}{
		{"MaxPendingItems", most.items > int(policy.MaxPendingItems)},
		{"MaxPendingPayload", most.bytes > int64(policy.MaxPendingPayload)},
		{"MaxReceipts", most.receipts > int(policy.MaxReceipts)},
		{"MaxProducers", len(m.producers) > int(policy.MaxProducers)},
		{"DatabaseLimit", pages > limit},
	} {
		if each.reached && strings.Contains(event.Text, each.name) {
			m.round.saw("refusals because of " + each.name)
			return
		}
	}
	m.fail("%v: %s, but the store can hold at most %+v in %d pages, and the policy is %+v",
		m.running[event.Serial].Records, event.Text, *most, pages, policy)
}

// checkBudgets requires that a snapshot shows nothing above a limit.
func (m *model) checkBudgets(shown durable.Snapshot) {
	m.checkPolicy(shown.Store.Counts)
	delivery := shown.Delivery
	above := delivery.Held+delivery.Loaded > delivery.ItemsLimit ||
		delivery.Retained > delivery.RetainedLimit
	if above {
		m.fail("the deliveries are above their limits: %+v", delivery)
	}
}

// checkSnapshot compares the parts of a snapshot with each other, and with the first one.
func (m *model) checkSnapshot(shown, first durable.Snapshot) {
	if shown.Recovered != first.Recovered || !shown.OpenedAt.Equal(first.OpenedAt) {
		m.fail("Snapshot shows %+v and the start %v, but after Open it was %+v and %v",
			shown.Recovered, shown.OpenedAt, first.Recovered, first.OpenedAt)
	}

	delivery, lines := shown.Delivery, shown.BacklogByPriority
	if shown.HeldSince.IsZero() != (delivery.Held == 0) {
		m.fail("HeldSince is %v with the deliveries %+v", shown.HeldSince, delivery)
	}
	oldest := int64(0)
	for _, at := range []time.Time{lines.High, lines.Normal, lines.Low} {
		if since := nanos(at); oldest == 0 || since != 0 && since < oldest {
			oldest = since
		}
	}
	// A session without limits loads only records without one.
	waits := delivery.Loaded > 0 && len(m.session.Limits) == 0
	switch {
	case nanos(shown.BacklogSince) != oldest:
		m.fail("BacklogSince is %v, but BacklogByPriority is %+v", shown.BacklogSince, lines)
	case shown.DeliveryStopped && oldest != 0:
		m.fail("BacklogByPriority is %+v after the end of delivery", lines)
	case !shown.DeliveryStopped && oldest == 0 && waits:
		m.fail("BacklogSince is zero with the deliveries %+v", delivery)
	}

	store := shown.Store
	pending, limit := int64(store.Counts.PendingItems), int64(store.Policy.DatabaseLimit)
	texts := min(1024*pending, limit/16)
	usable := limit - texts - pageBytes*reserve(int(pending), int(store.Counts.Producers))
	// The room for error texts is rounded to a page.
	least, most := max(usable-pageBytes, 0), max(usable+pageBytes, 0)
	if int64(store.RecordLimit) < least || int64(store.RecordLimit) > most {
		m.fail("RecordLimit is %d, but %+v and the limit %d allow %d to %d",
			store.RecordLimit, store.Counts, limit, least, most)
	}
}

// checkHeldSince requires that no other goroutine uses the queue.
func (m *model) checkHeldSince(event Event) {
	least, most, certain := event.Time, event.Time, 0
	for _, rec := range m.records {
		received, isHeld := int64(0), len(rec.states) > 0
		for state := range rec.states {
			got := m.taken[state.token]
			switch state.kind {
			case held:
				least, received = min(least, got.Began), max(received, got.At)
			case taken:
				least, isHeld = 0, false
			default:
				isHeld = false
			}
		}
		if isHeld {
			most, certain = min(most, received), certain+1
		}
	}
	if certain > 1 {
		m.round.saw("HeldSince compared with several held records")
	}
	since, slack := nanos(event.Snapshot.HeldSince), m.round.clock.slack()
	if since == 0 && certain > 0 || since != 0 && (since < least-slack || since > most+slack) {
		m.fail("HeldSince is %d, but %d records are certainly held, and the Receive of the oldest "+
			"ran from %d to %d", since, certain, least, most)
	}
}

func (m *model) checkPolicy(counts durable.StoreCounts) {
	policy := m.session.Policy
	if counts.PendingItems > policy.MaxPendingItems ||
		counts.PendingPayload > policy.MaxPendingPayload ||
		counts.Receipts > policy.MaxReceipts || counts.Producers > policy.MaxProducers {
		m.fail("the store holds %+v, which is above a limit of the policy %+v", counts, policy)
	}
}
