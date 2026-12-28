//go:build unix

package main

import (
	"strings"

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

func (m *model) checkPolicy(counts durable.StoreCounts) {
	policy := m.session.Policy
	if counts.PendingItems > policy.MaxPendingItems ||
		counts.PendingPayload > policy.MaxPendingPayload ||
		counts.Receipts > policy.MaxReceipts || counts.Producers > policy.MaxProducers {
		m.fail("the store holds %+v, which is above a limit of the policy %+v", counts, policy)
	}
}
