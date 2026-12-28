//go:build unix

package main

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/freshdresch/go-workq/durable"
)

// compare requires that every record in the store is in one of its states. The model then goes on
// with what the store holds.
func (m *model) compare(store *storeCopy, at int64) {
	m.compareCounts(store)
	m.checkPolicy(durable.StoreCounts{
		PendingItems:   durable.Count(store.pending),
		PendingPayload: durable.Bytes(store.bytes),
		Receipts:       durable.Count(len(store.records)),
		Producers:      durable.Count(len(store.producers)),
	})
	for ref := range store.records {
		if m.records[ref] == nil {
			m.fail("%v is in the store, but was never submitted", ref)
		}
	}
	m.compareFloors(store)
	if m.session.Retention == 0 {
		m.compareBatches(store)
	}
	for ref, rec := range m.records {
		m.closure(ref, rec, at)
		stored, exists := store.records[ref]
		floor, retires := store.floors[ref.Producer]
		below := retires && int64(ref.Sequence) <= floor
		why := fmt.Sprintf("the store holds exists=%t belowFloor=%t %+v", exists, below, stored)
		m.keep(ref, rec, why, func(state *recordState) bool {
			return m.matches(ref, *state, stored, exists, below, at/1e6+1)
		})
		isTaken := func(state recordState) bool { return state.kind == taken }
		// A Cancel can come before the start is stored, so such a record can have used no turn.
		if stored.started && !stored.canceled && every(rec.states, isTaken) {
			m.noteUnseen(ref, stored.limit, at)
		}

		actual := recordState{}
		switch {
		case below:
			actual.kind = retired
		case exists:
			actual = m.stateOf(ref, stored)
		}
		rec.states, rec.commands = map[recordState]struct{}{actual: {}}, nil
		rec.size = stored.size
	}

	clear(m.running)
	clear(m.taken)
	clear(m.reports)
	clear(m.usages)
	m.order, m.stopping, m.stopped, m.undelivered = newOrder(), 0, 0, 0
	m.outcomes = newOutcomeCounts()
	clear(m.watches)
	m.batches, m.cancels = nil, newCancels()
	m.inflight, m.receiveStop, m.started, m.staged = 0, false, false, false
	m.closing, m.stopsDelivery = false, false
}

func (m *model) compareCounts(store *storeCopy) {
	if !store.exists {
		return
	}
	held := []int64{
		int64(store.pending), store.bytes, int64(len(store.records)),
		int64(len(store.producers)), int64(len(store.floors)),
	}
	for i, count := range held {
		stored := int64(binary.BigEndian.Uint64(store.meta[metaPending+i]))
		if stored != count {
			m.fail("metadata %d is %d, but the store holds %d", metaPending+i, stored, count)
		}
	}
}

func (m *model) compareFloors(store *storeCopy) {
	floorIn := func(floors map[int]int64, producer int) int64 {
		if floor, retires := floors[producer]; retires {
			return floor
		}
		return -1
	}
	for producer := range m.round.newest {
		floor, known := floorIn(store.floors, producer), floorIn(m.floors, producer)
		possible := m.round.maybeFloor[producer]
		if floor < known || floor != known && !slices.Contains(possible, floor) {
			m.fail("producer %d has the floor %d, but the model expects %d or one of %v",
				producer, floor, known, possible)
		}
	}
	m.floors = maps.Clone(store.floors)
	clear(m.round.maybeFloor)
}

// compareBatches looks at the batches whose records have no later command.
func (m *model) compareBatches(store *storeCopy) {
	for _, event := range m.batches {
		done, skipped, last := 0, 0, true
		for i, ref := range event.Records {
			commands := m.rec(ref).commands
			last = last && len(commands) > 0 && commands[len(commands)-1].Serial == event.Serial
			stored, exists := store.records[ref]
			switch {
			case exists && (event.Command == "submit" || stored.state == storedAcked):
				done++
			case event.Command == "submit" && m.session.job(ref, event.Variants[i]).flagged:
				skipped++
			}
		}
		if !last {
			continue
		}
		m.round.saw("batches without a result")
		if done != 0 && done+skipped != len(event.Records) {
			m.fail("%s of %v was applied to %d records only", event.Command, event.Records, done)
		}
	}
}

func (m *model) matches(
	ref recordRef,
	state recordState,
	stored storedRecord,
	exists, below bool,
	now int64,
) bool {
	if below { // The cleanup has not removed the receipt yet.
		return state.kind == retired && (!exists || !stored.pending())
	}
	if state.kind == absent || state.kind == retired {
		return state.kind == absent && !exists
	}
	if !exists || int(state.variant) != stored.variant {
		return false
	}
	ended := state.endedAt <= stored.stateAt && stored.stateAt <= now
	switch state.kind {
	case acked:
		return stored.state == storedAcked && ended
	case dropped:
		return stored.state == storedDropped && ended
	case expired:
		return stored.state == storedExpired && ended
	}

	absorbs := m.session.job(ref, stored.variant).flagged && !state.spent
	same := state.failed == stored.failed && state.maximum == stored.maximum &&
		sameFailure(state.failure, stored.failure) &&
		state.limit == stored.limit && state.freesKey == stored.freesKey &&
		state.runAt == stored.runAt &&
		absorbs == stored.absorbs && (state.cancel != notCanceled) == stored.canceled
	if !same {
		return false
	}
	isReady := stored.state == storedReady && state.ready.fits(stored.stateAt, now)
	switch state.kind {
	case ready:
		return isReady && stored.started == stored.canceled
	case taken:
		return isReady
	case held:
		return isReady && stored.started
	case scheduled:
		return stored.state == storedScheduled && state.due.fits(stored.stateAt, now)
	case blocked: // Without a due time, it is there since it was accepted.
		return stored.state == storedBlocked &&
			stored.stateAt == cmp.Or(state.due.at, stored.acceptedAt)
	case dead:
		return stored.state == storedDead && ended
	}
	return false
}

// endedTogether is the token of the attempts of earlier sessions, which no command can name.
const endedTogether = -1

func (m *model) stateOf(ref recordRef, stored storedRecord) recordState {
	state := recordState{
		variant: uint8(max(stored.variant, 0)), failed: stored.failed, maximum: stored.maximum,
		failure: stored.failure, limit: stored.limit, freesKey: stored.freesKey,
		runAt: stored.runAt,
	}
	flagged := m.session.job(ref, stored.variant).flagged
	state.spent = stored.pending() && flagged && !stored.absorbs
	switch stored.state {
	case storedReady:
		state.kind, state.ready = ready, exactly(stored.stateAt)
		if stored.started {
			state.kind, state.token = held, endedTogether
		}
		if stored.canceled {
			state.cancel = cancelStored
		}
	case storedAcked:
		state.kind, state.endedAt, state.token = acked, stored.stateAt, endedTogether
	case storedScheduled:
		state.kind, state.due = scheduled, exactly(stored.stateAt)
	case storedDead:
		state.kind, state.endedAt = dead, stored.stateAt
	case storedDropped:
		state.kind, state.endedAt = dropped, stored.stateAt
	case storedExpired:
		state.kind, state.endedAt = expired, stored.stateAt
	case storedBlocked:
		state.kind, state.ready.at = blocked, stored.acceptedAt-1 // The clock can step.
		if stored.stateAt > stored.acceptedAt {
			state.due.at = stored.stateAt
		}
	}
	return state
}
