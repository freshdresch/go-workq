//go:build unix

package main

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// checkPeriods compares what StoreInfo reports with the stored periods.
func (r *round) checkPeriods(info durable.StoreInfo, stored [2]time.Duration) {
	want := [2]time.Duration{cmp.Or(stored[0], week), cmp.Or(stored[1], week)}
	if shown := [2]time.Duration{info.ReceiptRetention, info.DeadRetention}; shown != want {
		r.model.fail("StoreInfo shows the periods %v, but %v are stored", shown, stored)
	}
}

// checkAccepted requires that a record was accepted during one of its submissions, and that the
// time never changes. The acceptance order identifies the record, because an ID can come back.
func (r *round) checkAccepted(before, after *storeCopy, events []Event) {
	calls := submissionTimes(events)
	for ref, stored := range after.records {
		acceptedAt, known := r.accepted[stored.order]
		was, existed := before.records[ref]
		if existed && was.leaves && stored.order > was.order && was.acceptedAt == stored.acceptedAt {
			acceptedAt, known = was.acceptedAt, true // RetryNow gave it a new place.
		}
		during := slices.ContainsFunc(calls[ref], func(call [2]int64) bool {
			return call[0] <= stored.acceptedAt && stored.acceptedAt <= call[1]+1 // It is rounded up.
		})
		switch {
		case known && acceptedAt != stored.acceptedAt:
			r.model.fail("%v: the acceptance time changed from %d to %d",
				ref, acceptedAt, stored.acceptedAt)
		case !known && !during:
			r.model.fail("%v: accepted at %d, but its submissions ran during %v",
				ref, stored.acceptedAt, calls[ref])
		}
		r.accepted[stored.order] = stored.acceptedAt
	}
}

// submissionTimes returns when the submissions of each record began and ended at the latest, in ms.
func submissionTimes(events []Event) map[recordRef][][2]int64 {
	ends := map[int32]int64{}
	for _, event := range events {
		if event.Kind == "res" && event.Decision != durable.Unknown {
			ends[event.Serial] = event.Time / 1e6
		}
	}
	calls := map[recordRef][][2]int64{}
	for _, event := range events {
		if event.Kind != "op" || event.Command != "submit" {
			continue
		}
		until, returned := ends[event.Serial]
		if !returned {
			until = time.Now().UnixMilli()
		}
		for _, ref := range event.Records {
			calls[ref] = append(calls[ref], [2]int64{event.Time / 1e6, until})
		}
	}
	return calls
}

// checkEnding checks what a session promised at its end.
func (r *round) checkEnding(before, store *storeCopy, session *Session, events []Event) {
	end := find(events, "end")
	if end != nil {
		r.checkRemovals(before, store, session, end.Snapshot.Outcomes)
		r.checkCounts(store, end.Snapshot.Store)
		r.checkLastSnapshot(end.Snapshot)
	}
	quiet := quietMoment(events)
	if session.End == "quiet" && end != nil {
		r.saw(fmt.Sprintf("sessions that waited for quiet and reached it: %t", quiet != nil))
	}
	if end != nil && end.Snapshot.Cause.Maintenance {
		r.saw("sessions that came to need maintenance")
		if !r.model.mayRefuse() {
			r.model.fail("the session needed maintenance: %+v", end.Snapshot.Maintenance)
		}
		return
	}
	if quiet != nil {
		r.checkQuiet(store, session, find(events, "opened").Time, quiet)
	}
	if stuck := find(events, "nodrain"); stuck != nil {
		r.checkUndrained(store, session, events, stuck.Time)
	}
}

// checkRemovals bounds what a session counted by itself with the records before and after it.
func (r *round) checkRemovals(
	before, after *storeCopy,
	session *Session,
	shown durable.OutcomeStats,
) {
	expired, removed := tally{}, tally{}
	for ref, stored := range after.records {
		if stored.state == storedExpired && before.records[ref].state != storedExpired {
			expired.sure++
		}
	}
	for ref := range before.records {
		_, exists := after.records[ref]
		floor, retires := after.floors[ref.Producer]
		isRetired := retires && int64(ref.Sequence) <= floor
		if !exists && !isRetired {
			removed.sure++
		}
	}
	if session.DeadRetention >= 0 {
		// Open can make the interrupted records dead.
		died := before.dead + before.started + int(shown.Dead)
		expired.maybe = died - after.dead - expired.sure
	}
	if session.Retention > 0 {
		for _, submitted := range r.model.submitted {
			removed.maybe += submitted
		}
		removed.maybe -= len(after.records) + removed.sure
	}
	r.model.checkOutcome("Expired", shown.Expired, expired)
	r.model.checkOutcome("ReceiptsRemoved", shown.ReceiptsRemoved, removed)
}

// checkCounts compares the counters of StoreInfo with the records.
func (r *round) checkCounts(store *storeCopy, info durable.StoreInfo) {
	shown := [10]int{
		int(info.Counts.PendingItems), int(info.Counts.PendingPayload), int(info.Counts.Receipts),
		int(info.Counts.Producers), int(info.Counts.RetiredProducers),
		int(info.Retries.Scheduled), int(info.Retries.Dead),
		int(info.Delayed), int(info.Blocked), int(info.StoppedKeys),
	}
	held := [10]int{
		store.pending, int(store.bytes), len(store.records),
		len(store.producers), len(store.floors),
		store.retrying, store.dead, store.delayed, store.blocked, store.stoppedKeys,
	}
	if shown != held {
		r.model.fail("StoreInfo counts %v, but the store holds %v", shown, held)
	}
}

func (r *round) checkLastSnapshot(last *durable.Snapshot) {
	delivery := last.Delivery
	if last.State != durable.StateClosed || delivery.Held+delivery.Loaded != 0 ||
		delivery.Retained != 0 {
		r.model.fail("the last Snapshot has state %v and claims %+v", last.State, delivery)
	}
	if last.Cause.Storage {
		r.model.fail("the session faulted: %+v", last.Cause)
	}
}

// quietMoment returns when a session had nothing left to do. A delivery can come just as the child
// decides that it was quiet.
func quietMoment(events []Event) *Event {
	var quiet *Event
	for i, event := range events {
		switch event.Kind {
		case "quiet":
			if event.Time-events[i-1].Time > 5e8 {
				quiet = &events[i]
			}
		case "got":
			quiet = nil
		case "stage":
			return quiet
		}
	}
	return quiet
}

// checkQuiet requires that nothing that was due long before was left.
func (r *round) checkQuiet(store *storeCopy, session *Session, openedAt int64, quiet *Event) {
	late := quiet.Time/1e6 - 500
	for ref, stored := range store.records {
		waits := session.heldBack(stored) || stored.state == storedReady &&
			r.waitsForRate(session, stored, openedAt, quiet.Time-4e8)
		if waits {
			continue
		}
		toRun := stored.state == storedReady || stored.state == storedScheduled
		if toRun && stored.stateAt < late {
			r.model.fail("%v: %+v was not delivered by a quiet queue", ref, stored)
		}
		expires := max(stored.stateAt+session.DeadRetention.Milliseconds(), openedAt/1e6)
		if stored.state == storedDead && session.DeadRetention > 0 && expires < late-1000 {
			r.model.fail("%v: %+v did not expire in a quiet queue", ref, stored)
		}
		interval := max(session.Retention/10, session.Runtime.SQLite.CheckpointInterval)
		removed := max(stored.stateAt+session.Retention.Milliseconds(), openedAt/1e6) +
			interval.Milliseconds()
		if !stored.pending() && session.Retention > 0 && removed < late-1000 {
			r.model.fail("%v: %+v kept its receipt in a quiet queue", ref, stored)
		}
	}

	snapshot := quiet.Snapshot
	delivery, ordinary := snapshot.Delivery, snapshot.Ordinary
	if delivery.Held+delivery.Loaded != 0 || delivery.Retained != 0 ||
		!snapshot.BacklogSince.IsZero() || ordinary.Commands != 0 || ordinary.Retained != 0 {
		r.model.fail("a quiet queue has claims %+v, a backlog since %v, and commands %+v",
			delivery, snapshot.BacklogSince, ordinary)
	}
}

// slowDuring reports whether the queue answered slowly in a time, such as on a busy disk. What it
// did not do then proves nothing.
func slowDuring(events []Event, from, to int64) bool {
	return slices.ContainsFunc(events, func(event Event) bool {
		return event.Kind == "slow" && from <= event.Time && event.Time <= to
	})
}

// checkUndrained requires that a drain that did not end left something to wait for, but nothing
// that was due long before. A slow disk can keep a drain busy for longer than the child waits.
func (r *round) checkUndrained(store *storeCopy, session *Session, events []Event, at int64) {
	busy := slices.ContainsFunc(events, func(event Event) bool {
		ends := event.Kind == "got" || event.Code == "drained"
		return event.Time > at-3e9 && (event.Time < at || ends)
	})
	if busy {
		return
	}
	awaited := false
	for ref, stored := range store.records {
		waits := stored.state == storedReady && !stored.started || stored.state == storedScheduled
		if waits && stored.stateAt < at/1e6-1000 && !session.heldBack(stored) {
			r.model.fail("%v: %+v was not delivered by a drain", ref, stored)
		}
		// An expiry that is due can unblock a record.
		expiresAt := stored.stateAt + session.DeadRetention.Milliseconds()
		expires := stored.state == storedDead && store.blocked > 0 &&
			session.DeadRetention >= 0 && expiresAt <= at/1e6+2
		awaited = awaited || expires || r.model.drainAwaits(r.model.stateOf(ref, stored), at+2e6)
	}
	if !awaited {
		r.model.fail("a drain did not end, although no record was left to run")
	}
}

// lastBusy is when a session without new records stopped waiting for the others.
func lastBusy(events []Event) int64 {
	last := events[0].Time
	for _, event := range events {
		switch event.Kind {
		case "quiet", "stage", "drained":
			return last
		case "got", "nodrain":
			last = event.Time
		}
	}
	return last
}

// checkSettings requires that an offline operation changed only what it is for.
func (r *round) checkSettings(before, after *storeCopy, session *Session) {
	policy := after.policy()
	resized := session.Offline == "resize" && policy == session.NextPolicy
	if policy != r.policy && !resized {
		r.model.fail("%s left the policy %+v", session.Offline, policy)
	}
	sameEpoch := bytes.Equal(after.meta[metaEpoch], before.meta[metaEpoch])
	if !sameEpoch || !bytes.Equal(after.meta[metaUUID], before.meta[metaUUID]) {
		r.model.fail("%s changed the epoch or the UUID", session.Offline)
	}
}

func (r *round) checkOffline(before, after *storeCopy, session *Session, result Event) {
	gaveUp := result.Code == "canceled" && session.OpenTimeout > 0
	if session.Offline == "resize" {
		r.checkResize(before, after, session.NextPolicy, result, gaveUp)
		return
	}
	if gaveUp {
		return
	}
	if result.Code != "" {
		r.model.fail("%s returned %s", session.Offline, result.Text)
		return
	}
	switch session.Offline {
	case "durability":
		if after.durability() != session.NextDurability {
			r.model.fail("ChangeDurability did not store %v", session.NextDurability)
		}
	case "inspect":
		r.checkInspect(after, result)
	}
}

func (r *round) checkResize(
	before, after *storeCopy,
	next durable.Policy,
	result Event,
	gaveUp bool,
) {
	fits := before.pending <= int(next.MaxPendingItems) &&
		before.bytes <= int64(next.MaxPendingPayload) &&
		len(before.records) <= int(next.MaxReceipts) &&
		len(before.producers) <= int(next.MaxProducers) &&
		before.pages <= int64(next.DatabaseLimit/pageBytes)
	// The receipt of a finished record does not say how large its payload was.
	unclear := next.MaxPayload < r.policy.MaxPayload && before.pending < len(before.records)
	allowed := result.Code == "" && fits && !unclear ||
		result.Code == "capacity" && (!fits || unclear)
	if !gaveUp && !allowed {
		r.model.fail("Resize from %+v to %+v returned %q %s, but fits=%t unclear=%t pages=%d",
			r.policy, next, result.Code, result.Text, fits, unclear, before.pages)
	}
	policy := after.policy()
	if result.Decision == durable.Applied && policy != next ||
		result.Decision == durable.NotApplied && policy != r.policy {
		r.model.fail("Resize returned %v, but the policy is %+v", result.Decision, policy)
	}
}

func (r *round) checkInspect(store *storeCopy, result Event) {
	r.checkPeriods(*result.Store, r.periods)
	r.checkCounts(store, *result.Store)
	for i, ref := range result.Records {
		stored, status := store.records[ref], durable.StatusKind(result.Statuses[i])
		var times [2]int64
		if status != durable.StatusAbsent && status != durable.StatusRetired {
			times[0] = stored.acceptedAt
			if status != durable.StatusPending && status != durable.StatusDead {
				times[1] = stored.stateAt
			}
		}
		if result.Times[i] != times {
			r.model.fail("%v: Inspect reports the times %v, but the store holds %v",
				ref, result.Times[i], times)
		}
		for state := range r.model.rec(ref).states {
			if state.kind.status() != status {
				r.model.fail("%v: Inspect reports status %d, but it is %v", ref, status, state.kind)
			}
		}
	}
}
