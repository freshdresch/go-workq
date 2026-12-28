//go:build unix

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"

	"github.com/mattn/go-sqlite3"

	"github.com/freshdresch/go-workq/durable"
)

// round uses one store for many sessions, with the same kinds of records in all of them.
type round struct {
	dir, storeDir, executable string

	rng        *rand.Rand
	big        bool // many small records, so that background work needs several batches
	content    uint64
	maxPayload int
	keys, jobs int
	priorities bool
	limits     map[limitID]durable.Limit
	settling   bool // The last session submits nothing and is not killed.

	// What the store holds.
	policy     durable.Policy
	durability durable.Durability
	periods    [2]time.Duration // zero for never set
	newest     []uint64         // by producer, the last sequence that a session used

	model        *model
	maybeFloor   map[int][]int64
	rivalWon     bool
	accepted     map[uint64]int64     // acceptance times by acceptance order, in ms
	orders       map[recordRef]uint64 // of records whose order did not change during the session
	ordersBefore map[recordRef]uint64
	acceptedAt   map[recordRef]int64 // as stored before or after the session
	moves        map[recordRef]moveWindow
	rated        map[limitID][]*limitedStart // all starts that count for a rate

	clock *wallClock

	failures []string // violations that no step of the wall clock can cause
	overdue  bool     // An interruption came while a session ran for much too long.

	sessions, kills, calls, deliveries int
	covered                            map[string]int
}

func newRound(dir string, rng *rand.Rand) (*round, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	r := &round{
		dir: dir, storeDir: filepath.Join(dir, "store"), executable: executable,
		rng: rng, content: rng.Uint64(), big: rng.IntN(8) == 0,
		maxPayload: pick(rng, 200, 4096, 16000, 60000),
		durability: durable.Durability(rng.IntN(2)),
		keys:       pick(rng, 0, 1, 3, 20, 200),
		jobs:       pick(rng, 0, 2, 3, 6),
		priorities: rng.IntN(4) > 0,
		newest:     make([]uint64, 6),
		maybeFloor: map[int][]int64{},
		accepted:   map[uint64]int64{},
		rated:      map[limitID][]*limitedStart{},
		clock:      newWallClock(),
		covered:    map[string]int{},
	}
	if r.big {
		r.maxPayload = 200
	}
	if rng.IntN(4) > 0 {
		r.limits = randomLimits(rng)
	}
	r.policy = r.randomPolicy()
	r.model = newModel(r)
	return r, os.MkdirAll(r.storeDir, 0700)
}

func pick[T any](rng *rand.Rand, values ...T) T { return values[rng.IntN(len(values))] }

// saw counts what a run covered, so that a change that no longer reaches something is noticed.
func (r *round) saw(what string) { r.covered[what]++ }

func (r *round) summary() string {
	return fmt.Sprintf(
		"%d sessions, %d kills, %d calls, %d deliveries, %d records, "+
			"payload %d, %d jobs, %d keys, %d limits",
		r.sessions, r.kills, r.calls, r.deliveries, len(r.model.records),
		r.maxPayload, r.jobs, r.keys, len(r.limits),
	)
}

func (r *round) fail(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *round) failed() bool { return len(r.failures)+len(r.model.violations) > 0 }

// run returns an error for a problem of this program, and none for a violation.
func (r *round) run(ctx context.Context) error {
	watching, stop := context.WithCancel(ctx)
	defer stop()
	go r.clock.watch(watching)

	start := time.Now()
	store := &storeCopy{producers: map[int]bool{}}
	for !r.settling {
		var err error
		r.settling = time.Since(start) >= roundTime
		r.sessions++
		r.saw("sessions")
		if !r.settling && r.rng.IntN(4) == 0 {
			store, err = r.offline(ctx, store)
		} else {
			store, err = r.online(ctx, store)
		}
		if err != nil || ctx.Err() != nil || r.clock.step() != 0 || r.failed() {
			return err
		}
		r.adopt(store)
	}
	return nil
}

func (r *round) randomPolicy() durable.Policy {
	rng := r.rng
	policy := durable.Policy{
		MaxPayload:        durable.Bytes(r.maxPayload),
		MaxCodec:          13,
		MaxPendingItems:   pick[durable.Count](rng, 5, 20, 100, 1000),
		MaxPendingPayload: durable.Bytes(r.maxPayload) * pick[durable.Bytes](rng, 1, 3, 30),
		MaxProducers:      pick[durable.Count](rng, 3, 5, 100),
		DatabaseLimit:     pageBytes * pick[durable.Bytes](rng, 60, 80, 120, 250, 1000, 8000),
	}
	if r.big {
		policy.MaxPendingItems, policy.MaxPendingPayload = 4096, 16<<20
	}
	policy.MaxReceipts = policy.MaxPendingItems * pick[durable.Count](rng, 1, 5, 20, 100)
	if r.jobs > 0 && rng.IntN(4) > 0 { // A full queue refuses most submissions before it skips any.
		policy.MaxPendingItems = max(policy.MaxPendingItems, 100)
		policy.MaxPendingPayload = max(policy.MaxPendingPayload, durable.Bytes(r.maxPayload)*30)
		policy.MaxReceipts, policy.MaxProducers = 100_000, 100
		policy.DatabaseLimit = pageBytes * 8000
	}
	return policy
}

func roundUp8(size durable.Bytes) durable.Bytes { return (size + 7) &^ 7 }

// largestDelivery is what one record can need of Delivery.Retained.
func largestDelivery(policy durable.Policy) durable.Bytes {
	return 2*roundUp8(policy.MaxPayload) + 2*roundUp8(policy.MaxCodec) + 576
}

func (r *round) randomRuntime() durable.RuntimeConfig {
	rng := r.rng
	runtime, err := durable.DefaultRuntime(r.policy)
	if err != nil {
		panic(err) // randomPolicy returns only valid policies.
	}
	sqlite := &runtime.SQLite
	sqlite.Cache = pick[durable.Bytes](rng, 64<<10, 8<<20)
	sqlite.Mmap = pick[durable.Bytes](rng, 0, 16<<20)
	sqlite.CheckpointInterval = pick(
		rng, 3*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond, time.Second,
	)
	sqlite.CheckpointTrigger = pick[durable.Bytes](rng, 40<<10, 300<<10, 4<<20)
	if rng.IntN(12) == 0 { // The session then comes to need maintenance.
		sqlite.WALRefusal = sqlite.CheckpointTrigger + pick[durable.Bytes](rng, 8<<10, 100<<10)
	}
	if r.big {
		r.setBigBudgets(&runtime)
	} else {
		r.setSmallBudgets(&runtime)
	}
	return runtime
}

func (r *round) encodedEntry() durable.Bytes {
	return entryOverhead + r.policy.MaxPayload + r.policy.MaxCodec
}

func (r *round) setBigBudgets(runtime *durable.RuntimeConfig) {
	runtime.Delivery.Items, runtime.Delivery.ReceiveItems = 700, 200
	runtime.Batches.SubmitItems, runtime.Batches.SubmitEncoded = 200, 200*r.encodedEntry()
	runtime.Batches.AckItems, runtime.Batches.LookupItems = 200, 8
	runtime.Group.Operations = 400
	runtime.Group.Encoded = runtime.Batches.SubmitEncoded * pick[durable.Bytes](r.rng, 1, 3)
	runtime.Ordinary.Retained = 5 * runtime.Batches.SubmitEncoded
	runtime.Progress.Retained = 64 << 10
}

// setSmallBudgets often chooses the smallest valid values, so that each budget matters.
func (r *round) setSmallBudgets(runtime *durable.RuntimeConfig) {
	rng, batches, group := r.rng, &runtime.Batches, &runtime.Group
	batches.SubmitItems = pick[durable.Count](rng, 1, 4, 20)
	batches.SubmitEncoded = r.encodedEntry() * pick[durable.Bytes](rng, 1, 3)
	batches.AckItems = pick[durable.Count](rng, 1, 3, 20)
	batches.LookupItems = 8

	runtime.Ordinary.Commands = pick[durable.Count](rng, 1, 3, 64)
	runtime.Ordinary.Retained = 4*batches.SubmitEncoded + 10_000
	runtime.Progress.Commands = pick[durable.Count](rng, 1, 3, 64)
	acks := durable.Bytes(batches.AckItems)
	// PROFILE.md gives the smallest valid budget.
	leastProgress := 256 + 2*(roundUp8(56*acks)+roundUp8(18*acks)+roundUp8(40*acks))
	runtime.Progress.Retained = leastProgress + pick[durable.Bytes](rng, 0, 200, 4000)

	group.Commands = pick[durable.Count](rng, 1, 3, 64)
	group.Operations = max(batches.SubmitItems, batches.AckItems) *
		pick[durable.Count](rng, 1, 10)
	group.Encoded = max(batches.SubmitEncoded, 56*acks) * pick[durable.Bytes](rng, 1, 4)
	group.MaxDelay = pick(rng, 0, 0, 1, time.Millisecond)

	delivery := &runtime.Delivery
	delivery.Items = pick[durable.Count](rng, 1, 2, 5, 20, 64)
	delivery.ReceiveItems = min(delivery.Items, pick[durable.Count](rng, 1, 3, 32))
	delivery.Retained = largestDelivery(r.policy) * pick[durable.Bytes](rng, 1, 2, 10)
	delivery.ScanRows = pick[durable.Count](rng, 1, 3, 256)

	runtime.Maintenance.CleanupRows = pick[durable.Count](rng, 1, 10, 256)
	runtime.Maintenance.CleanupEncoded = pick[durable.Bytes](rng, 147, 5000, 64<<10)
	runtime.Maintenance.MaxCommandTurns = pick[durable.Count](rng, 1, 8)
}

func (r *round) newSession(offline string) *Session {
	rng := r.rng
	session := &Session{
		Dir: r.storeDir, Seed: rng.Uint64(), Content: r.content,
		Policy: r.policy, Durability: r.durability, Runtime: r.randomRuntime(),
		MaxAttempts: pick(rng, 0, 1, 2, 3, 4), DefaultDelays: rng.IntN(12) == 0,
		Newest: r.newest, MaxPayload: r.maxPayload, Keys: r.keys, Priorities: r.priorities,
		Jobs: r.jobs,
		Run:  time.Duration(20+rng.IntN(500)) * time.Millisecond,
		End: pick(
			rng, "kill", "kill", "kill", "kill",
			"abort", "close", "closecanceled", "cancel", "stopdelivery",
			"drain", "drain", "drain", "drain", "quiet",
		),
		Submitters: pick(rng, 1, 2, 4), Consumers: pick(rng, 1, 2, 4),
		Worker: rng.IntN(3) == 0, Peek: rng.IntN(4) > 0, Cancels: pick(rng, 0, 5, 15, 40),
		Offline: offline,
	}
	stages := r.keys > 0 && rng.IntN(4) == 0 || len(r.limits) > 0 && rng.IntN(6) == 0 ||
		r.priorities && rng.IntN(8) == 0
	if stages {
		session.End = "stage"
	}
	if rng.IntN(12) == 0 {
		session.OpenTimeout = time.Duration(rng.IntN(20_000)) * time.Microsecond
	}
	if r.big {
		session.Run = time.Duration(200+rng.IntN(1500)) * time.Millisecond
	}
	if r.settling {
		session.End, session.OpenTimeout, session.Submitters = "quiet", 0, 0
	}
	session.Leak = session.End != "drain" && session.End != "quiet" && rng.IntN(2) == 0
	if offline == "" {
		session.Set[0] = pick(
			rng, -1, -5, 0, 0, week, 30*time.Millisecond, 300*time.Millisecond, time.Second,
		)
		session.Set[1] = pick(
			rng, -1, 0, 0, week, 30*time.Millisecond, 300*time.Millisecond, time.Second,
		)
		session.Pause = rng.IntN(5) == 0
	}
	return session
}

const week = 7 * 24 * time.Hour

// choosePeriods returns what the store holds after an Open, and sets what the session applies.
func (r *round) choosePeriods(session *Session) [2]time.Duration {
	next := r.periods
	for i, set := range session.Set {
		if set != 0 && !session.Pause {
			next[i] = max(set, -1)
		}
	}
	session.Retention, session.DeadRetention = cmp.Or(next[0], week), cmp.Or(next[1], week)
	if session.Pause || session.Retention < 0 || session.Retention == week {
		session.Retention = 0 // No run takes a week.
	}
	if session.Pause {
		session.DeadRetention = -1
	}
	return next
}

// killTime returns when to kill a session, or a negative time.
func (r *round) killTime(session *Session) time.Duration {
	if r.settling || session.End != "kill" && r.rng.IntN(5) > 0 {
		return -1
	}
	if r.rng.IntN(3) == 0 { // This is often during Open.
		return time.Duration(r.rng.IntN(60_000)) * time.Microsecond
	}
	return session.Run/2 + time.Duration(30+r.rng.IntN(700))*time.Millisecond
}

func (r *round) online(ctx context.Context, before *storeCopy) (*storeCopy, error) {
	session := r.newSession("")
	session.Limits = r.sessionLimits()
	periods := r.choosePeriods(session)
	r.model.session = session
	r.rivalWon = false
	events, killed, err := r.launch(ctx, session, r.killTime(session))
	if err != nil {
		return nil, err
	}
	r.countEnd(session, events, killed)
	after, err := r.readStore()
	if after == nil {
		return nil, err
	}

	r.noteOrders(before, after, events)
	r.model.countSubmissions(before, events)
	r.replay(before, session, events, periods)
	opened := find(events, "opened") != nil
	wasSet := after.periods == periods || !opened && after.periods == r.periods
	if after.exists && !wasSet {
		r.model.fail("the store holds the periods %v, but expected %v (opened %t, before %v)",
			after.periods, periods, opened, r.periods)
	}
	r.periods = after.periods
	r.checkAccepted(before, after, events)
	r.model.checkMoves(before, after, events)
	r.model.checkKeys(after)
	if len(events) > 0 && !killed {
		r.model.checkStalled(after, lastBusy(events), events)
	}
	r.model.compare(after, time.Now().UnixNano())
	r.model.checkBounds()
	if len(r.model.violations) == 0 {
		r.checkEnding(before, after, session, events)
	}
	return after, nil
}

func (r *round) countEnd(session *Session, events []Event, killed bool) {
	switch {
	case !killed:
		r.saw("sessions that ended with " + session.End)
	case find(events, "opened") == nil:
		r.kills++
		r.saw("kills during Open")
	default:
		r.kills++
		r.saw("kills after Open")
	}
	if session.Worker {
		r.saw("sessions with worker.Run")
	}
}

// noteOrders finds the acceptance orders that the model can use for the events of a session.
func (r *round) noteOrders(before, after *storeCopy, events []Event) {
	r.findMoves(before, events)
	r.orders, r.ordersBefore = map[recordRef]uint64{}, map[recordRef]uint64{}
	r.acceptedAt = map[recordRef]int64{}
	for ref, stored := range after.records {
		r.orders[ref], r.acceptedAt[ref] = stored.order, stored.acceptedAt
	}
	for ref, stored := range before.records {
		r.acceptedAt[ref] = cmp.Or(r.acceptedAt[ref], stored.acceptedAt)
		r.ordersBefore[ref] = stored.order
		_, moved := r.moves[ref]
		if now, ok := r.orders[ref]; ok && now != stored.order && !moved {
			delete(r.orders, ref) // The ID came back after its receipt was removed.
		}
	}
}

// replay passes the events of a session to the model.
func (r *round) replay(
	before *storeCopy,
	session *Session,
	events []Event,
	periods [2]time.Duration,
) {
	m := r.model
	opened := find(events, "opened")
	m.producers = maps.Clone(before.producers)
	// Half a page is enough for the error and the Ack of a stored record.
	m.pages = before.pages - before.free + int64(before.pending)/2 + 50
	for _, event := range events {
		if event.Snapshot != nil {
			m.checkBudgets(*event.Snapshot)
			m.checkSnapshot(*event.Snapshot, *opened.Snapshot)
		}
		for _, ref := range event.Records {
			r.newest[ref.Producer] = max(r.newest[ref.Producer], ref.Sequence)
		}
		switch event.Kind {
		case "opening":
			m.open(event.Time, opened)
		case "openerr":
			inUse := event.Code == "inuse" && r.rivalWon
			gaveUp := event.Code == "canceled" && session.OpenTimeout > 0
			if !inUse && !gaveUp {
				m.fail("Open failed: %s", event.Text)
			}
		case "opened":
			r.checkPeriods(event.Snapshot.Store, periods)
			began, slack := nanos(event.Snapshot.OpenedAt), r.clock.slack()
			if began < m.openedAt-slack || began > event.Time+slack {
				m.fail("OpenedAt is %d, but Open ran from %d to %d", began, m.openedAt, event.Time)
			}
			// Open drops the canceled records.
			pending := before.pending - before.canceled
			size := before.bytes - before.canceledBytes
			counts := event.Snapshot.Store.Counts
			if int(counts.PendingItems) != pending || int64(counts.PendingPayload) != size {
				m.fail("after Open, Snapshot counts %+v, but the store held %d pending with %d bytes",
					counts, pending, size)
			}
		case "end":
			m.checkOutcomes(event.Snapshot.Outcomes)
			if event.Code == "storage" || event.Code == "other" && session.End != "abort" {
				m.fail("Close returned %s", event.Text)
			}
		default:
			m.event(event)
		}
	}
}

func (r *round) offline(ctx context.Context, before *storeCopy) (*storeCopy, error) {
	if !before.exists {
		return before, nil
	}
	rng, m := r.rng, r.model
	session := r.newSession(
		pick(rng, "inspect", "inspect", "maintain", "resize", "resize", "durability"),
	)
	session.NextDurability = durable.Durability(rng.IntN(2))
	copy(session.UUID[:], before.meta[metaUUID])
	next := r.randomPolicy()
	next.MaxPayload = pick(rng, r.policy.MaxPayload, durable.Bytes(r.maxPayload))
	next.MaxPendingPayload = max(next.MaxPendingPayload, next.MaxPayload)
	// Leave the reserve, because the documentation promises nothing without it.
	least := before.pages - before.free + reserve(before.pending, len(before.producers)) + 24
	next.DatabaseLimit = max(next.DatabaseLimit, durable.Bytes(least)*pageBytes)
	session.NextPolicy = next
	r.choosePeriods(session)

	killAfter := time.Duration(-1)
	if rng.IntN(2) == 0 {
		killAfter = time.Duration(rng.IntN(60_000)) * time.Microsecond
	}
	m.session = session
	events, killed, err := r.launch(ctx, session, killAfter)
	if err != nil {
		return nil, err
	}
	r.saw("offline " + session.Offline)
	if killed {
		r.kills++
		r.saw("kills of an offline operation")
	}
	after, err := r.readStore()
	if after == nil {
		return nil, err
	}

	if after.periods != r.periods {
		m.fail("%s changed the periods from %v to %v", session.Offline, r.periods, after.periods)
	}
	r.checkAccepted(before, after, nil)
	m.checkKeys(after)
	m.compare(after, time.Now().UnixNano())
	r.checkSettings(before, after, session)
	if returned := find(events, "offlined"); returned != nil {
		r.checkOffline(before, after, session, *returned)
	}
	return after, nil
}

// adopt takes the settings that the store holds, which a killed Resize may have changed.
func (r *round) adopt(store *storeCopy) {
	if store.exists {
		r.policy, r.durability = store.policy(), store.durability()
	}
}

// readStore returns nil without an error for a damaged store.
func (r *round) readStore() (*storeCopy, error) {
	exists, err := r.copyFiles()
	if err != nil {
		return nil, fmt.Errorf("copy the store: %w", err)
	}
	store, err := r.readCopy(exists)
	var failed sqlite3.Error
	if errors.As(err, &failed) && isOurs(failed.Code) {
		return nil, fmt.Errorf("read the copy of the store: %w", err)
	}
	if err != nil {
		r.fail("the store is damaged: %v", err)
		return nil, nil
	}
	return store, nil
}

// isOurs reports whether SQLite had a problem with the new copy that damage does not cause.
func isOurs(code sqlite3.ErrNo) bool {
	switch code {
	case sqlite3.ErrFull, sqlite3.ErrIoErr, sqlite3.ErrCantOpen, sqlite3.ErrNomem:
		return true
	}
	return false
}
