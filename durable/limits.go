package durable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"time"
)

const (
	maxLimits       = 16
	maxStoredLimits = 64
	maxLimitName    = 64
	defaultPer      = time.Second
	// longestDebt keeps each next free time within the years that 64 bits of nanoseconds hold.
	longestDebt = 64 * 365 * 24 * time.Hour
)

// limitNumber is the key of a limit in the store. Zero means no limit.
type limitNumber uint8

// unknownLimit stands for a name that the store does not have.
const unknownLimit limitNumber = math.MaxUint8

// limitSettings is a valid Limit. The zero value limits nothing.
type limitSettings struct {
	// Limit has the values that apply for a zero Per or Burst.
	Limit
	// interval is zero without a limit on starts.
	interval time.Duration
}

func (l Limit) settings() (limitSettings, error) {
	refused := func(reason string) (limitSettings, error) {
		return limitSettings{}, fmt.Errorf("limit %q: %s: %w", l.Name, reason, ErrInvalidInput)
	}
	switch {
	case l.Name == "" || len(l.Name) > maxLimitName:
		return refused("the name must have 1 to 64 bytes")
	case l.Per < 0:
		return refused("negative Per")
	case l.Starts == 0 && (l.Per != 0 || l.Burst != 0):
		return refused("Per or Burst without Starts")
	case l.Unlimited && (l.Starts != 0 || l.MaxRunning != 0):
		return refused("Unlimited with another number")
	case !l.Unlimited && l.Starts == 0 && l.MaxRunning == 0:
		return refused("neither Starts, MaxRunning, nor Unlimited")
	}
	if l.Starts == 0 {
		return limitSettings{Limit: l}, nil
	}

	l.Per = cmp.Or(l.Per, defaultPer)
	inTenth := int64(l.Starts) * int64(100*time.Millisecond) / int64(l.Per)
	l.Burst = cmp.Or(l.Burst, Count(min(max(2, inTenth), math.MaxUint32)))
	interval := (l.Per-1)/time.Duration(l.Starts) + 1
	if time.Duration(l.Burst) > longestDebt/interval {
		return refused(fmt.Sprintf(
			"Burst %d with Starts %d and Per %v takes more than 64 years", l.Burst, l.Starts, l.Per,
		))
	}
	return limitSettings{Limit: l, interval: interval}, nil
}

func resolveLimits(limits []Limit) ([]limitSettings, error) {
	if len(limits) > maxLimits {
		return nil, fmt.Errorf("%d limits, above %d: %w", len(limits), maxLimits, ErrInvalidInput)
	}
	var resolved []limitSettings
	for index, limit := range limits {
		settings, err := limit.settings()
		if err != nil {
			return nil, err
		}
		repeated := slices.ContainsFunc(limits[:index], func(earlier Limit) bool {
			return earlier.Name == limit.Name
		})
		if repeated {
			return nil, fmt.Errorf("two limits %q: %w", limit.Name, ErrInvalidInput)
		}
		resolved = append(resolved, settings)
	}
	return resolved, nil
}

// limitsWorkingCharge covers the groups of the limits and the lists of their lanes.
func limitsWorkingCharge(limits []limitSettings, items Count) (Bytes, error) {
	var working Bytes
	for _, limit := range limits {
		positions, err := checkedMultiply(Bytes(limit.mostRoom(int(items))), 32)
		if err != nil {
			return 0, err
		}
		list, err := allocationCharge(positions)
		if err != nil {
			return 0, err
		}
		working, err = checkedAdd(working, deliveryGroupCharge+Bytes(laneCount)*list)
		if err != nil {
			return 0, err
		}
	}
	return working, nil
}

func (l limitSettings) limits() bool { return l.interval > 0 || l.MaxRunning > 0 }

// mostRoom is the most records that can be loaded at once.
func (l limitSettings) mostRoom(claims int) int {
	most := int64(claims)
	if l.interval > 0 {
		most = min(most, int64(l.Burst))
	}
	if l.MaxRunning > 0 {
		most = min(most, int64(l.MaxRunning))
	}
	return int(most)
}

// deliveryGroupCharge covers a deliveryGroup.
const deliveryGroupCharge Bytes = 1024

// deliveryGroup holds the ready records of one limit. The zero value is for those without one.
type deliveryGroup struct {
	limitSettings
	number limitNumber
	// place is the index among all groups.
	place int
	// withheld means that only the store has the limit. Its records never load.
	withheld bool

	// The mutex of the queue guards these. Loaded records never exceed the room, so Receive can take
	// each of them. next is the next free time of the rate, on the monotonic clock.
	next time.Time
	// unsaved is set until the store has next.
	unsaved      bool
	loaded, held int
	// ready is the cached count of the store, which includes the loaded and the held records.
	ready Count
	// inLine splits loaded by the line in which the records wait.
	inLine       [laneCount]int
	backlogSince time.Time

	// Only the coordinator uses the rest.
	lanes     [laneCount]deliveryScan
	loadTurns laneTurns
	// searchedAgain lets wakeMissedLanesLocked search only once until a record loads.
	searchedAgain bool
	// loadable and full describe the last choice of a lane.
	loadable [laneCount]bool
	full     bool
}

// room is how many records may start now. Without a start, that of a rate only grows.
func (g *deliveryGroup) room(now time.Time) int {
	if g.withheld {
		return 0
	}
	room := math.MaxInt
	if g.MaxRunning > 0 {
		room = int(g.MaxRunning) - g.held
	}
	if g.interval > 0 {
		credit := time.Duration(g.Burst-1)*g.interval - max(g.next.Sub(now), 0)
		if credit < 0 {
			return 0
		}
		room = min(room, int(credit/g.interval)+1)
	}
	return room
}

// startAfter returns when the rate allows one more start after a number of others. It is not after
// now if that is at once.
func (g *deliveryGroup) startAfter(others int, now time.Time) time.Time {
	free := g.next
	if free.Before(now) {
		free = now
	}
	return free.Add(time.Duration(int64(others)-int64(g.Burst)+1) * g.interval)
}

func (g *deliveryGroup) startLocked(now time.Time) {
	g.held++
	if g.interval == 0 {
		return
	}
	if g.next.Before(now) {
		g.next = now
	}
	g.next = g.next.Add(g.interval)
	g.unsaved = true
}

// waitsForRate reports whether only time gives the group room for a record that waits.
func (g *deliveryGroup) waitsForRate() bool {
	placeFree := g.MaxRunning == 0 || g.held+g.loaded < int(g.MaxRunning)
	return g.full && !g.withheld && g.interval > 0 && g.loaded < int(g.Burst) && placeFree &&
		g.activeLanes() != [laneCount]bool{}
}

func (g *deliveryGroup) activeLanes() (active [laneCount]bool) {
	for index := range g.lanes {
		active[index] = g.lanes[index].active
	}
	return active
}

// wakeLanes leaves out the priorities that sqlite-wal-v1 does not have.
func (g *deliveryGroup) wakeLanes(format Format) {
	if format != FormatV2 {
		g.lanes[normalLane].active = true
		return
	}
	for index := range g.lanes {
		g.lanes[index].active = true
	}
}

// openGroups makes a group for each limit of the session, and then for each other one in the store.
func (q *Queue) openGroups(now time.Time) {
	limits := q.opened.sessionLimits
	wall := now.UnixNano()
	stored := slices.Clone(q.opened.limits)
	order := func(row storedLimit) int {
		place := slices.IndexFunc(limits, func(limit limitSettings) bool {
			return limit.Name == row.name
		})
		if place < 0 {
			return len(limits) + int(row.number)
		}
		return place
	}
	slices.SortFunc(stored, func(a, b storedLimit) int { return cmp.Compare(order(a), order(b)) })
	for _, row := range stored {
		group := &deliveryGroup{
			limitSettings: limitSettings{Limit: Limit{Name: row.name}},
			number:        row.number, withheld: true,
			ready: q.opened.metadata.limited[row.number].ready,
		}
		if place := order(row); place < len(limits) {
			group.limitSettings, group.withheld = limits[place], false
			group.next = now.Add(time.Duration(row.nextFree - wall))
		}
		q.limited = append(q.limited, group)
		group.place = len(q.limited)
		q.numbered[row.number] = group
	}
	for group := range q.groups() {
		group.wakeLanes(q.config.Policy.Format)
	}
}

// groups yields the group without a limit first.
func (q *Queue) groups() iter.Seq[*deliveryGroup] {
	return func(yield func(*deliveryGroup) bool) {
		for index := range len(q.limited) + 1 {
			if !yield(q.groupAt(index)) {
				return
			}
		}
	}
}

func (q *Queue) groupAt(index int) *deliveryGroup {
	if index == 0 {
		return &q.unlimited
	}
	return q.limited[index-1]
}

func (q *Queue) groupOf(number limitNumber) *deliveryGroup {
	if number == 0 {
		return &q.unlimited
	}
	return q.numbered[number]
}

func (q *Queue) groupNamed(name string) *deliveryGroup {
	for _, group := range q.limited {
		if group.Name == name {
			return group
		}
	}
	return nil
}

// limitLane names a lane of a limit.
type limitLane struct {
	limit limitNumber
	lane  lane
}

// limitNumbers returns nil if no entry has a limit. The names never change during a session.
func (q *Queue) limitNumbers(entries []Entry) []limitNumber {
	var numbers []limitNumber
	for index, entry := range entries {
		if entry.LimitName == "" {
			continue
		}
		if numbers == nil {
			numbers = make([]limitNumber, len(entries))
		}
		numbers[index] = unknownLimit
		if group := q.groupNamed(entry.LimitName); group != nil {
			numbers[index] = group.number
		}
	}
	return numbers
}

func limitAt(numbers []limitNumber, index int) limitNumber {
	if numbers == nil {
		return 0
	}
	return numbers[index]
}

func (q *Queue) acceptsLimit(number limitNumber) bool {
	return number == 0 || (number != unknownLimit && !q.groupOf(number).withheld)
}

// nameLimit adds the limit to an error of a submission, because the queue does not keep the names.
func nameLimit(err error, entries []Entry) error {
	var about *recordError
	if !errors.Is(err, ErrUnknownLimit) || !errors.As(err, &about) {
		return err
	}
	for _, entry := range entries {
		if entry.ID == about.id {
			return &recordError{id: entry.ID, err: fmt.Errorf(
				"record %s with limit %q, which Config.Limits does not have: %w",
				entry.ID.text(), entry.LimitName, ErrUnknownLimit,
			)}
		}
	}
	return err
}

// deliverableItems leaves out the records that no session with these limits delivers.
func (q *Queue) deliverableItems() Count {
	metadata := &q.opened.metadata
	deliverable := metadata.deliverableItems()
	for _, group := range q.limited {
		if group.withheld {
			counts := metadata.limited[group.number]
			deliverable -= counts.ready + counts.retrying
		}
	}
	return deliverable
}

// nextRoomLocked returns when a rate next allows a record that waits to load, or zero.
func (q *Queue) nextRoomLocked() time.Time {
	if len(q.limited) == 0 || q.deliveryStopped {
		return time.Time{}
	}
	var earliest time.Time
	now := time.Now()
	for _, group := range q.limited {
		if !group.waitsForRate() {
			continue
		}
		at := group.startAfter(group.loaded, now)
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	return earliest
}

// wakeForRoomLocked makes the coordinator load again if a rate allows it. Otherwise, it returns
// when that will be, or zero.
func (q *Queue) wakeForRoomLocked() time.Time {
	next := q.nextRoomLocked()
	if next.IsZero() || time.Until(next) > 0 {
		return next
	}
	q.deliveryDirty = true
	return time.Time{}
}

// rateLoadsLocked reports whether the next dispatch may load a record that waited for a rate.
func (q *Queue) rateLoadsLocked(now time.Time) bool {
	return q.deliveryDirty && !q.deliveryStopped &&
		slices.ContainsFunc(q.limited, func(group *deliveryGroup) bool {
			return group.interval > 0 && group.loaded < group.room(now) &&
				group.activeLanes() != [laneCount]bool{}
		})
}

// timerAt returns nil, which never fires, for a zero time.
func timerAt(at time.Time) <-chan time.Time {
	if at.IsZero() {
		return nil
	}
	return time.After(time.Until(at))
}

// LimitStats describes one limit of the session or of the store.
type LimitStats struct {
	// Limit has the settings of the session, with the values that apply if Per or Burst is zero in
	// Config.Limits. It has only the name if Configured is false.
	Limit Limit
	// Configured is false if the session does not have the limit but the store has records for it or
	// needs its rate. No record of it starts, and a drain does not wait for them.
	Configured bool
	// Ready counts the ready records that no caller holds. After the end of the session, it includes
	// those that a caller still had.
	Ready Count
	// Held counts the records that callers hold.
	Held Count
	// NextStart is the time from which Limit.Starts allows the next start. It is zero if that is now,
	// and without a limit on starts.
	NextStart time.Time
	// HeldSince is when a caller received the record that is held the longest. It is zero without one.
	HeldSince time.Time
	// BacklogSince is like Snapshot.BacklogSince, for the records of this limit.
	BacklogSince time.Time
}

// Limits returns the limits in the order of Config.Limits, and then those that only the store has.
// Like [Queue.Snapshot], it reads only cached values.
func (q *Queue) Limits() []LimitStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	var heldSince [maxStoredLimits + 1]time.Time
	if q.snapshot.Delivery.Held > 0 {
		for index := range q.claims {
			slot := &q.claims[index]
			since := &heldSince[slot.limit]
			if slot.acquired && (since.IsZero() || slot.heldSince.Before(*since)) {
				*since = slot.heldSince
			}
		}
	}
	stats := make([]LimitStats, 0, len(q.limited))
	for _, group := range q.limited {
		limit := LimitStats{
			Limit: group.Limit, Configured: !group.withheld,
			Ready: group.ready - Count(group.held), Held: Count(group.held),
			HeldSince: heldSince[group.number], BacklogSince: group.backlogSince,
		}
		if group.interval > 0 {
			limit.NextStart = futureOnly(group.startAfter(0, now), now)
		}
		stats = append(stats, limit)
	}
	return stats
}

func futureOnly(at, now time.Time) time.Time {
	if !at.After(now) {
		return time.Time{}
	}
	return at.Round(0)
}

// longestHeldLocked returns the claim of a limit that a caller has held the longest, or -1.
func (q *Queue) longestHeldLocked(number limitNumber) int {
	longest := -1
	for index := range q.claims {
		slot := &q.claims[index]
		if !slot.acquired || slot.limit != number {
			continue
		}
		if longest < 0 || slot.heldSince.Before(q.claims[longest].heldSince) {
			longest = index
		}
	}
	return longest
}

// storedLimit is a row of the limits table. nextFree is in nanoseconds of the wall clock.
type storedLimit struct {
	number   limitNumber
	name     string
	nextFree int64
}

const (
	readLimitsQuery = `SELECT CASE WHEN typeof(number)='integer' THEN number ELSE 0 END,
 CASE WHEN typeof(name)='blob' AND length(name) BETWEEN 1 AND 64 THEN name END,
 CASE WHEN typeof(next_free)='blob' AND length(next_free)=8 THEN next_free END
 FROM limits ORDER BY number LIMIT 65`
	insertLimitQuery = "INSERT INTO limits VALUES(?,?,?)"
	deleteLimitQuery = "DELETE FROM limits WHERE number=?"
	updateLimitQuery = "UPDATE limits SET next_free=? WHERE number=?"
)

// readLimits requires a validated schema. It returns none for v1.
func (s *store) readLimits(ctx context.Context, format Format) (_ []storedLimit, err error) {
	if format != FormatV2 {
		return nil, nil
	}
	rows, err := s.conn.QueryContext(ctx, readLimitsQuery)
	if err != nil {
		return nil, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	var limits []storedLimit
	last := int64(0)
	for rows.Next() {
		var number int64
		var name, encoded []byte
		if err := rows.Scan(&number, &name, &encoded); err != nil {
			return nil, classifySQLError(err)
		}
		if number <= last || number > maxStoredLimits || name == nil || encoded == nil {
			return nil, corrupt("limit")
		}
		last = number
		nextFree, err := decodeUint64(encoded)
		if err != nil {
			return nil, err
		}
		repeated := slices.ContainsFunc(limits, func(other storedLimit) bool {
			return other.name == string(name)
		})
		if repeated || nextFree > math.MaxInt64 {
			return nil, corrupt("name or time of a limit")
		}
		limits = append(limits, storedLimit{
			number: limitNumber(number), name: string(name), nextFree: int64(nextFree),
		})
	}
	return limits, classifySQLError(rows.Err())
}

// limitsForSession returns the rows that the session needs. It leaves out a row that says nothing
// anymore.
func (s *validatedStore) limitsForSession(now time.Time) ([]storedLimit, error) {
	var rows []storedLimit
	taken := [maxStoredLimits + 1]bool{0: true}
	missing := slices.Clone(s.sessionLimits)
	for _, row := range s.limits {
		place := slices.IndexFunc(missing, func(limit limitSettings) bool {
			return limit.Name == row.name
		})
		if place < 0 {
			if s.pendingOfLimit[row.number] == 0 && row.nextFree <= now.UnixNano() {
				continue
			}
		} else {
			if limit := missing[place]; limit.interval > 0 {
				furthest := now.Add(time.Duration(limit.Burst) * limit.interval)
				row.nextFree = max(min(row.nextFree, furthest.UnixNano()), 0)
			}
			missing = slices.Delete(missing, place, place+1)
		}
		taken[row.number] = true
		rows = append(rows, row)
	}
	for _, limit := range missing {
		number := slices.Index(taken[:], false)
		if number < 0 {
			return nil, fmt.Errorf(
				"no room for limit %q, because pending records or rates of other limits use all %d: %w",
				limit.Name, maxStoredLimits, ErrCapacity,
			)
		}
		taken[number] = true
		rows = append(rows, storedLimit{number: limitNumber(number), name: limit.Name})
	}
	return rows, nil
}

func (s *store) writeLimits(ctx context.Context, previous, next []storedLimit) error {
	numberOf := func(rows []storedLimit, wanted storedLimit) int {
		return slices.IndexFunc(rows, func(row storedLimit) bool {
			return row.number == wanted.number && row.name == wanted.name
		})
	}
	for _, row := range previous {
		if numberOf(next, row) >= 0 {
			continue
		}
		if err := s.changeOne(ctx, deleteLimitQuery, row.number); err != nil {
			return err
		}
	}
	for _, row := range next {
		encoded := encodeUint64(uint64(row.nextFree))
		place := numberOf(previous, row)
		var err error
		switch {
		case place < 0:
			err = s.changeOne(ctx, insertLimitQuery, row.number, []byte(row.name), encoded[:])
		case previous[place] != row:
			err = s.changeOne(ctx, updateLimitQuery, encoded[:], row.number)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// saveRates stores the next free time of each limit that Receive has started records of. It can
// include starts of a later command, which only delays the others after a crash.
func (q *Queue) saveRates(ctx context.Context) error {
	var rows []storedLimit
	q.mu.Lock()
	now := time.Now()
	for _, group := range q.limited {
		if group.unsaved {
			group.unsaved = false
			// The wall clock can have changed since next was set.
			nextFree := now.Add(group.next.Sub(now)).UnixNano()
			rows = append(rows, storedLimit{number: group.number, nextFree: nextFree})
		}
	}
	q.mu.Unlock()
	for _, row := range rows {
		encoded := encodeUint64(uint64(max(row.nextFree, 0)))
		if err := q.opened.storage.changeOne(ctx, updateLimitQuery, encoded[:], row.number); err != nil {
			return err
		}
	}
	return nil
}
