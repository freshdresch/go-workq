package durable

import (
	"bytes"
	"iter"
	"slices"
	"time"
)

// lane holds the ready records of one group and priority. The most urgent lane is the first.
type lane uint8

const (
	highLane lane = iota
	normalLane
	lowLane
	laneCount
)

func laneOf(priority Priority) lane { return lane(PriorityHigh - priority) }

func (l lane) priority() Priority { return PriorityHigh - Priority(l) }

// higherPerLower leaves one turn in ten to the lanes below a busy one.
const higherPerLower = 9

// laneTurns shares the turns among the lanes that have records.
type laneTurns struct {
	// highs counts the turns of the high lane since the last one of a lower lane, and normals those
	// of the normal lane since the last one of the low lane. Both stop at higherPerLower.
	highs, normals uint8
}

func (t laneTurns) choose(waiting [laneCount]bool) (chosen lane, ok bool) {
	lowerDue := t.highs >= higherPerLower && (waiting[normalLane] || waiting[lowLane])
	if waiting[highLane] && !lowerDue {
		return highLane, true
	}
	lowDue := t.normals >= higherPerLower && waiting[lowLane]
	if waiting[normalLane] && !lowDue {
		return normalLane, true
	}
	return lowLane, waiting[lowLane]
}

// mostUrgent returns the low lane if none is marked.
func mostUrgent(lanes [laneCount]bool) lane {
	for each, marked := range lanes {
		if marked {
			return lane(each)
		}
	}
	return lowLane
}

func (t *laneTurns) count(taken lane) {
	switch taken {
	case highLane:
		t.highs = min(t.highs+1, higherPerLower)
	case normalLane:
		t.highs, t.normals = 0, min(t.normals+1, higherPerLower)
	default:
		*t = laneTurns{}
	}
}

// claimLink is the index of a claim plus one, so that zero ends a line.
type claimLink int32

// loadedLine links the claims of one priority that no caller has received, whatever their group. A
// limited record that has the turn of the lower lanes is in the line of the lane that gave way, so
// a long line of other lower records cannot hold up the urgent ones of its limit.
type loadedLine struct {
	oldest, newest claimLink
	count          int
}

func (q *Queue) addLoadedLocked(index int) {
	slot, link := &q.claims[index], claimLink(index+1)
	line := &q.loaded[slot.line]
	slot.older = line.newest
	if line.newest == 0 {
		line.oldest = link
	} else {
		q.claims[line.newest-1].newer = link
	}
	line.newest = link
	line.count++
	group := q.groupOf(slot.limit)
	group.loaded++
	group.inLine[slot.line]++
}

func (q *Queue) removeLoadedLocked(index int) {
	slot := &q.claims[index]
	line := &q.loaded[slot.line]
	if slot.older == 0 {
		line.oldest = slot.newer
	} else {
		q.claims[slot.older-1].newer = slot.newer
	}
	if slot.newer == 0 {
		line.newest = slot.older
	} else {
		q.claims[slot.newer-1].older = slot.older
	}
	slot.older, slot.newer = 0, 0
	line.count--
	group := q.groupOf(slot.limit)
	group.loaded--
	group.inLine[slot.line]--
}

// loadedLocked counts the records that Receive can take.
func (q *Queue) loadedLocked() int {
	total := 0
	for _, line := range q.loaded {
		total += line.count
	}
	return total
}

// takeLoadedLocked requires a loaded record. It returns the index of the claim to receive next.
func (q *Queue) takeLoadedLocked() int {
	var waiting [laneCount]bool
	for each, line := range q.loaded {
		waiting[each] = line.count > 0
	}
	chosen, _ := q.receiveTurns.choose(waiting)
	q.receiveTurns.count(chosen)
	index := int(q.loaded[chosen].oldest - 1)
	q.removeLoadedLocked(index)
	return index
}

// unloadableLocked yields the claims that a record of a lane may push out, in the order in which
// they go. The last loaded record of each line stays, and a tenth of all loaded records stays for
// the lower lanes, because Receive could otherwise never give those lanes their turns. It treats
// the claim at without, unless that is negative, as gone.
func (q *Queue) unloadableLocked(above lane, without int) iter.Seq[int] {
	return func(yield func(int) bool) {
		var counts [laneCount]int
		loaded, lower := 0, 0
		for each, line := range q.loaded {
			counts[each] = line.count
			if without >= 0 && q.claims[without].line == lane(each) {
				counts[each]--
			}
			loaded += counts[each]
			if lane(each) > above {
				lower += counts[each]
			}
		}
		for each := lowLane; each > above; each-- {
			link := q.loaded[each].newest
			for range counts[each] - 1 {
				if lower <= (loaded+9)/10 {
					return
				}
				index := int(link - 1)
				if index == without {
					index = int(q.claims[index].older - 1)
				}
				link = q.claims[index].older
				if !yield(index) {
					return
				}
				loaded--
				lower--
			}
		}
	}
}

func (q *Queue) canUnloadLocked(above lane) bool {
	for range q.unloadableLocked(above, -1) {
		return true
	}
	return false
}

// replaceableLocked returns the newest loaded record of a group in a line below a lane, the lowest
// line first, or -1. A record that has the turn of the lower lanes is in a higher line, so it
// stays.
func (q *Queue) replaceableLocked(group *deliveryGroup, above lane) int {
	for each := lowLane; each > above; each-- {
		if group.inLine[each] == 0 {
			continue
		}
		for link := q.loaded[each].newest; link != 0; link = q.claims[link-1].older {
			if q.claims[link-1].limit == group.number {
				return int(link - 1)
			}
		}
	}
	return -1
}

func (q *Queue) freeClaimLocked() int {
	for index := range q.claims {
		if !q.claims[index].used {
			return index
		}
	}
	return -1
}

// makeRoomLocked unloads records of lower lanes until a record of a lane fits, and returns a free
// claim for it. If its group has no room, it takes the place of a less urgent record of the group.
// It unloads none if that would not be enough. The index is then negative if there is no claim, and
// otherwise the memory is too small.
func (q *Queue) makeRoomLocked(
	group *deliveryGroup,
	above lane,
	charge Bytes,
) (index int, ok bool) {
	free := q.config.Runtime.Delivery.Retained - q.deliveryRetained
	index = q.freeClaimLocked()
	replaced := -1
	if group.full {
		replaced = q.replaceableLocked(group, above)
		if replaced < 0 {
			// A Receive took it after the choice of the lane.
			return -1, false
		}
		free += q.claims[replaced].charge
		index = replaced
	}
	others := 0
	for unloadable := range q.unloadableLocked(above, replaced) {
		if index >= 0 && charge <= free {
			break
		}
		free += q.claims[unloadable].charge
		others++
		index = unloadable
	}
	if index < 0 || charge > free {
		return index, false
	}
	if replaced >= 0 {
		q.unloadLocked(replaced)
	}
	for range others {
		for unloadable := range q.unloadableLocked(above, -1) {
			q.unloadLocked(unloadable)
			break
		}
	}
	if replaced >= 0 || others > 0 {
		q.cacheStateLocked()
	}
	return index, true
}

// unloadLocked gives the newest loaded record of a lane back to it. The lane loads it again before
// later ones.
func (q *Queue) unloadLocked(index int) {
	slot := &q.claims[index]
	position := scanPosition{order: slot.order, id: slot.delivery.ID}
	group := q.groupOf(slot.limit)
	q.wakeLane(slot.limit, slot.lane.priority()).
		addUnloaded(position, group.mostRoom(len(q.claims)))
	q.removeLoadedLocked(index)
	q.deliveryRetained -= slot.charge
	*slot = claim{}
}

// wakeLane returns the lane of a record that became ready, and makes the coordinator read it. Every
// path that makes a record ready goes through here. Only the coordinator may call it.
func (q *Queue) wakeLane(limit limitNumber, priority Priority) *deliveryScan {
	scan := &q.groupOf(limit).lanes[laneOf(priority)]
	scan.active = true
	return scan
}

// unlistedLocked reports whether ready records of a group are neither claimed, listed, nor
// released. The cursor of an active lane reaches each of them.
func (q *Queue) unlistedLocked(group *deliveryGroup) bool {
	metadata := &q.opened.metadata
	ready, claimed := int(metadata.limited[group.number].ready), group.loaded+group.held
	if group.number == 0 {
		ready = int(metadata.deliverableItems() - metadata.retries.Scheduled)
		claimed = int(q.snapshot.Delivery.Held + q.snapshot.Delivery.Loaded)
		for _, limited := range q.limited {
			ready -= int(metadata.limited[limited.number].ready)
			claimed -= limited.loaded + limited.held
		}
	}
	known := claimed
	for index := range group.lanes {
		known += len(group.lanes[index].listed) + group.lanes[index].released
	}
	return ready > known
}

// wakeMissedLanesLocked makes the coordinator search all lanes of a group again if they went idle
// by mistake. It does so only once until a record loads, so a wrong count cannot repeat this
// forever.
func (q *Queue) wakeMissedLanesLocked() {
	for group := range q.groups() {
		allIdle := group.activeLanes() == [laneCount]bool{}
		if allIdle && !group.searchedAgain && q.unlistedLocked(group) {
			group.searchedAgain = true
			group.wakeLanes(q.config.Policy.Format)
		}
	}
}

// laneChoice is the lane that loads next.
type laneChoice struct {
	group *deliveryGroup
	lane  lane
	// urgent is the most urgent lane of the group that could load. It differs from lane if the turn
	// of the lower lanes is due.
	urgent lane
}

// line returns where the record waits for a Receive.
func (c laneChoice) line() lane {
	if c.group.limits() {
		return c.urgent
	}
	return c.lane
}

// loadableLanes returns the active lanes for whose records the group has room or can make it.
func (g *deliveryGroup) loadableLanes(now time.Time) (loadable [laneCount]bool, full bool) {
	loadable = g.activeLanes()
	if g.loaded < g.room(now) {
		return loadable, false
	}
	replaceable := false
	for each := lowLane; ; each-- {
		loadable[each] = loadable[each] && replaceable
		replaceable = replaceable || g.inLine[each] > 0
		if each == highLane {
			return loadable, true
		}
	}
}

// hasClaimLocked reports whether a record of the lane can get a claim.
func (q *Queue) hasClaimLocked(group *deliveryGroup, wanted lane) bool {
	return group.full || q.freeClaimLocked() >= 0 || q.canUnloadLocked(wanted)
}

// groupsInTurn yields the groups whose most urgent loadable lane is urgent, first the one
// whose turn it is.
func (q *Queue) groupsInTurn(urgent lane) iter.Seq[*deliveryGroup] {
	return func(yield func(*deliveryGroup) bool) {
		count := len(q.limited) + 1
		for step := range count {
			group := q.groupAt((q.lastServed[urgent] + 1 + step) % count)
			if !group.loadable[urgent] || mostUrgent(group.loadable) != urgent {
				continue
			}
			if !yield(group) {
				return
			}
		}
	}
}

// chooseLaneLocked returns the lane of the next load. The groups take turns within the priority of
// their most urgent record, and the group then gives its own lanes their turns. If the lane whose
// turn it is gets no claim, the most urgent one may still unload records, and the turn stays due
// for the next free claim.
func (q *Queue) chooseLaneLocked(now time.Time) (chosen laneChoice, ok bool) {
	var waiting [laneCount]bool
	for group := range q.groups() {
		group.loadable, group.full = group.loadableLanes(now)
		if group.loadable != [laneCount]bool{} {
			waiting[mostUrgent(group.loadable)] = true
		}
	}
	// Whatever another lane can unload, the most urgent one can unload too.
	q.pausedLane = mostUrgent(waiting)
	urgent, ok := q.loadTurns.choose(waiting)
	if !ok {
		return laneChoice{}, false
	}
	for group := range q.groupsInTurn(urgent) {
		wanted, _ := group.loadTurns.choose(group.loadable)
		if q.hasClaimLocked(group, wanted) {
			return laneChoice{group: group, lane: wanted, urgent: urgent}, true
		}
		break
	}
	for group := range q.groupsInTurn(q.pausedLane) {
		if q.hasClaimLocked(group, q.pausedLane) {
			return laneChoice{group: group, lane: q.pausedLane, urgent: q.pausedLane}, true
		}
	}
	return laneChoice{}, false
}

// countLoad ends the turn of a lane after its record has loaded.
func (q *Queue) countLoad(loaded laneChoice) {
	loaded.group.loadTurns.count(loaded.lane)
	loaded.group.searchedAgain = false
	q.loadTurns.count(loaded.urgent)
	q.lastServed[loaded.urgent] = loaded.group.place
}

// loadsPerRetry gives released records one load in ten while other records of their lane wait.
const loadsPerRetry = 9

type deliverySide uint8

const (
	noSide deliverySide = iota
	mainSide
	retrySide
	listSide
)

// scanPosition is a pending record's key. The zero position precedes every record.
type scanPosition struct {
	order [8]byte
	id    ID
}

func decodePosition(order, encoded []byte) (scanPosition, error) {
	if len(order) != 8 {
		return scanPosition{}, ErrStorage
	}
	id, err := decodeID(encoded)
	if err != nil {
		return scanPosition{}, err
	}
	return scanPosition{order: [8]byte(order), id: id}, nil
}

// deliveryScan chooses which record of one lane loads next. Only the coordinator uses it.
type deliveryScan struct {
	// active is false only if no record waits beyond main, on the list, or as released.
	active bool
	// Every ready record at or behind main is claimed, listed, or released.
	main scanPosition
	// listed holds unloaded records and then promoted ones, in the order in which they load.
	listed []scanPosition
	// retry searches for released records in passes, each from the start to retryEnd.
	retry scanPosition
	// retryEnd is fixed for each pass, because main can advance faster than retry.
	retryEnd     scanPosition
	retryWrapped bool
	released     int
	// loads counts the loads since the last one of a released record.
	loads int
	// side stays set until its record loads, so nothing overtakes one waiting for space, except
	// unloaded records, which were ahead of it, and a released one whose turn comes with them.
	side deliverySide
}

func (s *deliveryScan) addReleased() {
	s.released++
	// The search may already have passed this record while it was claimed.
	s.retryWrapped = false
}

// passed reports whether main can no longer reach a record.
func (s *deliveryScan) passed(order []byte) bool {
	return bytes.Compare(order, s.main.order[:]) <= 0
}

// addReady counts a record that became ready again as released if main cannot reach it.
func (s *deliveryScan) addReady(order []byte) {
	if s.passed(order) {
		s.addReleased()
	}
}

// addPromoted lists a ready record that main cannot reach. If the list is full, the record counts
// as released, which only delays it.
func (s *deliveryScan) addPromoted(position scanPosition, limit int) {
	switch {
	case !s.passed(position.order[:]):
	case len(s.listed) < limit:
		s.listed = append(s.listed, position)
	default:
		s.addReleased()
	}
}

// addUnloaded puts a record that was loaded at the front of the list. The last record counts as
// released instead if it no longer fits.
func (s *deliveryScan) addUnloaded(position scanPosition, limit int) {
	if len(s.listed) >= limit {
		s.listed = s.listed[:limit-1]
		s.addReleased()
	}
	s.listed = slices.Insert(s.listed, 0, position)
	// It was ahead of the record that main waits for.
	if s.side == mainSide {
		s.side = noSide
	}
}

func (s *deliveryScan) listedIndex(order []byte) int {
	return slices.IndexFunc(s.listed, func(listed scanPosition) bool {
		return bytes.Equal(listed.order[:], order)
	})
}

// removeReady forgets a ready record that ended before it loaded.
func (s *deliveryScan) removeReady(order []byte) {
	if !s.passed(order) {
		return
	}
	if index := s.listedIndex(order); index >= 0 {
		s.listed = slices.Delete(s.listed, index, index+1)
		return
	}
	s.released--
	// The retry side may have been waiting for this record.
	if s.released == 0 && s.side == retrySide {
		s.side = noSide
	}
}

func (s *deliveryScan) chooseSide() {
	if s.side != noSide {
		return
	}
	switch {
	case s.released > 0 && s.loads >= loadsPerRetry:
		s.side = retrySide
	case len(s.listed) > 0:
		s.side = listSide
	default:
		s.side = mainSide
	}
}

func (s *deliveryScan) advance(position scanPosition) {
	switch s.side {
	case retrySide:
		s.retry = position
	case listSide:
		s.listed = s.listed[1:]
	default:
		s.main = position
	}
}

func (s *deliveryScan) finishLoad(position scanPosition) {
	s.advance(position)
	if s.side == retrySide {
		s.released--
		s.retryWrapped = false
		s.loads = 0
	} else {
		s.loads++
	}
	s.side = noSide
}

// finishRange moves on from a side with no record left. It is idle if no side has one.
func (s *deliveryScan) finishRange() (idle bool) {
	// Drop can empty the list, and it can take the record that kept main chosen while others joined.
	chooseAgain := s.side == listSide || (s.side == mainSide && len(s.listed) > 0)
	if chooseAgain {
		s.side = noSide
		return false
	}
	if s.side == mainSide {
		if s.released == 0 {
			s.side = noSide
			return true
		}
		s.side = retrySide
		return false
	}

	s.retry, s.retryEnd = scanPosition{}, s.main
	if !s.retryWrapped {
		s.retryWrapped = true
		return false
	}
	// Unreachable unless the count is wrong. Keeping it would repeat this search forever.
	s.retryWrapped = false
	s.released = 0
	s.side = mainSide
	return false
}
