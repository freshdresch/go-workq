package durable

import (
	"bytes"
	"iter"
	"slices"
)

// lane holds the ready records of one priority. The most urgent lane is the first.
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

// loadedLine links the claims of one lane that no caller has received.
type loadedLine struct {
	oldest, newest claimLink
	count          int
}

func (q *Queue) addLoadedLocked(index int) {
	slot, link := &q.claims[index], claimLink(index+1)
	line := &q.loaded[slot.lane]
	slot.older = line.newest
	if line.newest == 0 {
		line.oldest = link
	} else {
		q.claims[line.newest-1].newer = link
	}
	line.newest = link
	line.count++
}

func (q *Queue) removeLoadedLocked(index int) {
	slot := &q.claims[index]
	line := &q.loaded[slot.lane]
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
// they go. The last loaded record of each lane stays, and a tenth of all loaded records stays for
// the lower lanes, because Receive could otherwise never give those lanes their turns.
func (q *Queue) unloadableLocked(above lane) iter.Seq[int] {
	return func(yield func(int) bool) {
		loaded, lower := q.loadedLocked(), 0
		for _, line := range q.loaded[above+1:] {
			lower += line.count
		}
		for each := lowLane; each > above; each-- {
			link := q.loaded[each].newest
			for range q.loaded[each].count - 1 {
				if lower <= (loaded+9)/10 {
					return
				}
				index := int(link - 1)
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
	for range q.unloadableLocked(above) {
		return true
	}
	return false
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
// claim for it. It unloads none if that would not be enough. The index is then negative if there is
// no claim, and otherwise the memory is too small.
func (q *Queue) makeRoomLocked(above lane, charge Bytes) (index int, ok bool) {
	free := q.config.Runtime.Delivery.Retained - q.deliveryRetained
	index = q.freeClaimLocked()
	var needed [laneCount]int
	for unloadable := range q.unloadableLocked(above) {
		if index >= 0 && charge <= free {
			break
		}
		slot := &q.claims[unloadable]
		free += slot.charge
		needed[slot.lane]++
		index = unloadable
	}
	if index < 0 || charge > free {
		return index, false
	}
	if needed != [laneCount]int{} {
		q.unloadLocked(needed)
	}
	return index, true
}

// unloadLocked gives the newest loaded records of each lane back to it. The lane loads them again
// before later ones.
func (q *Queue) unloadLocked(counts [laneCount]int) {
	for each, count := range counts {
		if count == 0 {
			continue
		}
		unloaded := q.wakeLane(lane(each).priority()).addUnloaded(count, len(q.claims))
		for place := range slices.Backward(unloaded) {
			index := int(q.loaded[each].newest - 1)
			slot := &q.claims[index]
			unloaded[place] = scanPosition{order: slot.order, id: slot.delivery.ID}
			q.removeLoadedLocked(index)
			q.deliveryRetained -= slot.charge
			*slot = claim{}
		}
	}
	q.cacheStateLocked()
}

// wakeLane returns the lane of a record that became ready, and makes the coordinator read it. Every
// path that makes a record ready goes through here. Only the coordinator may call it.
func (q *Queue) wakeLane(priority Priority) *deliveryScan {
	scan := &q.lanes[laneOf(priority)]
	scan.active = true
	return scan
}

// wakeLanes leaves out the priorities that sqlite-wal-v1 does not have.
func (q *Queue) wakeLanes() {
	if q.config.Policy.Format != FormatV2 {
		q.wakeLane(PriorityNormal)
		return
	}
	for each := range laneCount {
		q.wakeLane(each.priority())
	}
}

// unlistedLocked reports whether ready records are neither claimed, listed, nor released. The
// cursor of an active lane reaches each of them.
func (q *Queue) unlistedLocked() bool {
	metadata := q.opened.metadata
	known := int(q.snapshot.Delivery.Held + q.snapshot.Delivery.Loaded)
	for index := range q.lanes {
		known += len(q.lanes[index].listed) + q.lanes[index].released
	}
	return int(metadata.deliverableItems()-metadata.retries.Scheduled) > known
}

func (q *Queue) activeLanes() (active [laneCount]bool) {
	for index := range q.lanes {
		active[index] = q.lanes[index].active
	}
	return active
}

// wakeMissedLanesLocked makes the coordinator search all lanes again if they went idle by mistake.
// It does so only once until a record loads, so a wrong count cannot repeat this forever.
func (q *Queue) wakeMissedLanesLocked() {
	allIdle := q.activeLanes() == [laneCount]bool{}
	if allIdle && !q.searchedAgain && q.unlistedLocked() {
		q.searchedAgain = true
		q.wakeLanes()
	}
}

// mostUrgentLane returns the most urgent active lane, or the low one without any. Whatever another
// active lane can unload, this one can unload too.
func (q *Queue) mostUrgentLane() lane {
	for index := range q.lanes {
		if q.lanes[index].active {
			return lane(index)
		}
	}
	return lowLane
}

// chooseLaneLocked returns the lane of the next load. If the lane whose turn it is gets no claim,
// the most urgent one may still unload records, and the turn stays due for the next free claim.
func (q *Queue) chooseLaneLocked() (chosen lane, ok bool) {
	chosen, ok = q.loadTurns.choose(q.activeLanes())
	if !ok || q.freeClaimLocked() >= 0 || q.canUnloadLocked(chosen) {
		return chosen, ok
	}
	chosen = q.mostUrgentLane()
	return chosen, q.canUnloadLocked(chosen)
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

// addUnloaded makes room at the front of the list for records that were loaded, and returns it for
// the caller to fill. The records at the end that no longer fit count as released instead.
func (s *deliveryScan) addUnloaded(count, limit int) []scanPosition {
	kept := min(len(s.listed), limit-count)
	for range s.listed[kept:] {
		s.addReleased()
	}
	s.listed = slices.Grow(s.listed[:kept], count)[:kept+count]
	copy(s.listed[count:], s.listed[:kept])
	// They were ahead of the record that main waits for.
	if s.side == mainSide {
		s.side = noSide
	}
	return s.listed[:count]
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
