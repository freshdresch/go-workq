package durable

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"time"
)

type claim struct {
	used     bool
	acquired bool
	delivery Delivery
	charge   Bytes
}

// StopDelivery prevents later acquisition and preserves attempts already acquired.
// The coordinator reclaims unpublished work after its current storage read ends.
func (q *Queue) StopDelivery() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stopDeliveryLocked()
}

func (q *Queue) stopDeliveryLocked() {
	if !q.deliveryStopped {
		q.deliveryStopped = true
		close(q.noDelivery)
	}
	q.signalLocked()
}

func (q *Queue) closeDeliveryLocked() {
	if q.deliveryClosed {
		return
	}
	// Only the coordinator calls this, after its last dispatch operation.
	q.deliveryQueue.Close()
	q.deliveryClosed = true
	for {
		count, _ := q.deliveryQueue.TryReceive(q.receiveSlot[:])
		if count == 0 {
			break
		}
		q.clearClaimLocked(q.receiveSlot[0])
	}
	q.signalLocked()
}

func (q *Queue) clearClaimLocked(index int) {
	slot := &q.claims[index]
	if !slot.used {
		return
	}
	q.deliveryRetained -= slot.charge
	*slot = claim{}
	q.cacheStateLocked()
}

// withdrawClaimLocked takes back a loaded claim that no caller acquired. The queue holds the index
// of each such claim, so one turn through it keeps the order of the others.
func (q *Queue) withdrawClaimLocked(index int) error {
	for _, slot := range q.claims {
		if !slot.used || slot.acquired {
			continue
		}
		count, _ := q.deliveryQueue.TryReceive(q.receiveSlot[:])
		if count == 0 {
			return errors.Join(ErrStorage, errors.New("a loaded record is not queued"))
		}
		if q.receiveSlot[0] == index {
			continue
		}
		if err := q.deliveryQueue.TryPush(q.receiveSlot[0]); err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	q.clearClaimLocked(index)
	return nil
}

func (q *Queue) claimLocked(id ID) int {
	for index := range q.claims {
		if q.claims[index].used && q.claims[index].delivery.ID == id {
			return index
		}
	}
	return -1
}

// Receive acquires up to limit available attempts without waiting to fill the batch. It never
// returns more than DeliveryConfig.ReceiveItems, even if limit is larger. A limit that is not
// positive returns [ErrInvalidInput].
// Ready records load in acceptance order. A record that was blocked usually loads before those
// that were accepted later. Those released or retried get a share of the loads. Each of them loads
// eventually, even under a backlog that never empties, but the wait grows with their number. While
// the next record does not fit in the free part of DeliveryConfig.Retained, nothing else loads.
// Acknowledge, fail, snooze, or release held deliveries without waiting to receive more, or Receive
// can block forever.
//
// Once acquisition wins, cancellation and StopDelivery no longer stop it. On sqlite-wal-v2,
// Receive then waits until the start of each attempt commits, and returns [ErrStopped] if the
// session ends first. An attempt still held when the session ends counts as failed.
//
// One Receive returns at most one record of each Entry.SerialKey. Do not hold a record while you
// wait here for the next one of its key, because that one stays blocked until the first ends.
//
// After StopAdmission, Receive returns [ErrDrained] once every remaining record is dead, is
// scheduled without a failed attempt and not due yet, or is blocked behind such a record. It still
// waits for scheduled retries. It also waits for a Drop that has started and, while records are
// blocked, for the expiry of dead records whose period has ended, because both can unblock a
// record. An error always returns nil deliveries.
func (q *Queue) Receive(ctx context.Context, limit int) ([]Delivery, error) {
	return q.receiveObserved(ctx, limit, nil)
}

type receiveObserver interface{ Acquired() }

type deliveryReadObserver interface{ BeforeDeliveryRead() }

func (q *Queue) receiveObserved(
	ctx context.Context,
	limit int,
	observer receiveObserver,
) ([]Delivery, error) {
	if ctx == nil || limit <= 0 {
		return nil, ErrInvalidInput
	}
	limit = min(limit, int(q.config.Runtime.Delivery.ReceiveItems))
	q.mu.Lock()
	blocked := false
	for {
		var deliveries []Delivery
		var start *command
		err := cancellation(ctx)
		if err == nil && q.deliveryStopped {
			err = errors.Join(ErrStopped, q.terminal)
		}
		if err == nil {
			deliveries, start, err = q.acquireLocked(limit)
		}
		if blocked {
			q.blockedStarts--
			q.admitLocked(&q.progress)
			q.cacheStateLocked()
		}
		if err != nil {
			q.mu.Unlock()
			return nil, err
		}
		if len(deliveries) > 0 {
			q.mu.Unlock()
			if observer != nil {
				observer.Acquired()
			}
			if start == nil {
				return deliveries, nil
			}
			return q.awaitStart(start, deliveries)
		}
		if q.drainedLocked() {
			q.mu.Unlock()
			return nil, ErrDrained
		}
		needsStart := q.config.Policy.Format == FormatV2 && q.loadedLocked() > 0
		blocked = needsStart && q.progress.freeSlot(fixedCharge) == nil
		if blocked {
			q.blockedStarts++
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		q.mu.Lock()
	}
}

// loadedLocked counts the claims that no caller holds, including one whose payload is being read.
func (q *Queue) loadedLocked() int {
	loaded := 0
	for index := range q.claims {
		if q.claims[index].used && !q.claims[index].acquired {
			loaded++
		}
	}
	return loaded
}

// acquireLocked takes up to limit loaded claims. On v2 it also hands off their Start, so no
// cutoff can come between the two, and it takes nothing while Progress has no room for one.
func (q *Queue) acquireLocked(limit int) (deliveries []Delivery, start *command, err error) {
	available := q.loadedLocked()
	if available == 0 {
		return nil, nil, nil
	}
	if q.config.Policy.Format == FormatV2 {
		if q.lastSequence == math.MaxUint64 {
			return nil, nil, ErrExhausted
		}
		start = q.progress.freeSlot(fixedCharge)
		if start == nil {
			return nil, nil, nil
		}
	}

	// Each existing claim reserves 256 bytes, covering its 128-byte Delivery
	// descriptor with allocator rounding before acquisition or ownership transfer.
	deliveries = make([]Delivery, 0, min(limit, available))
	for len(deliveries) < cap(deliveries) {
		count, _ := q.deliveryQueue.TryReceive(q.receiveSlot[:])
		if count == 0 {
			break
		}
		slot := &q.claims[q.receiveSlot[0]]
		slot.acquired = true
		deliveries = append(deliveries, slot.delivery)
		slot.delivery.Payload = nil
		slot.delivery.Codec = ""
	}
	if len(deliveries) == 0 {
		return nil, nil, nil
	}
	q.cacheStateLocked()
	if start != nil {
		*start = command{
			used: true, charge: fixedCharge, kind: startCommand, deliveries: deliveries,
		}
		q.progress.retained += fixedCharge
		q.handoffLocked(start)
	}
	return deliveries, start, nil
}

func (q *Queue) drainedLocked() bool {
	if !q.admissionStopped || q.deliverable != 0 || q.maybeDueLocked() {
		return false
	}
	// An expiry that is overdue can unblock a record. Its turn wakes the callers in every case.
	if q.snapshot.Store.Blocked > 0 && q.expiryDue(time.Now()) {
		return false
	}
	for index := range q.ordinary.slots {
		slot := &q.ordinary.slots[index]
		// Before the handoff, the caller still writes its slot without the mutex.
		if !slot.used || !slot.handed || slot.finished {
			continue
		}
		if slot.submit || slot.kind == retryNowCommand || slot.kind == dropCommand {
			return false
		}
	}
	return true
}

// sourceBufferCharge bounds the supported toolchain's noscan byte allocations.
// Small classes fit A(size), and all classes fit the next 8192-byte page boundary.
// RawBytes avoids database/sql's otherwise additional scan copy.
func sourceBufferCharge(size Bytes) (Bytes, error) {
	allowance, err := allocationCharge(size)
	if err != nil {
		return 0, err
	}
	pages, err := checkedAdd(size, 8191)
	if err != nil {
		return 0, err
	}
	return min(allowance, pages&^8191), nil
}

func deliveryScratchCharge(payload, codec Bytes) (Bytes, error) {
	payloadCharge, err := sourceBufferCharge(payload)
	if err != nil {
		return 0, err
	}
	codecCharge, err := sourceBufferCharge(codec)
	if err != nil {
		return 0, err
	}
	conversion, err := checkedMultiply(codec, 2)
	if err != nil {
		return 0, err
	}
	// 1024 covers keys, digest, scan destinations and length/hash scalar scratch.
	// The codec conversion used for hashing can coexist with the source codec.
	charge := Bytes(1024)
	for _, allowance := range []Bytes{payloadCharge, codecCharge, conversion} {
		charge, err = checkedAdd(charge, allowance)
		if err != nil {
			return 0, err
		}
	}
	return charge, nil
}

func deliveryCharge(payload, codec Bytes) (Bytes, error) {
	payloadCharge, err := allocationCharge(payload)
	if err != nil {
		return 0, err
	}
	codecCharge, err := allocationCharge(codec)
	if err != nil {
		return 0, err
	}
	charge, err := checkedAdd(payloadCharge, codecCharge)
	if err != nil {
		return 0, err
	}
	return checkedAdd(charge, 256)
}

// loadsPerRetry gives released records one load in ten while other records wait.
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

// deliveryScan chooses which pending record loads next. Only the coordinator uses it.
type deliveryScan struct {
	// Every ready record at or behind main is claimed, listed, or released.
	main scanPosition
	// listed holds promoted records in the order of their promotions.
	listed []scanPosition
	// retry searches for released records in passes, each from the start to retryEnd.
	retry scanPosition
	// retryEnd is fixed for each pass, because main can advance faster than retry.
	retryEnd     scanPosition
	retryWrapped bool
	released     int
	// loads counts the loads since the last one of a released record.
	loads int
	// side stays set until its record loads, so nothing overtakes one waiting for space.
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

// dispatch reads in one transaction, because SQLite otherwise locks the WAL for each statement.
func (q *Queue) dispatch(ctx context.Context) error {
	storage := q.opened.storage
	if _, err := storage.conn.ExecContext(ctx, "BEGIN"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	if err := q.loadDeliveries(ctx); err != nil {
		return errors.Join(err, storage.rollbackBeforeCommit(ctx))
	}
	if _, err := storage.conn.ExecContext(ctx, "COMMIT"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	return nil
}

// loadDeliveries loads records until the claims, the space, the records, or its turn runs out.
func (q *Queue) loadDeliveries(ctx context.Context) error {
	for range q.config.Runtime.Delivery.ScanRows {
		q.mu.Lock()
		if q.deliveryStopped {
			q.mu.Unlock()
			return nil
		}
		free := -1
		for index := range q.claims {
			if !q.claims[index].used {
				free = index
				break
			}
		}
		if free < 0 {
			q.deliveryDirty = false
			q.mu.Unlock()
			return nil
		}
		q.mu.Unlock()

		q.scan.chooseSide()
		position, found, err := q.nextDelivery(ctx)
		if err != nil {
			return errors.Join(ErrStorage, err)
		}
		if !found {
			if !q.scan.finishRange() {
				continue
			}
			q.mu.Lock()
			q.deliveryDirty = false
			q.mu.Unlock()
			return nil
		}

		q.mu.Lock()
		claimed := q.claimLocked(position.id) >= 0
		q.mu.Unlock()
		// The search for released records also meets listed ones, whose turn comes from the list.
		listed := q.scan.side == retrySide && q.scan.listedIndex(position.order[:]) >= 0
		if claimed || listed {
			q.scan.advance(position)
			continue
		}

		needsSpace, err := q.loadDelivery(ctx, free, position.id)
		if err != nil {
			return err
		}
		if needsSpace {
			// Skipping to smaller records would starve a large one under steady load.
			// Only an Ack, Fail, Snooze, Release, or Drop frees space. Each sets deliveryDirty again.
			q.mu.Lock()
			q.deliveryDirty = false
			q.mu.Unlock()
			return nil
		}
		q.scan.finishLoad(position)
	}
	return nil
}

func (q *Queue) nextDelivery(ctx context.Context) (scanPosition, bool, error) {
	if q.scan.side == listSide {
		if len(q.scan.listed) == 0 {
			return scanPosition{}, false, nil
		}
		return q.scan.listed[0], true, nil
	}
	after := q.scan.main
	if q.scan.side == retrySide {
		after = q.scan.retry
	}
	afterID := encodeID(after.id)
	var order, encoded []byte
	err := q.opened.storage.conn.QueryRowContext(ctx, deliveryKeyQuery,
		after.order[:], afterID[:]).Scan(&order, &encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return scanPosition{}, false, nil
	}
	if err != nil {
		return scanPosition{}, false, err
	}
	position, err := decodePosition(order, encoded)
	if err != nil {
		return scanPosition{}, false, err
	}
	pastRetryRange := q.scan.side == retrySide &&
		bytes.Compare(position.order[:], q.scan.retryEnd.order[:]) > 0
	if pastRetryRange {
		return scanPosition{}, false, nil
	}
	return position, true, nil
}

// loadDelivery reads a pending record into the claim at index and publishes it.
// It loads nothing and sets needsSpace when the record does not fit in the free
// part of Delivery.Retained.
func (q *Queue) loadDelivery(
	ctx context.Context,
	index int,
	id ID,
) (needsSpace bool, err error) {
	encoded := encodeID(id)
	var payloadLength, codecLength int64
	err = q.opened.storage.conn.QueryRowContext(ctx,
		`SELECT length(payload),length(codec) FROM payloads WHERE id=?`,
		encoded[:]).Scan(&payloadLength, &codecLength)
	if err != nil {
		return false, errors.Join(ErrStorage, err)
	}
	if payloadLength < 0 || codecLength < 0 ||
		Bytes(payloadLength) > q.config.Policy.MaxPayload ||
		Bytes(codecLength) > q.config.Policy.MaxCodec {
		return false, ErrStorage
	}
	scratch, err := deliveryScratchCharge(Bytes(payloadLength), Bytes(codecLength))
	if err != nil {
		return false, errors.Join(ErrStorage, err)
	}
	if scratch > q.config.Runtime.Delivery.ReadScratch {
		return false, ErrStorage
	}
	charge, err := deliveryCharge(Bytes(payloadLength), Bytes(codecLength))
	if err != nil {
		return false, errors.Join(ErrStorage, err)
	}
	q.mu.Lock()
	if q.deliveryStopped {
		q.mu.Unlock()
		return false, nil
	}
	if charge > q.config.Runtime.Delivery.Retained-q.deliveryRetained {
		q.mu.Unlock()
		return true, nil
	}
	attempt, err := nextIdentity(q.lastAttempt)
	if err != nil {
		q.mu.Unlock()
		return false, err
	}
	q.lastAttempt = attempt
	token := encodeToken(q.opened.metadata.uuid, q.opened.metadata.epoch, id, attempt)
	q.claims[index] = claim{used: true, charge: charge, delivery: Delivery{ID: id, Token: token}}
	q.deliveryRetained += charge
	q.cacheStateLocked()
	observer := q.deliveryObserver
	q.mu.Unlock()
	if observer != nil {
		observer.BeforeDeliveryRead()
	}
	delivery, err := q.readDelivery(ctx, id, token, payloadLength, codecLength)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err != nil || q.deliveryStopped {
		q.clearClaimLocked(index)
		return false, err
	}
	q.claims[index].delivery = delivery
	if err := q.deliveryQueue.TryPush(index); err != nil {
		q.clearClaimLocked(index)
		return false, errors.Join(ErrStorage, err)
	}
	q.signalLocked()
	return false, nil
}

func (q *Queue) readDelivery(
	ctx context.Context,
	id ID,
	token Token,
	payloadLength, codecLength int64,
) (Delivery, error) {
	encoded := encodeID(id)
	query := receiptQueriesForFormat(q.config.Policy.Format).deliver
	rows, err := q.opened.storage.conn.QueryContext(ctx, query, encoded[:])
	if err != nil {
		return Delivery{}, errors.Join(ErrStorage, err)
	}
	var payload, codec, digest, failed, maximum sql.RawBytes
	var delivery Delivery
	if !rows.Next() {
		err = ErrStorage
	} else {
		err = rows.Scan(&payload, &codec, &digest, &failed, &maximum)
		if err == nil {
			if int64(len(payload)) != payloadLength || int64(len(codec)) != codecLength {
				err = ErrStorage
			} else {
				codecCopy := string(codec)
				actual := entryDigest(codecCopy, payload)
				if !bytes.Equal(actual[:], digest) {
					err = ErrStorage
				} else {
					copied := make([]byte, len(payload))
					copy(copied, payload)
					delivery = Delivery{ID: id, Token: token, Codec: codecCopy, Payload: copied}
					err = q.setAttempt(&delivery, failed, maximum)
				}
			}
		}
	}
	err = errors.Join(err, rows.Err(), rows.Close())
	if err != nil {
		return Delivery{}, errors.Join(ErrStorage, err)
	}
	return delivery, nil
}

const deliveryKeyQuery = `SELECT accept_order,id FROM receipts
 WHERE state=0 AND (accept_order,id)>(?,?) ORDER BY accept_order,id LIMIT 1`
