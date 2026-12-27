package durable

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"
)

type claim struct {
	used     bool
	acquired bool
	// canceled is set once the store has a request to cancel the record.
	canceled bool
	limit    limitNumber
	lane     lane
	// line is where the record waits for a Receive.
	line lane
	// heldSince is when a caller acquired the claim.
	heldSince time.Time
	// older and newer link the claims of a line while they are loaded.
	older, newer claimLink
	// order is the acceptance order of the record.
	order    [8]byte
	delivery Delivery
	charge   Bytes
	// start is the sequence of the command that stores the start of the attempt.
	start uint64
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
	q.deliveryClosed = true
	for q.loadedLocked() > 0 {
		q.clearClaimLocked(q.takeLoadedLocked())
	}
	q.signalLocked()
}

func (q *Queue) clearClaimLocked(index int) {
	slot := &q.claims[index]
	if !slot.used {
		return
	}
	if slot.acquired {
		q.groupOf(slot.limit).held--
	}
	q.deliveryRetained -= slot.charge
	*slot = claim{}
	q.cacheStateLocked()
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
// Records of a higher [Priority] come first, but the others keep a share. Within a priority, ready
// records load in acceptance order. A record that was blocked usually loads before those that were
// accepted later. Those released or retried get a share of the loads. Each of them loads
// eventually, even under a backlog that never empties, but the wait grows with their number.
//
// A record with an Entry.LimitName comes only when its [Limit] allows the start, and the others do
// not wait for it.
//
// If the next record does not fit in the free part of DeliveryConfig.Retained, the queue makes room
// with loaded records of lower priorities. If that is not enough, nothing else loads. Acknowledge,
// fail, snooze, or release held deliveries without waiting to receive more, or Receive can block
// forever.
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
// waits for scheduled retries and for the limits of ready records, but not for records whose limit
// Config.Limits does not have. It also waits for a Drop or Cancel that has started and, while
// records are blocked, for the expiry of dead records whose period has ended, because both can
// unblock a record. An error always returns nil deliveries.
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
	if ctx == nil {
		return nil, errNilContext
	}
	if limit <= 0 {
		return nil, fmt.Errorf("Receive with a limit of %d: %w", limit, ErrInvalidInput)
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
		q.addReceiversLocked(1)
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		q.mu.Lock()
		q.addReceiversLocked(-1)
	}
}

// addReceiversLocked skips the snapshot after a stop, which shows no waiting call anymore.
func (q *Queue) addReceiversLocked(change int) {
	q.receivers += change
	if !q.deliveryStopped {
		q.snapshot.Delivery.Receivers = Count(q.receivers)
	}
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

	// The charge of each claim already covers its Delivery here.
	deliveries = make([]Delivery, 0, min(limit, available))
	now := time.Now()
	for len(deliveries) < cap(deliveries) {
		slot := &q.claims[q.takeLoadedLocked()]
		// Without the monotonic clock, the order of the held records is that of the reported times.
		slot.acquired, slot.heldSince = true, now.Round(0)
		slot.start = q.lastSequence + 1
		q.groupOf(slot.limit).startLocked(now)
		deliveries = append(deliveries, slot.delivery)
		slot.delivery.Payload = nil
		slot.delivery.Codec = ""
	}
	q.cacheStateLocked()
	// Fewer loaded records leave a smaller share to the lower lanes. The handoff below wakes the
	// coordinator, because only v2 has several lanes.
	if q.canUnloadLocked(q.pausedLane) {
		q.deliveryDirty = true
	}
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

// deliveryBase covers a Delivery and its channel, with allocator rounding.
const deliveryBase Bytes = 512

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
	return checkedAdd(charge, deliveryBase)
}

func (q *Queue) dispatch(ctx context.Context) error {
	return q.opened.storage.readTogether(ctx, q.loadDeliveries)
}

// loadDeliveries loads records until the claims, the space, the records, or its turn runs out.
func (q *Queue) loadDeliveries(ctx context.Context) error {
	q.waitsForMemory = false
	for range q.config.Runtime.Delivery.ScanRows {
		q.mu.Lock()
		if q.deliveryStopped {
			q.mu.Unlock()
			return nil
		}
		chosen, ok := q.chooseLaneLocked(time.Now())
		if !ok {
			q.pauseLoadingLocked()
			q.mu.Unlock()
			return nil
		}
		q.mu.Unlock()

		scan := &chosen.group.lanes[chosen.lane]
		scan.chooseSide()
		position, found, err := q.nextDelivery(ctx, chosen)
		if err != nil {
			return errors.Join(ErrStorage, err)
		}
		if !found {
			scan.active = !scan.finishRange()
			continue
		}

		q.mu.Lock()
		claimed := q.claimLocked(position.id) >= 0
		q.mu.Unlock()
		// The search for released records also meets listed ones, whose turn comes from the list.
		listed := scan.side == retrySide && scan.listedIndex(position.order[:]) >= 0
		if claimed || listed {
			scan.advance(position)
			continue
		}

		loaded, err := q.loadDelivery(ctx, chosen, position)
		if err != nil || !loaded {
			return err
		}
		scan.finishLoad(position)
		q.countLoad(chosen)
	}
	return nil
}

// pauseLoadingLocked ends the dispatches until room or another ready record may have appeared.
func (q *Queue) pauseLoadingLocked() { q.deliveryDirty = false }

func (q *Queue) nextDelivery(ctx context.Context, from laneChoice) (scanPosition, bool, error) {
	scan := &from.group.lanes[from.lane]
	if scan.side == listSide {
		if len(scan.listed) == 0 {
			return scanPosition{}, false, nil
		}
		return scan.listed[0], true, nil
	}
	after := scan.main
	if scan.side == retrySide {
		after = scan.retry
	}
	afterID := encodeID(after.id)
	arguments := []any{after.order[:], afterID[:], from.lane.priority(), from.group.number}
	format := q.config.Policy.Format
	if format != FormatV2 {
		arguments = arguments[:2]
	}
	var order, encoded []byte
	err := q.opened.storage.conn.QueryRowContext(
		ctx,
		receiptQueriesForFormat(format).next,
		arguments...,
	).Scan(&order, &encoded)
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
	pastRetryRange := scan.side == retrySide &&
		bytes.Compare(position.order[:], scan.retryEnd.order[:]) > 0
	if pastRetryRange {
		return scanPosition{}, false, nil
	}
	return position, true, nil
}

// loadDelivery reads a pending record into a claim and publishes it. It loads nothing if delivery
// stopped, or if the record does not fit even after unloading records of lower lanes.
func (q *Queue) loadDelivery(
	ctx context.Context,
	from laneChoice,
	position scanPosition,
) (loaded bool, err error) {
	id := position.id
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
	index, ok := q.makeRoomLocked(from.group, from.lane, charge)
	if !ok {
		// Skipping to smaller records would starve a large one under steady load. Only an Ack, Fail,
		// Snooze, Release, Drop, or Cancel frees space, and a Receive can make an unload possible. Each
		// sets deliveryDirty again. Without a claim, a Receive took the record to unload after the choice
		// of the lane. The next dispatch then chooses again, and it pauses if no lane can load.
		if index >= 0 {
			q.waitsForMemory = true
			q.pauseLoadingLocked()
		}
		q.mu.Unlock()
		return false, nil
	}
	attempt, err := nextIdentity(q.lastAttempt)
	if err != nil {
		q.mu.Unlock()
		return false, err
	}
	q.lastAttempt = attempt
	token := encodeToken(q.opened.metadata.uuid, q.opened.metadata.epoch, id, attempt)
	q.claims[index] = claim{
		used: true, limit: from.group.number, lane: from.lane, line: from.line(),
		order: position.order, charge: charge,
		delivery: Delivery{ID: id, Token: token},
	}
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
	if q.config.Policy.Format == FormatV2 {
		delivery.canceled = make(chan struct{})
	}
	q.claims[index].delivery = delivery
	q.addLoadedLocked(index)
	q.signalLocked()
	return true, nil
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
