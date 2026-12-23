package durable

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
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
	q.deliveryStopped = true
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

func (q *Queue) claimLocked(id ID) int {
	for index := range q.claims {
		if q.claims[index].used && q.claims[index].delivery.ID == id {
			return index
		}
	}
	return -1
}

// Receive acquires up to limit available attempts without waiting to fill the batch.
// Pending records load in acceptance order, and released records get a share of the
// loads, so a backlog that never empties cannot hold back a retry forever. A record
// that does not fit in the free part of DeliveryConfig.Retained waits, and nothing else
// loads before it. Finish or release held deliveries without waiting to receive more,
// or Receive can block forever.
// Once acquisition wins, it returns deliveries and nil even if cancellation or
// StopDelivery follows. An error always returns nil deliveries.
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
	if ctx == nil || limit <= 0 || limit > int(q.config.Runtime.Delivery.ReceiveItems) {
		return nil, ErrInvalidInput
	}
	q.mu.Lock()
	for {
		if err := cancellation(ctx); err != nil {
			q.mu.Unlock()
			return nil, err
		}
		if q.deliveryStopped {
			err := errors.Join(ErrStopped, q.terminal)
			q.mu.Unlock()
			return nil, err
		}
		available := 0
		for _, slot := range q.claims {
			if slot.used && !slot.acquired {
				available++
			}
		}
		if available > 0 {
			// Each existing claim reserves 256 bytes, covering its 120-byte Delivery
			// descriptor with allocator rounding before acquisition or ownership transfer.
			deliveries := make([]Delivery, 0, min(limit, available))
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
			if len(deliveries) > 0 {
				q.cacheStateLocked()
				q.mu.Unlock()
				if observer != nil {
					observer.Acquired()
				}
				return deliveries, nil
			}
		}
		if q.drainedLocked() {
			q.mu.Unlock()
			return nil, ErrDrained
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

func (q *Queue) drainedLocked() bool {
	if !q.admissionStopped || q.pending != 0 {
		return false
	}
	for index := range q.ordinary.slots {
		slot := &q.ordinary.slots[index]
		if slot.used && slot.handed && slot.submit && !slot.finished {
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

// mainLoadsPerRetry bounds how many new records can load before a released record
// gets a turn, so retries take one load in ten while both kinds of work are waiting.
const mainLoadsPerRetry = 9

type deliverySide uint8

const (
	noSide deliverySide = iota
	mainSide
	retrySide
)

// scanPosition is the key of a pending record. The zero position precedes every record.
type scanPosition struct {
	order [8]byte
	id    ID
}

// deliveryScan chooses which pending record loads next. Only the coordinator uses it.
type deliveryScan struct {
	// main never skips a pending record and never moves back, so every pending record
	// at or behind it is claimed or released.
	main scanPosition
	// retry searches the range that ends at main for released records.
	retry        scanPosition
	retryWrapped bool
	released     int
	mainLoads    int
	// side stays set until its record loads. Choosing again while that record waits for
	// space would let a record from the other side overtake it.
	side deliverySide
}

func (s *deliveryScan) addReleased() {
	s.released++
	// The search may already have passed this record while it was claimed.
	s.retryWrapped = false
}

func (s *deliveryScan) chooseSide() {
	if s.side != noSide {
		return
	}
	s.side = mainSide
	if s.released > 0 && s.mainLoads >= mainLoadsPerRetry {
		s.side = retrySide
	}
}

// advance moves the chosen side past a record that is loaded or already claimed.
func (s *deliveryScan) advance(position scanPosition) {
	if s.side == retrySide {
		s.retry = position
		return
	}
	s.main = position
}

func (s *deliveryScan) finishLoad(position scanPosition) {
	s.advance(position)
	if s.side == retrySide {
		s.released--
		s.retryWrapped = false
		s.mainLoads = 0
	} else {
		s.mainLoads++
	}
	s.side = noSide
}

// endOfRange handles a chosen side with no later record. It reports whether neither
// side has anything to load.
func (s *deliveryScan) endOfRange() (idle bool) {
	if s.side == mainSide {
		if s.released == 0 {
			s.side = noSide
			return true
		}
		s.side = retrySide
		return false
	}

	s.retry = scanPosition{}
	if !s.retryWrapped {
		s.retryWrapped = true
		return false
	}
	// The whole range holds no released record, so the count is wrong. Keeping it would
	// repeat this search forever.
	s.retryWrapped = false
	s.released = 0
	s.side = mainSide
	return false
}

func (q *Queue) dispatch(ctx context.Context) error {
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
			if !q.scan.endOfRange() {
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
		if claimed {
			q.scan.advance(position)
			continue
		}

		needsSpace, err := q.loadDelivery(ctx, free, position.id)
		if err != nil {
			return err
		}
		if needsSpace {
			// Skipping to smaller records would starve a large one under steady load.
			// Only an Ack or Release frees space, and both set deliveryDirty again.
			q.mu.Lock()
			q.deliveryDirty = false
			q.mu.Unlock()
			return nil
		}
		q.scan.finishLoad(position)
	}
	return nil
}

// nextDelivery finds the first pending record after the chosen side's cursor.
func (q *Queue) nextDelivery(ctx context.Context) (scanPosition, bool, error) {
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
	if len(order) != 8 {
		return scanPosition{}, false, ErrStorage
	}
	id, err := decodeID(encoded)
	if err != nil {
		return scanPosition{}, false, err
	}
	position := scanPosition{order: [8]byte(order), id: id}
	pastRetryRange := q.scan.side == retrySide &&
		bytes.Compare(position.order[:], q.scan.main.order[:]) > 0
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
	rows, err := q.opened.storage.conn.QueryContext(ctx, `SELECT p.payload,p.codec,r.digest
 FROM payloads p JOIN receipts r ON r.id=p.id WHERE p.id=?`, encoded[:])
	if err != nil {
		return Delivery{}, errors.Join(ErrStorage, err)
	}
	var payload, codec, digest sql.RawBytes
	var delivery Delivery
	if !rows.Next() {
		err = ErrStorage
	} else {
		err = rows.Scan(&payload, &codec, &digest)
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
