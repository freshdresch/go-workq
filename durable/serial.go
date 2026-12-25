package durable

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

// serialKey is the stored hash of an Entry.SerialKey. The zero value means no key.
type serialKey [16]byte

func hashSerialKey(key string) serialKey {
	if key == "" {
		return serialKey{}
	}
	hash := sha256.Sum256([]byte(key))
	return serialKey(hash[:])
}

func hashSerialKeys(entries []Entry) []serialKey {
	keys := make([]serialKey, len(entries))
	for index, entry := range entries {
		keys[index] = hashSerialKey(entry.SerialKey)
	}
	return keys
}

// decodeSerialKey returns the zero key for a stored NULL.
func decodeSerialKey(stored []byte) (serialKey, error) {
	if stored == nil {
		return serialKey{}, nil
	}
	if len(stored) != len(serialKey{}) || serialKey(stored) == (serialKey{}) {
		return serialKey{}, corrupt("serial key")
	}
	return serialKey(stored), nil
}

// encoded returns nil, which binds NULL, for the zero key.
func (k serialKey) encoded() []byte {
	if k == (serialKey{}) {
		return nil
	}
	return k[:]
}

const keyInUseQuery = "SELECT EXISTS(SELECT 1 FROM receipts WHERE serial_key=? LIMIT 1)"

// keyInUse reports whether a pending record has key, because finished records keep none.
func (s *store) keyInUse(ctx context.Context, key serialKey) (used bool, err error) {
	err = s.conn.QueryRowContext(ctx, keyInUseQuery, key[:]).Scan(&used)
	return used, err
}

// A blocked record has a due time only if state_at is later than accepted_at, so a clock that has
// moved back since then schedules nothing.
const promoteQuery = `UPDATE receipts SET
 state=CASE WHEN state_at>max(accepted_at,?2) THEN 2 ELSE 0 END,
 state_at=CASE WHEN state_at>max(accepted_at,?2) THEN state_at ELSE ?2 END
 WHERE id=(SELECT id FROM receipts WHERE serial_key=?1 ORDER BY accept_order LIMIT 1) AND state=6
 RETURNING accept_order,id,state,state_at,priority,limit_number`

// promotedRecord is a blocked record that became ready.
type promotedRecord struct {
	position scanPosition
	priority Priority
	limit    limitNumber
}

// promotions lists the blocked records that one transaction made heads of their keys.
type promotions struct {
	ready []promotedRecord
	// dueAt is the earliest due time of those that are scheduled, or zero.
	dueAt time.Time
}

// promoteNext must follow the statement that ended a record with key. It does nothing for the zero
// key, if no record waits, or if the head is still there because the ended record was blocked.
func (p *promotions) promoteNext(
	ctx context.Context,
	storage *store,
	key serialKey,
	metadata storeMetadata,
) (storeMetadata, error) {
	if key == (serialKey{}) {
		return metadata, nil
	}
	now := storedMillis(time.Now())
	var order, encoded, stateAt []byte
	var state int
	var record promotedRecord
	err := storage.conn.QueryRowContext(ctx, promoteQuery, key[:], now[:]).
		Scan(&order, &encoded, &state, &stateAt, &record.priority, &record.limit)
	if errors.Is(err, sql.ErrNoRows) {
		return metadata, nil
	}
	if err != nil {
		return storeMetadata{}, errors.Join(ErrStorage, err)
	}

	metadata.blocked--
	if state == receiptScheduled {
		metadata.delayed++
		due, err := decodeTime(stateAt)
		if err != nil {
			return storeMetadata{}, err
		}
		if p.dueAt.IsZero() || due.Before(p.dueAt) {
			p.dueAt = due
		}
		return metadata, nil
	}
	record.position, err = decodePosition(order, encoded)
	if err != nil {
		return storeMetadata{}, err
	}
	p.ready = append(p.ready, record)
	return metadata.withReady(record.limit), nil
}

// publishPromotionsLocked runs only after the commit, so a rollback leaves nothing to undo.
func (q *Queue) publishPromotionsLocked(promoted promotions) {
	if len(promoted.ready) == 0 && promoted.dueAt.IsZero() {
		return
	}
	for _, record := range promoted.ready {
		q.wakeLane(record.limit, record.priority).
			addPromoted(record.position, q.groupOf(record.limit).mostRoom(len(q.claims)))
		q.deliveryDirty = true
	}
	q.expectDueLocked(promoted.dueAt)
	q.deliverable = q.deliverableItems()
	q.signalLocked()
}
