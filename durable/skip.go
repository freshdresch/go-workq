package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
)

// Each query returns the waiting record with the digest, the flag, the limit, the maximum of
// attempts, and at least the priority of an entry that is due first, and a zero due time for a
// ready or blocked one. SQLite takes id from the row with the minimum, and uses equal_order only
// if the query repeats the condition of the index.
const (
	soonestWaiting = `SELECT id,min(CASE state WHEN 2 THEN state_at ELSE zeroblob(8) END)`
	equalWorkQuery = soonestWaiting + ` FROM receipts
 WHERE digest=?1 AND absorbs_equal=1 AND serial_key IS NULL AND started=0 AND priority>=?2
 AND limit_number=?3 AND max_attempts=?4
 HAVING count(*)>0`
	equalLastOfKeyQuery = soonestWaiting + ` FROM (
 SELECT * FROM receipts WHERE serial_key=?5 AND ` + inLineOfKey + `
 ORDER BY accept_order DESC LIMIT 1)
 WHERE digest=?1 AND absorbs_equal=1 AND started=0 AND priority>=?2
 AND limit_number=?3 AND max_attempts=?4 AND leaves_key=?6
 HAVING count(*)>0`
)

func countFlagged(entries []Entry) int {
	count := 0
	for _, entry := range entries {
		if entry.SkipIfWaiting {
			count++
		}
	}
	return count
}

// absorbs reports whether a later entry of the same batch and key is redundant once e is stored.
func (e Entry) absorbs(later Entry) bool {
	return e.SkipIfWaiting && e.Priority >= later.Priority && e.MaxAttempts == later.MaxAttempts &&
		e.LeaveKeyWhenDead == later.LeaveKeyWhenDead &&
		e.Codec == later.Codec && bytes.Equal(e.Payload, later.Payload)
}

// equalWork is what two equal entries share besides a serial key.
type equalWork struct {
	digest  [32]byte
	limit   limitNumber
	maximum Count
}

// batchWork finds the entries of a batch that are stored anew, by their indexes.
type batchWork struct {
	lastOfKey map[serialKey]int
	// lastEqual has only entries with SkipIfWaiting and without a key. The last one of equal work is
	// also the most urgent, because it would have been skipped otherwise.
	lastEqual map[equalWork]int
}

func (b batchWork) add(index int, entry Entry, key serialKey, work equalWork) {
	if key != (serialKey{}) {
		b.lastOfKey[key] = index
		return
	}
	if entry.SkipIfWaiting {
		b.lastEqual[work] = index
	}
}

// findWaiting returns the record that makes an entry with SkipIfWaiting redundant, from the batch
// or from the store.
func (q *Queue) findWaiting(
	ctx context.Context,
	entries []Entry,
	limits []limitNumber,
	index int,
	key serialKey,
	work equalWork,
	batch batchWork,
) (waiting SkippedEntry, found bool, err error) {
	entry, hasKey := entries[index], key != (serialKey{})
	earlier, inBatch := batch.lastEqual[work]
	if hasKey {
		earlier, inBatch = batch.lastOfKey[key]
	}
	sameLimit := inBatch && limitAt(limits, earlier) == work.limit
	if sameLimit && entries[earlier].absorbs(entry) {
		return SkippedEntry{ID: entry.ID, WaitingID: entries[earlier].ID}, true, nil
	}
	if inBatch && hasKey {
		// No stored record is the last one of the key anymore.
		return SkippedEntry{}, false, nil
	}

	maximum := binary.BigEndian.AppendUint32(nil, uint32(work.maximum))
	query := equalWorkQuery
	arguments := []any{work.digest[:], entry.Priority, work.limit, maximum}
	if hasKey {
		query, arguments = equalLastOfKeyQuery, append(arguments, key[:], entry.LeaveKeyWhenDead)
	}
	var id, dueAt []byte
	err = q.opened.storage.conn.QueryRowContext(ctx, query, arguments...).Scan(&id, &dueAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SkippedEntry{}, false, nil
	}
	if err != nil {
		return SkippedEntry{}, false, err
	}
	waiting.ID = entry.ID
	waiting.WaitingID, err = decodeID(id)
	if err != nil {
		return SkippedEntry{}, false, err
	}
	waiting.DueAt, err = decodeTime(dueAt)
	if err != nil {
		return SkippedEntry{}, false, err
	}
	return waiting, true, nil
}
