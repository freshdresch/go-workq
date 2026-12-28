package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
)

// Each query returns the waiting record with the digest, the flag, the limit, the maximum of
// attempts, and at least the priority of an entry, and a zero due time for a ready or blocked one.
// Without a key, that is the one that is due first: SQLite takes id from the row with the minimum,
// and it uses equal_order only if the query repeats the condition of the index.
const (
	waitingDue     = `CASE state WHEN 2 THEN state_at ELSE zeroblob(8) END`
	equalWorkQuery = `SELECT id,min(` + waitingDue + `) FROM receipts
 WHERE digest=?1 AND absorbs_equal=1 AND serial_key IS NULL AND started=0 AND priority>=?2
 AND limit_number=?3 AND max_attempts=?4
 HAVING count(*)>0`
	equalLastOfKeyQuery = `SELECT id,` + waitingDue + ` FROM (
 SELECT * FROM receipts WHERE serial_key=?5 AND ` + inLineOfKey + `
 ORDER BY accept_order DESC LIMIT 1)
 WHERE digest=?1 AND absorbs_equal=1 AND started=0 AND priority>=?2
 AND limit_number=?3 AND max_attempts=?4 AND frees_serial_key=?6`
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
		e.FreeSerialKeyWhenDead == later.FreeSerialKeyWhenDead &&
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
	entries   []Entry
	limits    []limitNumber
	lastOfKey map[serialKey]int
	// lastEqual has only entries with SkipIfWaiting and without a key. The last one of equal work is
	// also the most urgent, because it would have been skipped otherwise.
	lastEqual map[equalWork]int
}

func newBatchWork(entries []Entry, limits []limitNumber) batchWork {
	return batchWork{
		entries: entries, limits: limits,
		lastOfKey: make(map[serialKey]int), lastEqual: make(map[equalWork]int),
	}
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

// findWaiting returns the earlier entry of the batch that makes one with SkipIfWaiting redundant.
func (b batchWork) findWaiting(index int, key serialKey, work equalWork) (waiting ID, found bool) {
	earlier, inBatch := b.lastEqual[work]
	if key != (serialKey{}) {
		earlier, inBatch = b.lastOfKey[key]
	}
	if !inBatch || limitAt(b.limits, earlier) != work.limit {
		return ID{}, false
	}
	return b.entries[earlier].ID, b.entries[earlier].absorbs(b.entries[index])
}

// findWaiting returns the record that makes an entry with SkipIfWaiting redundant, from the batch
// or from the store.
func (q *Queue) findWaiting(
	ctx context.Context,
	batch batchWork,
	index int,
	key serialKey,
	work equalWork,
) (waiting SkippedEntry, found bool, err error) {
	entry := batch.entries[index]
	if earlier, found := batch.findWaiting(index, key, work); found {
		return SkippedEntry{ID: entry.ID, WaitingID: earlier}, true, nil
	}
	if _, inBatch := batch.lastOfKey[key]; inBatch {
		// No stored record is the last one of the key anymore.
		return SkippedEntry{}, false, nil
	}
	return q.opened.storage.findWaiting(ctx, entry, key, work)
}

func (s *store) findWaiting(
	ctx context.Context,
	entry Entry,
	key serialKey,
	work equalWork,
) (waiting SkippedEntry, found bool, err error) {
	maximum := binary.BigEndian.AppendUint32(nil, uint32(work.maximum))
	query := equalWorkQuery
	arguments := []any{work.digest[:], entry.Priority, work.limit, maximum}
	if key != (serialKey{}) {
		query, arguments = equalLastOfKeyQuery, append(arguments, key[:], entry.FreeSerialKeyWhenDead)
	}
	var id, dueAt []byte
	err = s.conn.QueryRowContext(ctx, query, arguments...).Scan(&id, &dueAt)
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
