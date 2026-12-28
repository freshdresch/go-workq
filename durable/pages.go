package durable

import (
	"context"
	"errors"
	"strconv"
)

const (
	basePages = 32
	// A failure without its text adds about 137 bytes of table and index entries, and SQLite can
	// leave the pages of a B-tree only one third full, so a record can need about 411 bytes.
	reservedPerRecord Bytes = 448
	// A first RetireThrough adds an index entry of about 20 bytes, which stays until cleanup.
	reservedPerProducer Bytes = 64
	textRoomPerRecord   Bytes = 1024
	// textRoomShare is the part of the limit that the text room can take at most.
	textRoomShare = 16
	// textMargin exceeds what one error text and its failure can need.
	textMargin = 8

	// An entry changes at most 9 B-trees, and one insert needs a few pages in each.
	pagesPerEntry     = 64
	pagesPerOperation = 8
	// encodedPerPage allows for the headers of overflow pages and for pointer-map pages.
	encodedPerPage Bytes = 4000
)

const textNotStored = "error text not stored: database full"

type pageUse struct {
	total, free uint64
}

// leaves reports whether at least needed pages below limit are available.
func (u pageUse) leaves(needed uint64, limit Bytes) bool {
	return u.total+needed <= uint64(limit/pageSize)+u.free
}

func pagesFor(size, perPage Bytes) uint64 {
	pages := uint64(size / perPage)
	if size%perPage != 0 {
		pages++
	}
	return pages
}

// reservePages is what only finishing work may use.
func reservePages(pending, producers uint64) uint64 {
	size := reservedPerRecord*Bytes(pending) + reservedPerProducer*Bytes(producers)
	return basePages + pagesFor(size, pageSize)
}

// newRecordFloor is what new records and producers must leave, the reserve and the text room.
func newRecordFloor(pending, producers uint64, limit Bytes) uint64 {
	textRoom := pagesFor(textRoomPerRecord*Bytes(pending), pageSize)
	return reservePages(pending, producers) + min(textRoom, uint64(limit/pageSize)/textRoomShare)
}

// recordLimit is the most that the pages in use can reach through new records.
func (m storeMetadata) recordLimit() Bytes {
	limit := m.policy.DatabaseLimit
	floor := newRecordFloor(uint64(m.counts.PendingItems), uint64(m.counts.Producers), limit)
	return limit - min(Bytes(floor)*pageSize, limit)
}

// filledPages counts only the full pages of each entry that is stored anew, because the rest can go
// into free space in existing pages.
func filledPages(entries []Entry, roles []entryRole) uint64 {
	var pages uint64
	for index, entry := range entries {
		if roles[index].storedAnew() {
			pages += uint64(len(entry.Codec)+len(entry.Payload)) / uint64(pageSize)
		}
	}
	return pages
}

// nearLimit is false only if the group cannot reach the text room, whatever its commands do.
func (g *commandGroup) nearLimit(use pageUse, metadata storeMetadata) bool {
	var entries, others uint64
	var encoded Bytes
	for index := range g.count {
		slot := g.commands[index].slot
		operations, size := slot.work()
		encoded += size
		if slot.submit {
			entries += uint64(operations)
		} else {
			others += uint64(operations)
		}
	}

	limit := metadata.policy.DatabaseLimit
	pending := uint64(metadata.counts.PendingItems) + entries
	producers := uint64(metadata.counts.Producers) + entries
	needed := newRecordFloor(pending, producers, limit) +
		pagesFor(encoded, encodedPerPage) + pagesPerEntry*entries + pagesPerOperation*others
	return !use.leaves(needed, limit)
}

func (s *store) readPages(ctx context.Context) (pageUse, error) {
	var use pageUse
	if err := s.conn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&use.total); err != nil {
		return pageUse{}, err
	}
	if err := s.conn.QueryRowContext(ctx, "PRAGMA freelist_count").Scan(&use.free); err != nil {
		return pageUse{}, err
	}
	return use, nil
}

// setMaxPages returns the limit in effect, because SQLite never sets it below the page count.
func (s *store) setMaxPages(ctx context.Context, requested int64) (actual int64, err error) {
	statement := "PRAGMA max_page_count=" + strconv.FormatInt(requested, 10)
	err = s.conn.QueryRowContext(ctx, statement).Scan(&actual)
	return actual, err
}

// insertNew undoes insert and returns ErrCapacity if too few pages would remain. metadata has
// the counts after insert. If filled pages do not fit, insert does not run and writes no WAL.
// Any other error leaves the page limit raised, so the session must stop.
func (s *store) insertNew(
	ctx context.Context,
	metadata storeMetadata,
	filled uint64,
	insert func() error,
) error {
	limit, counts := metadata.policy.DatabaseLimit, metadata.counts
	floor := newRecordFloor(uint64(counts.PendingItems), uint64(counts.Producers), limit)
	use, err := s.readPages(ctx)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	if !use.leaves(floor+filled, limit) {
		return databaseFull(limit)
	}

	if _, err := s.conn.ExecContext(ctx, "SAVEPOINT new_data"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	// Reaching max_page_count would end the whole transaction, not only the savepoint.
	if err := s.requireMaxPages(ctx, int64(sqliteMaxPages)); err != nil {
		return err
	}
	if err := insert(); err != nil {
		return err
	}
	use, err = s.readPages(ctx)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}

	fits := use.leaves(floor, limit)
	if !fits {
		if _, err := s.conn.ExecContext(ctx, "ROLLBACK TO new_data"); err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	if _, err := s.conn.ExecContext(ctx, "RELEASE new_data"); err != nil {
		return errors.Join(ErrStorage, err)
	}
	if err := s.requireMaxPages(ctx, int64(limit/pageSize)); err != nil {
		return err
	}
	if !fits {
		return databaseFull(limit)
	}
	return nil
}

func databaseFull(limit Bytes) error {
	return &capacityError{limit: "DatabaseLimit", value: uint64(limit), kind: ErrCapacity}
}

func (s *store) requireMaxPages(ctx context.Context, requested int64) error {
	actual, err := s.setMaxPages(ctx, requested)
	if err != nil {
		return errors.Join(ErrStorage, err)
	}
	if actual != requested {
		return corrupt("page limit did not change")
	}
	return nil
}

// textToStore returns text, or textNotStored if text could use the reserve.
func (s *store) textToStore(
	ctx context.Context,
	text []byte,
	metadata storeMetadata,
) ([]byte, error) {
	use, err := s.readPages(ctx)
	if err != nil {
		return nil, errors.Join(ErrStorage, err)
	}
	counts := metadata.counts
	reserve := reservePages(uint64(counts.PendingItems), uint64(counts.Producers))
	if !use.leaves(reserve+textMargin, metadata.policy.DatabaseLimit) {
		return []byte(textNotStored), nil
	}
	return text, nil
}
