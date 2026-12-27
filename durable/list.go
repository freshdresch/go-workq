package durable

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"slices"
	"strings"
	"unsafe"
)

const (
	// maxPageRecords bounds the memory of one ListRecords call, and maxPageRows its time.
	maxPageRecords = 256
	maxPageRows    = 1024
	// heldBatch is how many claims one pass over them selects, at most.
	heldBatch = 256
)

// Each query takes the codec or NULL, the most rows, and the position after which it starts. It
// returns whether a row belongs to the list, the ID, and the position. A row that does not belong
// still counts, so that a call reads a bounded number of them.
const (
	// length of a BLOB does not load it, so only a codec of the right length is compared.
	listCodecMatch = ` WHEN ?1 IS NULL THEN 1
 ELSE EXISTS(SELECT 1 FROM payloads p WHERE p.id=r.id
 AND CASE WHEN length(p.codec)=length(?1) THEN p.codec=?1 END) END,r.id,`

	// The caller also leaves out held records whose start is not stored yet or that are canceled. A
	// canceled one that nobody holds is listed. listReadyQuery joins one part for each limit.
	listReadyPart = `SELECT CASE WHEN r.started=1 THEN 0` + listCodecMatch + `r.accept_order AS place,
 NULL FROM receipts r WHERE r.state=0 AND r.limit_number=%d AND r.priority=?4 AND r.accept_order>?3`

	listStateColumns = `SELECT CASE` + listCodecMatch + `r.state_at,r.id
 FROM receipts r WHERE r.state IN (2,3) AND (r.state_at,r.id)>(?3,?4) AND `
	listScheduledQuery = listStateColumns + `r.state=2 ORDER BY r.state_at,r.id LIMIT ?2`
	listDeadQuery      = listStateColumns + `r.state=3 ORDER BY r.state_at,r.id LIMIT ?2`

	listFailedQuery = `SELECT CASE` + listCodecMatch + `r.id,NULL
 FROM receipts r WHERE r.state=2 AND r.state IN (2,3) AND r.failed_attempts>zeroblob(4)
 AND r.id>?3 ORDER BY r.id LIMIT ?2`

	listBlockedQuery = `SELECT CASE WHEN r.state<>6 THEN 0` + listCodecMatch +
		`r.serial_key,r.accept_order
 FROM receipts r WHERE ` + inLineOfKey + ` AND (r.serial_key,r.accept_order)>(?3,?4)
 ORDER BY r.serial_key,r.accept_order LIMIT ?2`

	codecQuery = `SELECT EXISTS(SELECT 1 FROM payloads WHERE id=?1
 AND CASE WHEN length(codec)=length(?2) THEN codec=?2 END LIMIT 1)`
)

// listLayout describes a list that the store orders. A position is the two columns one after the
// other. The second one can be empty.
type listLayout struct {
	query         string
	first, second int
}

func (l RecordList) layout() listLayout {
	switch l {
	case ListScheduled:
		return listLayout{query: listScheduledQuery, first: 8, second: 24}
	case ListRetrying:
		return listLayout{query: listFailedQuery, first: 24}
	case ListDead:
		return listLayout{query: listDeadQuery, first: 8, second: 24}
	case ListBlocked:
		return listLayout{query: listBlockedQuery, first: 16, second: 8}
	default:
		return listLayout{}
	}
}

func (l RecordList) positionLength() int {
	switch l {
	case ListReady:
		return 9
	case ListHeld:
		return 16
	default:
		layout := l.layout()
		return layout.first + layout.second
	}
}

// recordList is one ListRecords call while the coordinator reads it.
type recordList struct {
	kind  RecordList
	codec string
	limit int
	// scope is where a cursor of the list is valid.
	scope []byte
	// position is that of the last row read, or empty before the first one.
	position []byte
	rows     int
	ids      []ID
}

func (q *Queue) newRecordList(query RecordQuery) (*recordList, error) {
	if query.List < ListReady || query.List > ListBlocked {
		return nil, fmt.Errorf(
			"RecordQuery.List is %v, but it must name a list such as ListReady: %w",
			query.List, ErrInvalidInput,
		)
	}
	if query.Limit < 0 || query.Limit > maxPageRecords {
		return nil, fmt.Errorf(
			"RecordQuery.Limit %d is not from 0 to %d: %w", query.Limit, maxPageRecords, ErrInvalidInput,
		)
	}
	if Bytes(len(query.Codec)) > q.config.Policy.MaxCodec {
		return nil, fmt.Errorf(
			"RecordQuery.Codec of %d bytes exceeds MaxCodec of %d: %w",
			len(query.Codec), q.config.Policy.MaxCodec, ErrInvalidInput,
		)
	}
	limit, err := q.pageRecords(query.List, cmp.Or(query.Limit, maxPageRecords))
	if err != nil {
		return nil, err
	}
	list := &recordList{
		kind: query.List, codec: query.Codec, limit: limit, scope: q.cursorScope(query.List),
	}
	if query.After != "" {
		if err := list.start(query.After); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// pageCharge covers a page of count records.
func (q *Queue) pageCharge(kind RecordList, count int) (Bytes, error) {
	charge, err := q.recordsCharge(count)
	if err != nil || kind != ListHeld {
		return charge, err
	}
	batches, err := allocationCharge(
		2 * Bytes(q.heldBatch()) * Bytes(unsafe.Sizeof(heldPosition{})),
	)
	if err != nil {
		return 0, err
	}
	return charge + batches, nil
}

// pageRecords returns at most limit records, and leaves most of the budget to the other commands.
func (q *Queue) pageRecords(kind RecordList, limit int) (int, error) {
	for count := limit; count > 1; count-- {
		charge, err := q.pageCharge(kind, count)
		if err != nil {
			return 0, err
		}
		if charge <= q.config.Runtime.Ordinary.Retained/4 {
			return count, nil
		}
	}
	return 1, nil
}

// cursorScope names the store and, for the claims in memory, the session.
func (q *Queue) cursorScope(kind RecordList) []byte {
	q.mu.Lock()
	defer q.mu.Unlock()
	uuid, epoch := q.snapshot.Store.UUID, [8]byte{}
	if kind == ListHeld {
		epoch = encodeUint64(q.snapshot.Store.Epoch)
	}
	return slices.Concat(uuid[:], epoch[:])
}

// cursorSum binds a position to its query and its scope, and it also finds damage.
func (l *recordList) cursorSum(position []byte) []byte {
	sum := sha256.Sum256(slices.Concat([]byte{byte(l.kind)}, l.scope, position, []byte(l.codec)))
	return sum[:8]
}

func (l *recordList) cursor() Cursor {
	encoded := slices.Concat(l.position, l.cursorSum(l.position))
	return Cursor(base64.RawURLEncoding.EncodeToString(encoded))
}

func (l *recordList) start(after Cursor) error {
	refused := fmt.Errorf(
		"RecordQuery.After is damaged, or it belongs to another query, another store, or, for held "+
			"records, another session: %w", ErrInvalidInput,
	)
	length := l.kind.positionLength()
	if len(after) != base64.RawURLEncoding.EncodedLen(length+8) {
		return refused
	}
	encoded, err := base64.RawURLEncoding.Strict().DecodeString(string(after))
	if err != nil || len(encoded) != length+8 {
		return refused
	}
	position, sum := encoded[:length], encoded[length:]
	if !bytes.Equal(sum, l.cursorSum(position)) {
		return refused
	}
	if l.kind == ListReady && laneOf(Priority(position[0])) >= laneCount {
		return refused
	}
	l.position = position
	return nil
}

// ListRecords returns one page of the pending records that query selects, in the order of their
// list:
//
//   - ListReady: the most urgent [Priority] first, and within it in acceptance order
//   - ListHeld: the longest held first
//   - ListScheduled: due first
//   - ListRetrying: in the order of their IDs
//   - ListDead: dead the longest first, which are also the first to expire
//   - ListBlocked: the records of each Entry.SerialKey together, in the order in which they run
//
// For the next page, set RecordQuery.After to RecordPage.Next. One call reads at most 1,024
// records, and a page reserves at most a quarter of RuntimeConfig.Ordinary.Retained unless it has
// only one record. So a page can be short or empty although more follow. [Queue.Records] hides the
// pages.
//
// A list is not a snapshot. A record that changes between two pages can appear twice or not at all.
// Every other one appears exactly once.
//
// ListRecords returns [ErrInvalidInput] for a query without a List, for a Cursor that is damaged or
// belongs to another query, store, or session, and if RuntimeConfig.Ordinary.Retained cannot hold
// even one record with the largest codec, and for held records also the room to order the claims.
// It returns [ErrStopped] once the session ends, and [ErrUnsupported] on sqlite-wal-v1. A separate
// tool that opens the store to call this should set Config.PauseRetention, so that no dead record
// expires.
func (q *Queue) ListRecords(ctx context.Context, query RecordQuery) (RecordPage, error) {
	if q.config.Policy.Format != FormatV2 {
		return RecordPage{}, ErrUnsupported
	}
	list, err := q.newRecordList(query)
	if err != nil {
		return RecordPage{}, err
	}
	charge, err := q.pageCharge(list.kind, list.limit)
	if err != nil {
		return RecordPage{}, err
	}

	var page RecordPage
	err = q.readStore(ctx, charge, func(ctx context.Context) error {
		var err error
		page, err = q.readPage(ctx, list)
		return err
	})
	if err != nil {
		return RecordPage{}, err
	}
	return page, nil
}

// Records returns all pages of [Queue.ListRecords] as one sequence. RecordQuery.Limit is then the
// most records in each page that it reads. It ends after the first error. The loop can call other
// methods of the queue between two records. If it retries records that then fail again, or if new
// ones arrive faster than it reads, the sequence can go on without an end.
func (q *Queue) Records(ctx context.Context, query RecordQuery) iter.Seq2[Record, error] {
	return func(yield func(Record, error) bool) {
		next := query
		for {
			page, err := q.ListRecords(ctx, next)
			if err != nil {
				yield(Record{}, err)
				return
			}
			for _, record := range page.Records {
				if !yield(record, nil) {
					return
				}
			}
			if page.Next == "" {
				return
			}
			next.After = page.Next
		}
	}
}

// readPage runs on the coordinator.
func (q *Queue) readPage(ctx context.Context, list *recordList) (RecordPage, error) {
	read := q.listStored
	switch list.kind {
	case ListReady:
		read = q.listReady
	case ListHeld:
		read = q.listHeld
	}
	ended, err := read(ctx, list)
	if err != nil {
		return RecordPage{}, err
	}
	records, err := q.readRecords(ctx, list.ids)
	if err != nil {
		return RecordPage{}, err
	}
	if list.kind == ListReady {
		// The query lists held records whose start is not stored yet or that are canceled.
		records = slices.DeleteFunc(records, func(record Record) bool { return record.Held })
	}
	page := RecordPage{Records: records}
	if !ended {
		page.Next = list.cursor()
	}
	return page, nil
}

func (q *Queue) listStored(ctx context.Context, list *recordList) (ended bool, err error) {
	layout := list.kind.layout()
	// The empty BLOB precedes every column.
	first, second := []byte{}, []byte{}
	if len(list.position) > 0 {
		first, second = list.position[:layout.first], list.position[layout.first:]
	}
	arguments := []any{first}
	if layout.second > 0 {
		arguments = append(arguments, second)
	}
	return q.opened.storage.listRows(ctx, list, nil, layout.query, arguments...)
}

// listReadyQuery merges the records of one priority with any limit by their acceptance order.
func listReadyQuery(limits []limitNumber) string {
	parts := make([]string, len(limits))
	for index, limit := range limits {
		parts[index] = fmt.Sprintf(listReadyPart, limit)
	}
	return strings.Join(parts, " UNION ALL ") + " ORDER BY place LIMIT ?2"
}

// readyLimits returns the limits that can have ready records, and always zero for those without
// one.
func (q *Queue) readyLimits() []limitNumber {
	limits := []limitNumber{0}
	for _, group := range q.limited {
		if q.opened.metadata.limited[group.number].ready > 0 {
			limits = append(limits, group.number)
		}
	}
	return limits
}

// listReady reads one priority after the other. Its positions start with the priority.
func (q *Queue) listReady(ctx context.Context, list *recordList) (ended bool, err error) {
	from, after := highLane, []byte{}
	if len(list.position) > 0 {
		from, after = laneOf(Priority(list.position[0])), list.position[1:]
	}
	query := listReadyQuery(q.readyLimits())
	for each := from; each < laneCount; each++ {
		priority := each.priority()
		prefix := []byte{byte(priority)}
		ended, err := q.opened.storage.listRows(
			ctx, list, prefix, query, after, priority,
		)
		if err != nil || !ended {
			return false, err
		}
		after = []byte{}
	}
	return true, nil
}

// listRows adds records to the list until the page is full or the call has read enough rows. The
// query has ended only if neither stopped it.
func (s *store) listRows(
	ctx context.Context,
	list *recordList,
	prefix []byte,
	query string,
	after ...any,
) (ended bool, err error) {
	var codec []byte
	if list.codec != "" {
		codec = []byte(list.codec)
	}
	arguments := append([]any{codec, maxPageRows - list.rows}, after...)
	rows, err := s.conn.QueryContext(ctx, query, arguments...)
	if err != nil {
		return false, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	for rows.Next() {
		if len(list.ids) == list.limit {
			return false, nil
		}
		var listed bool
		var encoded, first, second sql.RawBytes
		if err := rows.Scan(&listed, &encoded, &first, &second); err != nil {
			return false, classifySQLError(err)
		}
		list.rows++
		list.position = slices.Concat(prefix, first, second)
		if !listed {
			continue
		}
		id, err := decodeID(encoded)
		if err != nil {
			return false, err
		}
		list.ids = append(list.ids, id)
	}
	return list.rows < maxPageRows, classifySQLError(rows.Err())
}

// heldPosition orders the records that callers hold.
type heldPosition struct {
	since   int64
	attempt uint64
	id      ID
}

func (p heldPosition) compare(other heldPosition) int {
	return cmp.Or(cmp.Compare(p.since, other.since), cmp.Compare(p.attempt, other.attempt))
}

func (p heldPosition) encoded() []byte {
	since, attempt := encodeUint64(uint64(p.since)), encodeUint64(p.attempt)
	return slices.Concat(since[:], attempt[:])
}

func (q *Queue) heldBatch() int { return min(heldBatch, len(q.claims)) }

func (q *Queue) listHeld(ctx context.Context, list *recordList) (ended bool, err error) {
	after := heldPosition{since: math.MinInt64}
	if len(list.position) > 0 {
		after = heldPosition{
			since:   int64(binary.BigEndian.Uint64(list.position[:8])),
			attempt: binary.BigEndian.Uint64(list.position[8:]),
		}
	}
	for list.rows < maxPageRows {
		held := q.heldAfter(after, q.heldBatch())
		for _, position := range held {
			if len(list.ids) == list.limit {
				return false, nil
			}
			listed, err := q.opened.storage.hasCodec(ctx, position.id, list.codec)
			if err != nil {
				return false, err
			}
			list.rows++
			list.position, after = position.encoded(), position
			if listed {
				list.ids = append(list.ids, position.id)
			}
		}
		if len(held) < q.heldBatch() {
			return true, nil
		}
	}
	return false, nil
}

// heldAfter returns the first limit positions after one.
func (q *Queue) heldAfter(after heldPosition, limit int) []heldPosition {
	held := make([]heldPosition, 0, 2*limit)
	q.mu.Lock()
	defer q.mu.Unlock()
	for index := range q.claims {
		slot := &q.claims[index]
		if !slot.acquired {
			continue
		}
		position := heldPosition{
			since:   slot.heldSince.UnixNano(),
			attempt: binary.BigEndian.Uint64(slot.delivery.Token.bytes[48:]),
			id:      slot.delivery.ID,
		}
		if position.compare(after) <= 0 {
			continue
		}
		held = append(held, position)
		if len(held) == cap(held) {
			slices.SortFunc(held, heldPosition.compare)
			held = held[:limit]
		}
	}
	slices.SortFunc(held, heldPosition.compare)
	return held[:min(len(held), limit)]
}

// hasCodec accepts every record if codec is empty.
func (s *store) hasCodec(ctx context.Context, id ID, codec string) (matches bool, err error) {
	if codec == "" {
		return true, nil
	}
	encoded := encodeID(id)
	err = s.conn.QueryRowContext(ctx, codecQuery, encoded[:], []byte(codec)).Scan(&matches)
	return matches, classifySQLError(err)
}
