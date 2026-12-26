package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// SubmitBatch atomically accepts all entries or identical retries. Caller inputs
// must remain unchanged until return. After return callers may reuse storage even
// when cancellation returns Unknown. StopAdmission rejects empty batches too.
// It leaves out each entry that Entry.SkipIfWaiting makes redundant and lists it in the result.
// If the new records do not fit, it returns [ErrCapacity] and the session continues. Submit
// again once work has finished. A batch too large for an empty store fails every time. While
// MaxReceipts is reached, finishing work is not enough, because receipts must be removed. A
// payload, codec, or batch above its own limit returns [ErrInvalidInput]. A new entry whose
// Entry.LimitName is not in Config.Limits returns [ErrUnknownLimit].
//
// An error about one entry, which is [ErrConflict], [ErrRetired], ErrUnknownLimit, or two entries
// with the same ID, wraps a [*RecordError]. The batch can have other entries that would fail too.
func (q *Queue) SubmitBatch(ctx context.Context, entries []Entry) (SubmitResult, error) {
	return q.submitBatchObserved(ctx, entries, nil)
}

func (q *Queue) submitBatchObserved(
	ctx context.Context,
	entries []Entry,
	observer commandObserver,
) (SubmitResult, error) {
	refused := SubmitResult{Decision: NotApplied}
	if ctx == nil {
		return refused, ErrInvalidInput
	}
	if err := cancellation(ctx); err != nil {
		return refused, err
	}

	allocation, err := q.validateSubmit(ctx, entries)
	if err != nil {
		return refused, err
	}
	slot, err := q.reserve(ctx, &q.ordinary, allocation.charge, true)
	if err != nil {
		return refused, err
	}
	slot.entries, slot.keys = copyEntries(entries, allocation.payload), hashSerialKeys(entries)
	slot.limits = q.limitNumbers(entries)
	slot.observer = observer
	var found foundWork
	slot.found = &found
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(&q.ordinary, slot)
		q.mu.Unlock()
		return refused, err
	}
	result, _, err := q.await(ctx, &q.ordinary, slot)
	if err != nil {
		// After a cancellation, the coordinator can still write to found.
		return SubmitResult{Decision: result.Decision}, nameLimit(err, entries)
	}
	return SubmitResult{
		Decision: result.Decision, Existing: found.existing, Skipped: found.skipped,
	}, nil
}

// foundWork lists the entries that a submission did not store, in the order of the batch.
type foundWork struct {
	existing []ExistingEntry
	skipped  []SkippedEntry
}

type submitAllocation struct {
	payload int
	// flagged counts the entries with SkipIfWaiting.
	flagged int
	charge  Bytes
}

func (q *Queue) validateSubmit(
	ctx context.Context,
	entries []Entry,
) (submitAllocation, error) {
	if len(entries) > int(q.config.Runtime.Batches.SubmitItems) {
		return submitAllocation{}, fmt.Errorf(
			"batch of %d entries exceeds Batches.SubmitItems of %d: %w",
			len(entries), q.config.Runtime.Batches.SubmitItems, ErrInvalidInput,
		)
	}
	var encoded, payload, codecs, largestCodec Bytes
	for index, entry := range entries {
		// The duplicate scan below is quadratic in a batch limit callers can raise.
		if err := cancellation(ctx); err != nil {
			return submitAllocation{}, err
		}

		codecBytes, payloadBytes := Bytes(len(entry.Codec)), Bytes(len(entry.Payload))
		if codecBytes > q.config.Policy.MaxCodec {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: codec of %d bytes exceeds MaxCodec of %d: %w",
				index, codecBytes, q.config.Policy.MaxCodec, ErrInvalidInput,
			)
		}
		if payloadBytes > q.config.Policy.MaxPayload {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: payload of %d bytes exceeds MaxPayload of %d: %w",
				index, payloadBytes, q.config.Policy.MaxPayload, ErrInvalidInput,
			)
		}
		if entry.Priority < PriorityLow || entry.Priority > PriorityHigh {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: unknown %v: %w", index, entry.Priority, ErrInvalidInput,
			)
		}
		needsV2 := entry.MaxAttempts != 0 || !entry.RunAt.IsZero() || entry.SerialKey != "" ||
			entry.Priority != PriorityNormal || entry.SkipIfWaiting || entry.LimitName != "" ||
			entry.LeaveKeyWhenDead
		if needsV2 && q.config.Policy.Format != FormatV2 {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: MaxAttempts, RunAt, SerialKey, LeaveKeyWhenDead, Priority, SkipIfWaiting, "+
					"or LimitName on %s: %w",
				index, q.config.Policy.Format, ErrInvalidInput,
			)
		}
		if !storable(entry.RunAt) {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: RunAt out of range: %w", index, ErrInvalidInput,
			)
		}
		if entry.SkipIfWaiting && !entry.RunAt.IsZero() {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: SkipIfWaiting with RunAt: %w", index, ErrInvalidInput,
			)
		}
		work, err := checkedAdd(codecBytes, payloadBytes)
		if err != nil {
			return submitAllocation{}, err
		}
		work, err = checkedAdd(work, 88)
		if err != nil {
			return submitAllocation{}, err
		}
		encoded, err = checkedAdd(encoded, work)
		if err != nil || encoded > q.config.Runtime.Batches.SubmitEncoded {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: batch exceeds Batches.SubmitEncoded of %d: %w",
				index, q.config.Runtime.Batches.SubmitEncoded, ErrInvalidInput,
			)
		}
		payload, err = checkedAdd(payload, payloadBytes)
		if err != nil {
			return submitAllocation{}, err
		}
		codec, err := allocationCharge(codecBytes)
		if err != nil {
			return submitAllocation{}, err
		}
		codecs, err = checkedAdd(codecs, codec)
		if err != nil {
			return submitAllocation{}, err
		}
		largestCodec = max(largestCodec, codec)
		for previous := range index {
			if entries[previous].ID == entry.ID {
				return submitAllocation{}, &RecordError{ID: entry.ID, Err: fmt.Errorf(
					"entries %d and %d have the same ID %s: %w",
					previous, index, entry.ID.text(), ErrInvalidInput,
				)}
			}
		}
	}
	flagged := countFlagged(entries)
	charge, err := submitCharge(
		Bytes(len(entries)),
		Bytes(flagged),
		payload,
		codecs,
		largestCodec,
	)
	if err != nil {
		return submitAllocation{}, err
	}
	return submitAllocation{payload: int(payload), flagged: flagged, charge: charge}, nil
}

// copyEntries leaves out the serial keys and the names of the limits, because the queue keeps only
// hashes and numbers of them. LeaveKeyWhenDead means nothing without a key.
func copyEntries(entries []Entry, payloadBytes int) []Entry {
	if len(entries) == 0 {
		return nil
	}
	arena := make([]byte, payloadBytes)
	copied := make([]Entry, len(entries))
	offset := 0
	for index, entry := range entries {
		end := offset + len(entry.Payload)
		copy(arena[offset:end], entry.Payload)
		copied[index] = Entry{
			ID:               entry.ID,
			Codec:            strings.Clone(entry.Codec),
			Payload:          arena[offset:end:end],
			MaxAttempts:      entry.MaxAttempts,
			Priority:         entry.Priority,
			SkipIfWaiting:    entry.SkipIfWaiting,
			LeaveKeyWhenDead: entry.LeaveKeyWhenDead && entry.SerialKey != "",
			RunAt:            entry.RunAt,
		}
		offset = end
	}
	return copied
}

// firstDue is zero if the entry can run now.
func (e Entry) firstDue(now time.Time) time.Time {
	if !e.RunAt.After(now) {
		return time.Time{}
	}
	return ceilMillis(e.RunAt)
}

// entryRole is what a submission does with one entry.
type entryRole uint8

const (
	// entryRepeated is already stored, so it changes nothing.
	entryRepeated entryRole = iota
	entryFresh
	// entryBlocked is fresh and waits for an earlier record with its serial key.
	entryBlocked
	// entrySkipped is redundant. It uses up a number of the acceptance order, because a commit that
	// changes nothing would not sync the last changes of the record that it relies on.
	entrySkipped
)

// storedAnew reports whether the submission adds a record for the entry.
func (r entryRole) storedAnew() bool { return r == entryFresh || r == entryBlocked }

// earliestDue is zero if no fresh entry becomes scheduled.
func earliestDue(entries []Entry, roles []entryRole, now time.Time) time.Time {
	var earliest time.Time
	for index, entry := range entries {
		due := entry.firstDue(now)
		if roles[index] != entryFresh || due.IsZero() {
			continue
		}
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	return earliest
}

// readyLanes returns the lanes of the fresh entries that can run now, apart for those with a limit.
func readyLanes(
	slot *command,
	roles []entryRole,
	now time.Time,
) (ready [laneCount]bool, limited []limitLane) {
	for index, entry := range slot.entries {
		if roles[index] != entryFresh || !entry.firstDue(now).IsZero() {
			continue
		}
		woken := limitLane{limit: limitAt(slot.limits, index), lane: laneOf(entry.Priority)}
		if woken.limit == 0 {
			ready[woken.lane] = true
		} else if !slices.Contains(limited, woken) {
			limited = append(limited, woken)
		}
	}
	return ready, limited
}

// countOrderedAfter counts the later entries that have a number in the acceptance order.
func countOrderedAfter(roles []entryRole, index int) int {
	count := 0
	for _, role := range roles[index+1:] {
		if role != entryRepeated {
			count++
		}
	}
	return count
}

const storedEntrySource = `
 FROM (SELECT 1) LEFT JOIN producers p ON p.producer=? LEFT JOIN receipts r ON r.id=? LIMIT 1`

// storedEntry is what the store holds for an ID. The digest is nil without a receipt.
type storedEntry struct {
	knownProducer bool
	retired       bool
	digest        []byte
	status        StatusKind
	// key is only known while the record is pending.
	key serialKey
}

func (e storedEntry) pending() bool {
	return e.status == StatusPending || e.status == StatusDead
}

func (s *store) readEntry(ctx context.Context, format Format, id ID) (storedEntry, error) {
	encoded := encodeID(id)
	var hasRetirement sql.NullBool
	var state int
	var floor, digest, encodedKey []byte
	query := receiptQueriesForFormat(format).stored
	err := s.conn.QueryRowContext(ctx, query, id.Producer[:], encoded[:]).
		Scan(&hasRetirement, &floor, &digest, &state, &encodedKey)
	if err != nil {
		return storedEntry{}, err
	}
	key, err := decodeSerialKey(encodedKey)
	if err != nil {
		return storedEntry{}, err
	}
	stored := storedEntry{
		knownProducer: hasRetirement.Valid, digest: digest, status: statusOf(state), key: key,
	}
	if !stored.knownProducer {
		return stored, nil
	}
	retiredThrough, err := decodeUint64(floor)
	if err != nil {
		return storedEntry{}, err
	}
	stored.retired = hasRetirement.Bool && id.Sequence <= retiredThrough
	return stored, nil
}

// errPendingFull is an ErrCapacity that removing receipts cannot help.
var errPendingFull = fmt.Errorf("pending work: %w", ErrCapacity)

// submitPlan is what a submission does.
type submitPlan struct {
	// metadata has the state after the submission.
	metadata storeMetadata
	roles    []entryRole
	// producers are the unknown producers of the entries that are stored anew.
	producers [][16]byte
	found     foundWork
}

// validateStoredSubmit decides about all entries before any is stored.
func (q *Queue) validateStoredSubmit(
	ctx context.Context,
	entries []Entry,
	keys []serialKey,
	limits []limitNumber,
	now time.Time,
	metadata storeMetadata,
) (submitPlan, error) {
	roles := make([]entryRole, len(entries))
	producers := make([][16]byte, 0, len(entries))
	var found foundWork
	batch := newBatchWork(entries, limits)
	for index, entry := range entries {
		stored, err := q.opened.storage.readEntry(ctx, metadata.policy.Format, entry.ID)
		if err != nil {
			return submitPlan{}, errors.Join(ErrStorage, err)
		}
		if stored.retired {
			return submitPlan{}, retired(entry.ID)
		}
		if stored.digest != nil {
			if err := stored.checkRepeat(entry, keys[index]); err != nil {
				return submitPlan{}, err
			}
			if found.existing == nil {
				found.existing = make([]ExistingEntry, 0, len(entries)-index)
			}
			found.existing = append(found.existing, ExistingEntry{ID: entry.ID, Status: stored.status})
			continue
		}
		metadata.lastOrder, err = nextIdentity(metadata.lastOrder)
		if err != nil {
			return submitPlan{}, err
		}
		key := keys[index]
		work := equalWork{limit: limitAt(limits, index), maximum: entry.MaxAttempts}
		if entry.SkipIfWaiting {
			work.digest = entryDigest(entry.Codec, entry.Payload)
			waiting, waits, err := q.findWaiting(ctx, batch, index, key, work)
			if err != nil {
				return submitPlan{}, errors.Join(ErrStorage, err)
			}
			if waits {
				if found.skipped == nil {
					found.skipped = make([]SkippedEntry, 0, countFlagged(entries[index:]))
				}
				roles[index], found.skipped = entrySkipped, append(found.skipped, waiting)
				continue
			}
		}
		if !q.acceptsLimit(work.limit) {
			return submitPlan{}, &RecordError{ID: entry.ID, Err: ErrUnknownLimit}
		}
		roles[index] = entryFresh
		if err := metadata.checkRoom(Bytes(len(entry.Payload))); err != nil {
			return submitPlan{}, err
		}
		metadata.counts.PendingItems++
		metadata = metadata.withPending(work.limit)
		metadata.counts.PendingPayload += Bytes(len(entry.Payload))
		metadata.counts.Receipts++
		mustWait, err := q.mustWait(ctx, batch, key)
		if err != nil {
			return submitPlan{}, errors.Join(ErrStorage, err)
		}
		if mustWait {
			roles[index] = entryBlocked
		}
		batch.add(index, entry, key, work)
		switch {
		case roles[index] == entryBlocked:
			metadata.blocked++
		case !entry.firstDue(now).IsZero():
			metadata.delayed++
		default:
			metadata = metadata.withReady(work.limit)
		}
		if stored.knownProducer || slices.Contains(producers, entry.ID.Producer) {
			continue
		}
		if metadata.counts.Producers >= metadata.policy.MaxProducers {
			return submitPlan{}, &capacityError{
				limit: "MaxProducers", value: uint64(metadata.policy.MaxProducers), kind: ErrCapacity,
			}
		}
		producers = append(producers, entry.ID.Producer)
		metadata.counts.Producers++
	}
	return submitPlan{
		metadata: metadata, roles: roles, producers: producers, found: found,
	}, nil
}

// checkRepeat reports whether an entry with a known ID repeats the first accepted submission.
func (e storedEntry) checkRepeat(entry Entry, key serialKey) error {
	digest := entryDigest(entry.Codec, entry.Payload)
	if !bytes.Equal(e.digest, digest[:]) {
		return &RecordError{ID: entry.ID, Err: fmt.Errorf(
			"record %s is stored with another codec or payload: %w", entry.ID.text(), ErrConflict,
		)}
	}
	if e.pending() && e.key != key {
		return &RecordError{ID: entry.ID, Err: fmt.Errorf(
			"record %s is pending with another serial key: %w", entry.ID.text(), ErrConflict,
		)}
	}
	return nil
}

// checkRoom reports whether the store accepts one more record with a payload of this size.
func (m storeMetadata) checkRoom(payload Bytes) error {
	counts, policy := m.counts, m.policy
	if counts.PendingItems >= policy.MaxPendingItems {
		return &capacityError{
			limit: "MaxPendingItems", value: uint64(policy.MaxPendingItems), kind: errPendingFull,
		}
	}
	if counts.PendingPayload > policy.MaxPendingPayload ||
		payload > policy.MaxPendingPayload-counts.PendingPayload {
		return &capacityError{
			limit: "MaxPendingPayload", value: uint64(policy.MaxPendingPayload), kind: errPendingFull,
		}
	}
	if counts.Receipts >= policy.MaxReceipts {
		full := &capacityError{
			limit: "MaxReceipts", value: uint64(policy.MaxReceipts), kind: ErrCapacity,
		}
		if policy.Format == FormatV2 {
			full.remedy = ", which a shorter Config.ReceiptRetention frees sooner"
		}
		return full
	}
	return nil
}

// mustWait reports whether an earlier record has the key, in the batch or in the store.
func (q *Queue) mustWait(ctx context.Context, batch batchWork, key serialKey) (bool, error) {
	if key == (serialKey{}) {
		return false, nil
	}
	if _, inBatch := batch.lastOfKey[key]; inBatch {
		return true, nil
	}
	return q.opened.storage.keyInUse(ctx, key)
}

func (s *store) insertProducers(ctx context.Context, producers [][16]byte) error {
	zero := encodeUint64(0)
	for _, producer := range producers {
		_, err := s.conn.ExecContext(ctx, "INSERT INTO producers VALUES(?,0,?,0)", producer[:], zero[:])
		if err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	return nil
}

// insertFresh stores the entries that are neither repeated nor skipped. metadata has the state
// after them.
func (s *store) insertFresh(
	ctx context.Context,
	slot *command,
	roles []entryRole,
	now time.Time,
	metadata storeMetadata,
) error {
	for index, entry := range slot.entries {
		if !roles[index].storedAnew() {
			continue
		}
		record := newRecord{
			entry:      entry,
			key:        slot.keys[index],
			limit:      limitAt(slot.limits, index),
			blocked:    roles[index] == entryBlocked,
			order:      metadata.lastOrder - uint64(countOrderedAfter(roles, index)),
			acceptedAt: now,
		}
		if err := s.insertRecord(ctx, metadata.policy.Format, record); err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	return nil
}

type newRecord struct {
	entry      Entry
	key        serialKey
	limit      limitNumber
	blocked    bool
	order      uint64
	acceptedAt time.Time
}

func (s *store) insertRecord(ctx context.Context, format Format, record newRecord) error {
	entry := record.entry
	encoded := encodeID(entry.ID)
	digest := entryDigest(entry.Codec, entry.Payload)
	encodedOrder := encodeUint64(record.order)
	receipt := []any{encoded[:], digest[:], encodedOrder[:]}
	if format == FormatV2 {
		acceptedAt := storedMillis(record.acceptedAt)
		state, stateAt := receiptReady, acceptedAt
		if due := entry.firstDue(record.acceptedAt); !due.IsZero() {
			state, stateAt = receiptScheduled, storedMillis(due)
		}
		if record.blocked {
			state = receiptBlocked
		}
		maximum := binary.BigEndian.AppendUint32(nil, uint32(entry.MaxAttempts))
		receipt = append(
			receipt,
			maximum,
			state,
			stateAt[:],
			acceptedAt[:],
			record.key.encoded(),
			entry.Priority,
			entry.SkipIfWaiting,
			record.limit,
			entry.LeaveKeyWhenDead,
		)
	}
	insert := receiptQueriesForFormat(format).insert
	if _, err := s.conn.ExecContext(ctx, insert, receipt...); err != nil {
		return err
	}
	// A nonnil zero-length slice binds a BLOB. Nil would bind SQL NULL.
	payload := entry.Payload
	if payload == nil {
		payload = []byte{}
	}
	_, err := s.conn.ExecContext(ctx, "INSERT INTO payloads VALUES(?,?,?,?)",
		encoded[:], []byte(entry.Codec), payload, len(payload))
	return err
}

func (s *store) writeSubmitMetadata(ctx context.Context, metadata storeMetadata) error {
	values := [...]struct {
		key   int
		value uint64
	}{
		{metaLastOrder, metadata.lastOrder},
		{metaPendingItems, uint64(metadata.counts.PendingItems)},
		{metaPendingPayload, uint64(metadata.counts.PendingPayload)},
		{metaReceipts, uint64(metadata.counts.Receipts)},
		{metaProducers, uint64(metadata.counts.Producers)},
		{metaRetiredProducers, uint64(metadata.counts.RetiredProducers)},
		{metaCleanupMarkers, uint64(metadata.counts.CleanupMarkers)},
	}
	for _, value := range values {
		encoded := encodeUint64(value.value)
		if _, err := s.conn.ExecContext(ctx, "UPDATE meta SET value=? WHERE key=?",
			encoded[:], value.key); err != nil {
			return err
		}
	}
	return nil
}
