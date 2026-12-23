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
// If the new records do not fit, it returns [ErrCapacity] and the session continues. Submit
// again once work has finished. A batch too large for an empty store fails every time. While
// MaxReceipts is reached, finishing work is not enough, because receipts must be removed. A
// payload, codec, or batch above its own limit returns [ErrInvalidInput].
func (q *Queue) SubmitBatch(ctx context.Context, entries []Entry) (SubmitResult, error) {
	result, err := q.submitBatchObserved(ctx, entries, nil)
	return SubmitResult(result), err
}

func (q *Queue) submitBatchObserved(
	ctx context.Context,
	entries []Entry,
	observer commandObserver,
) (CommitResult, error) {
	refused := CommitResult{Decision: NotApplied}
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
	slot.entries = copyEntries(entries, allocation.payload)
	slot.observer = observer
	if err := q.handoff(ctx, slot); err != nil {
		q.mu.Lock()
		q.clearLocked(&q.ordinary, slot)
		q.mu.Unlock()
		return refused, err
	}
	result, _, err := q.await(ctx, &q.ordinary, slot)
	return result, err
}

type submitAllocation struct {
	payload int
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
		needsV2 := entry.MaxAttempts != 0 || !entry.RunAt.IsZero()
		if needsV2 && q.config.Policy.Profile != FormatV2 {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: MaxAttempts or RunAt on %s: %w",
				index, q.config.Policy.Profile, ErrInvalidInput,
			)
		}
		if !storable(entry.RunAt) {
			return submitAllocation{}, fmt.Errorf(
				"entry %d: RunAt out of range: %w", index, ErrInvalidInput,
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
				return submitAllocation{}, fmt.Errorf(
					"entries %d and %d have the same ID %s: %w",
					previous, index, entry.ID.text(), ErrInvalidInput,
				)
			}
		}
	}
	charge, err := submitCharge(Bytes(len(entries)), payload, codecs, largestCodec)
	if err != nil {
		return submitAllocation{}, err
	}
	return submitAllocation{payload: int(payload), charge: charge}, nil
}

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
		copied[index] = Entry{ID: entry.ID, Codec: strings.Clone(entry.Codec),
			Payload: arena[offset:end:end], MaxAttempts: entry.MaxAttempts, RunAt: entry.RunAt}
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

// earliestDue is zero if every fresh entry can run now.
func earliestDue(entries []Entry, fresh []bool, now time.Time) time.Time {
	var earliest time.Time
	for index, entry := range entries {
		due := entry.firstDue(now)
		if !fresh[index] || due.IsZero() {
			continue
		}
		if earliest.IsZero() || due.Before(earliest) {
			earliest = due
		}
	}
	return earliest
}

func countFreshAfter(fresh []bool, index int) int {
	count := 0
	for _, value := range fresh[index+1:] {
		if value {
			count++
		}
	}
	return count
}

const storedEntryQuery = `SELECT p.has_retirement,p.retired_through,r.digest
 FROM (SELECT 1) LEFT JOIN producers p ON p.producer=? LEFT JOIN receipts r ON r.id=? LIMIT 1`

// storedEntry is what the store holds for an ID. The digest is nil without a receipt.
type storedEntry struct {
	knownProducer bool
	retired       bool
	digest        []byte
}

func (s *store) readEntry(ctx context.Context, id ID) (storedEntry, error) {
	encoded := encodeID(id)
	var hasRetirement sql.NullBool
	var floor, digest []byte
	err := s.conn.QueryRowContext(ctx, storedEntryQuery, id.Producer[:], encoded[:]).
		Scan(&hasRetirement, &floor, &digest)
	if err != nil {
		return storedEntry{}, err
	}
	stored := storedEntry{knownProducer: hasRetirement.Valid, digest: digest}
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

// validateStoredSubmit returns the metadata after the submission, which entries are fresh, and
// their unknown producers.
func (q *Queue) validateStoredSubmit(
	ctx context.Context,
	entries []Entry,
	now time.Time,
	metadata storeMetadata,
) (_ storeMetadata, fresh []bool, producers [][16]byte, err error) {
	fresh = make([]bool, len(entries))
	producers = make([][16]byte, 0, len(entries))
	for index, entry := range entries {
		stored, err := q.opened.storage.readEntry(ctx, entry.ID)
		if err != nil {
			return storeMetadata{}, nil, nil, errors.Join(ErrStorage, err)
		}
		if stored.retired {
			return storeMetadata{}, nil, nil, retired(entry.ID)
		}
		if stored.digest != nil {
			digest := entryDigest(entry.Codec, entry.Payload)
			if !bytes.Equal(stored.digest, digest[:]) {
				return storeMetadata{}, nil, nil, fmt.Errorf(
					"record %s is stored with another codec or payload: %w",
					entry.ID.text(), ErrConflict,
				)
			}
			continue
		}
		fresh[index] = true
		metadata.lastOrder, err = nextIdentity(metadata.lastOrder)
		if err != nil {
			return storeMetadata{}, nil, nil, err
		}
		counts, policy := metadata.counts, metadata.policy
		if counts.PendingItems >= policy.MaxPendingItems {
			return storeMetadata{}, nil, nil, &capacityError{
				limit: "MaxPendingItems", value: uint64(policy.MaxPendingItems), kind: errPendingFull,
			}
		}
		if counts.PendingPayload > policy.MaxPendingPayload ||
			Bytes(len(entry.Payload)) > policy.MaxPendingPayload-counts.PendingPayload {
			return storeMetadata{}, nil, nil, &capacityError{
				limit: "MaxPendingPayload", value: uint64(policy.MaxPendingPayload), kind: errPendingFull,
			}
		}
		if counts.Receipts >= policy.MaxReceipts {
			return storeMetadata{}, nil, nil, &capacityError{
				limit: "MaxReceipts", value: uint64(policy.MaxReceipts), kind: ErrCapacity,
			}
		}
		metadata.counts.PendingItems++
		metadata.counts.PendingPayload += Bytes(len(entry.Payload))
		metadata.counts.Receipts++
		if !entry.firstDue(now).IsZero() {
			metadata.delayed++
		}
		if stored.knownProducer || slices.Contains(producers, entry.ID.Producer) {
			continue
		}
		if metadata.counts.Producers >= policy.MaxProducers {
			return storeMetadata{}, nil, nil, &capacityError{
				limit: "MaxProducers", value: uint64(policy.MaxProducers), kind: ErrCapacity,
			}
		}
		producers = append(producers, entry.ID.Producer)
		metadata.counts.Producers++
	}
	return metadata, fresh, producers, nil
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

// insertFresh stores the entries that fresh marks. metadata has the state after them.
func (s *store) insertFresh(
	ctx context.Context,
	entries []Entry,
	fresh []bool,
	now time.Time,
	metadata storeMetadata,
) error {
	for index, entry := range entries {
		if !fresh[index] {
			continue
		}
		order := metadata.lastOrder - uint64(countFreshAfter(fresh, index))
		if err := s.insertEntry(ctx, metadata.policy.Profile, entry, now, order); err != nil {
			return errors.Join(ErrStorage, err)
		}
	}
	return nil
}

func (s *store) insertEntry(
	ctx context.Context,
	profile ProfileID,
	entry Entry,
	now time.Time,
	order uint64,
) error {
	encoded := encodeID(entry.ID)
	digest := entryDigest(entry.Codec, entry.Payload)
	encodedOrder := encodeUint64(order)
	receipt := []any{encoded[:], digest[:], encodedOrder[:]}
	if profile == FormatV2 {
		acceptedAt := storedMillis(now)
		state, stateAt := receiptReady, acceptedAt
		if due := entry.firstDue(now); !due.IsZero() {
			state, stateAt = receiptScheduled, storedMillis(due)
		}
		maximum := binary.BigEndian.AppendUint32(nil, uint32(entry.MaxAttempts))
		receipt = append(receipt, maximum, state, stateAt[:], acceptedAt[:])
	}
	insert := receiptQueriesForProfile(profile).insert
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
