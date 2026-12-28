package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"reflect"
	"slices"
	"strings"
)

type storeMetadata struct {
	uuid       UUID
	policy     Policy
	durability Durability
	epoch      uint64
	lastOrder  uint64
	counts     StoreCounts
	// Startup validation counts these, because the metadata table cannot store them.
	retries          RetryCounts
	delayed, blocked Count
	stoppedKeys      Count
	// limited has the counts of each limit by its number, and none at zero.
	limited   [maxStoredLimits + 1]limitCounts
	retention retentionPeriods
}

// checkConfig returns an ErrConfigMismatch that names each field that is set and differs from the
// store.
func (m storeMetadata) checkConfig(config Config) error {
	differences := policyDifferences(m.policy, config.Policy.withZerosFrom(m.policy))
	if m.durability != config.Durability {
		differences = append(differences, difference("Durability", m.durability, config.Durability))
	}
	if len(differences) == 0 {
		return nil
	}
	return mismatch(differences)
}

// policyDifferences uses reflection, so that it cannot miss a field.
func policyDifferences(stored, given Policy) []string {
	var differences []string
	storedFields, givenFields := reflect.ValueOf(stored), reflect.ValueOf(given)
	for index := range storedFields.NumField() {
		was, is := storedFields.Field(index).Interface(), givenFields.Field(index).Interface()
		if was != is {
			name := storedFields.Type().Field(index).Name
			differences = append(differences, difference(name, was, is))
		}
	}
	return differences
}

func difference(name string, stored, given any) string {
	return fmt.Sprintf("%s (stored %v, given %v)", name, stored, given)
}

func mismatch(differences []string) error {
	return fmt.Errorf("%s: %w", strings.Join(differences, ", "), ErrConfigMismatch)
}

// info leaves out the physical sizes, which metadata does not have.
func (m storeMetadata) info() StoreInfo {
	retention := m.effectiveRetention()
	return StoreInfo{
		UUID: m.uuid, Epoch: m.epoch, Policy: m.policy, Durability: m.durability,
		Counts: m.counts, Retries: m.retries, Delayed: m.delayed,
		Blocked: m.blocked, StoppedKeys: m.stoppedKeys, RecordLimit: m.recordLimit(),
		ReceiptRetention: retention.receipts, DeadRetention: retention.dead,
	}
}

// deliverableItems is what a drain waits for, besides delayed records that are due.
func (m storeMetadata) deliverableItems() Count {
	return m.counts.PendingItems - m.retries.Dead - m.delayed - m.blocked
}

type recordCounts struct {
	StoreCounts
	retries          RetryCounts
	delayed, blocked Count
	stoppedKeys      Count
	limits           []storedLimit
	limited          [maxStoredLimits + 1]limitCounts
	// interrupted is set when a record has an unresolved attempt.
	interrupted bool
}

// countLimit counts a pending record.
func (c *recordCounts) countLimit(limit limitNumber, state int, failed bool) {
	if limit == 0 {
		return
	}
	c.limited[limit].pending++
	switch {
	case state == receiptReady:
		c.limited[limit].ready++
	case state == receiptScheduled && failed:
		c.limited[limit].retrying++
	}
}

func (s *store) validateLogicalState(
	ctx context.Context,
	metadata storeMetadata,
) (recordCounts, uint64, error) {
	return s.validateLogicalStateObserved(ctx, metadata, nil)
}

func (s *store) validateLogicalStateObserved(
	ctx context.Context,
	metadata storeMetadata,
	observer validationObserver,
) (recordCounts, uint64, error) {
	counts, records, err := s.validateRecordsObserved(ctx, metadata, observer)
	if err != nil {
		return recordCounts{}, 0, err
	}
	if counts.StoreCounts != metadata.counts {
		return recordCounts{}, 0, corrupt("stored counts")
	}
	return counts, records + metaCleanupMarkers, nil
}

func corrupt(reason string) error { return fmt.Errorf("%s: %w", reason, ErrStorage) }

// unknownLayout describes a store that has the version of this build and other tables. Damage and
// changes by hand look like a development build, so it must not call for the deletion alone.
func unknownLayout(detail string) error {
	return fmt.Errorf(
		"unknown layout, %s: if a development build from before the first release wrote the store, "+
			"delete its directory, and otherwise keep it and restore a backup: %w",
		detail, ErrUnsupported,
	)
}

func (s *store) validateSchema(ctx context.Context) (err error) {
	rows, err := s.conn.QueryContext(
		ctx,
		"SELECT integrity_check='ok' FROM pragma_integrity_check LIMIT 1",
	)
	if err != nil {
		return classifySQLError(err)
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	checked := false
	for rows.Next() {
		var result bool
		if err := rows.Scan(&result); err != nil {
			return err
		}
		if !result {
			return corrupt("SQLite integrity")
		}
		checked = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !checked {
		return corrupt("missing integrity result")
	}
	if err := rows.Close(); err != nil {
		return err
	}
	expected := strings.Split(strings.TrimSuffix(strings.TrimSpace(schemaDDL), ";"), ";")
	for i := range expected {
		expected[i] = strings.Join(strings.Fields(expected[i]), " ")
	}
	// Bound Go transfers before Scan. SQLite's native schema loading is separate.
	rows, err = s.conn.QueryContext(ctx, `SELECT coalesce(substr(name,1,80),''),
 CASE WHEN length(CAST(sql AS BLOB))<=? THEN sql ELSE NULL END
 FROM sqlite_schema WHERE sql IS NOT NULL LIMIT ?`, len(schemaDDL), len(expected)+1)
	if err != nil {
		return err
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	count := 0
	for rows.Next() {
		var name string
		var statement sql.NullString
		if err := rows.Scan(&name, &statement); err != nil {
			return err
		}
		unknown := unknownLayout(fmt.Sprintf("table or index %q", name))
		if !statement.Valid || count == len(expected) {
			return unknown
		}
		normalized := strings.Join(strings.Fields(statement.String), " ")
		found := false
		for _, candidate := range expected {
			if normalized == candidate {
				found = true
				break
			}
		}
		if !found {
			return unknown
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != len(expected) {
		return unknownLayout(fmt.Sprintf("%d of %d tables and indexes", count, len(expected)))
	}
	return nil
}

// Validate the common table before querying metadata. This bounds schema transfers.
func (s *store) validateMetadataSchema(ctx context.Context) error {
	var isTable bool
	var statement sql.NullString
	err := s.conn.QueryRowContext(
		ctx,
		`SELECT type='table',
 CASE WHEN length(CAST(sql AS BLOB))<=? THEN sql ELSE NULL END
 FROM sqlite_schema WHERE name='meta' LIMIT 1`,
		len(metadataDDL),
	).Scan(&isTable, &statement)
	if errors.Is(err, sql.ErrNoRows) {
		return corrupt("the tables of the store are missing")
	}
	if err != nil {
		return classifySQLError(err)
	}
	unknown := fmt.Errorf(
		"unknown layout of the table meta, which another release may have written: %w",
		ErrUnsupported,
	)
	if !isTable || !statement.Valid {
		return unknown
	}
	expected := strings.TrimSuffix(strings.TrimSpace(metadataDDL), ";")
	if strings.Join(strings.Fields(statement.String), " ") !=
		strings.Join(strings.Fields(expected), " ") {
		return unknown
	}
	return nil
}

func (s *store) readMetadata(ctx context.Context) (_ storeMetadata, err error) {
	if err := s.validateMetadataSchema(ctx); err != nil {
		return storeMetadata{}, err
	}
	rows, err := s.conn.QueryContext(ctx, `SELECT CASE WHEN typeof(key)='integer' THEN key ELSE 0 END,
 typeof(value), length(value),
 CASE WHEN typeof(value)='blob' AND length(value)<=56 THEN value ELSE NULL END
 FROM meta ORDER BY key LIMIT 16`)
	if err != nil {
		return storeMetadata{}, err
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	var values [metaCleanupMarkers][]byte
	count := 0
	for rows.Next() {
		var key, length int
		var kind string
		var value []byte
		if err := rows.Scan(&key, &kind, &length, &value); err != nil {
			return storeMetadata{}, err
		}
		count++
		if key != count || key > len(values) || kind != "blob" {
			return storeMetadata{}, corrupt("metadata key")
		}
		expected := 8
		switch key {
		case metaFormat:
			expected = 13
		case metaUUID:
			expected = 16
		case metaPolicy:
			expected = 56
		case metaDurability:
			expected = 1
		}
		if length != expected {
			return storeMetadata{}, corrupt("metadata length")
		}
		values[key-1] = value
	}
	if err := rows.Err(); err != nil {
		return storeMetadata{}, err
	}
	if count != len(values) {
		return storeMetadata{}, corrupt("missing metadata")
	}
	switch format := string(values[metaFormat-1]); format {
	case storeFormat:
	case developmentFormat:
		return storeMetadata{}, fmt.Errorf(
			"format %q: a development build from before the first release wrote the store, "+
				"delete its directory to start over: %w",
			format, ErrUnsupported,
		)
	default:
		return storeMetadata{}, fmt.Errorf("format %q: %w", format, ErrUnsupported)
	}
	for _, field := range []struct {
		name      string
		key       int
		supported uint64
	}{
		{"schema", metaSchema, schemaVersion},
		{"format", metaFormatVersion, formatVersion},
		{"accounting", metaAccountingVersion, accountingVersion},
	} {
		if found := binary.BigEndian.Uint64(values[field.key-1]); found != field.supported {
			return storeMetadata{}, fmt.Errorf(
				"%s version %d of %s, but this build supports %d: %w",
				field.name, found, storeFormat, field.supported, ErrUnsupported,
			)
		}
	}
	policy, err := decodePolicy(values[metaPolicy-1])
	if err != nil {
		return storeMetadata{}, err
	}
	durability := Durability(values[metaDurability-1][0])
	if durability > ProcessCrash {
		return storeMetadata{}, fmt.Errorf("stored %v: %w", durability, ErrUnsupported)
	}
	metadata := storeMetadata{policy: policy, durability: durability}
	copy(metadata.uuid[:], values[metaUUID-1])
	metadata.epoch = binary.BigEndian.Uint64(values[metaEpoch-1])
	metadata.lastOrder = binary.BigEndian.Uint64(values[metaLastOrder-1])
	var counts [6]uint64
	for i := range counts {
		counts[i] = binary.BigEndian.Uint64(values[metaPendingItems+i-1])
	}
	if counts[0] > uint64(policy.MaxPendingItems) || counts[1] > uint64(policy.MaxPendingPayload) ||
		counts[2] > uint64(policy.MaxReceipts) || counts[3] > uint64(policy.MaxProducers) ||
		counts[4] > counts[3] || counts[5] > counts[4] {
		return storeMetadata{}, corrupt("count limits")
	}
	metadata.counts = StoreCounts{
		PendingItems: Count(counts[0]), PendingPayload: Bytes(counts[1]), Receipts: Count(counts[2]),
		Producers: Count(counts[3]), RetiredProducers: Count(counts[4]), CleanupMarkers: Count(counts[5]),
	}
	return metadata, nil
}

// validateProducers adds the producers to counts and returns their number.
func (s *store) validateProducers(
	ctx context.Context,
	policy Policy,
	counts *recordCounts,
) (records uint64, err error) {
	rows, err := s.conn.QueryContext(ctx, validationProducersQuery)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	for rows.Next() {
		var producer, floor []byte
		var retired, cleanup int
		if err := rows.Scan(&producer, &retired, &floor, &cleanup); err != nil {
			return records, err
		}
		validFlags := retired >= 0 && retired <= 1 && cleanup >= 0 && cleanup <= 1
		if len(producer) != 16 || len(floor) != 8 || !validFlags {
			return records, corrupt("producer shape")
		}
		if retired == 0 {
			if binary.BigEndian.Uint64(floor) != 0 || cleanup != 0 {
				return records, corrupt("unretired producer")
			}
		}
		counts.Producers, err = validationCount(counts.Producers, 1, policy.MaxProducers)
		if err != nil {
			return records, err
		}
		counts.RetiredProducers += Count(retired)
		counts.CleanupMarkers += Count(cleanup)
		records++
		if err := ctx.Err(); err != nil {
			return records, err
		}
	}
	return records, rows.Err()
}

func (s *store) validateRecordsObserved(
	ctx context.Context,
	metadata storeMetadata,
	observer validationObserver,
) (_ recordCounts, records uint64, err error) {
	var counts recordCounts
	counts.limits, err = s.readLimits(ctx)
	if err != nil {
		return counts, records, err
	}
	records += uint64(len(counts.limits))
	producers, err := s.validateProducers(ctx, metadata.policy, &counts)
	records += producers
	if err != nil {
		return counts, records, err
	}
	rows, err := s.conn.QueryContext(ctx, validationReceiptsQuery)
	if err != nil {
		return counts, records, err
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	var errorRows uint64
	for rows.Next() {
		var key, digest, order, token []byte
		var state int
		var attempts attemptColumns
		if err := rows.Scan(&key, &digest, &state, &order, &token, &attempts.failed,
			&attempts.maximum, &attempts.failedAt, &attempts.stateAt, &attempts.started,
			&attempts.acceptedAt, &attempts.key, &attempts.priority, &attempts.absorbsEqual,
			&attempts.limit, &attempts.freesKey, &attempts.runAt, &attempts.errorLength); err != nil {
			return counts, records, err
		}
		validState := state >= 0 && state <= receiptBlocked
		if len(key) != 24 || len(digest) != 32 || len(order) != 8 || !validState {
			return counts, records, corrupt("receipt shape")
		}
		accepted := binary.BigEndian.Uint64(order)
		if accepted == 0 || accepted > metadata.lastOrder {
			return counts, records, corrupt("acceptance order")
		}
		pending := isPending(state)
		floor, err := s.validateRetirement(ctx, key, pending)
		if err != nil {
			return counts, records, err
		}
		if err := attempts.validate(state, pending); err != nil {
			return counts, records, err
		}
		hasLimit := slices.ContainsFunc(counts.limits, func(limit storedLimit) bool {
			return int64(limit.number) == attempts.limit
		})
		if attempts.limit != 0 && !hasLimit {
			return counts, records, corrupt("limit of a record")
		}
		if attempts.errorLength.Valid {
			errorRows++
		}
		if attempts.started.Int64 != startNone {
			counts.interrupted = true
		}
		if state == receiptAcknowledged {
			if err := metadata.validateStoredToken(token); err != nil {
				return counts, records, err
			}
		} else if len(token) != 0 {
			return counts, records, corrupt("pending token")
		}
		if pending {
			recordObserver := validationRecordObserver{
				observer: observer,
				scanDestinations: cap(key) + cap(digest) + cap(order) + cap(token) + cap(floor) +
					attempts.scanDestinations(),
			}
			length, err := s.validatePayloadObserved(
				ctx,
				key,
				digest,
				metadata.policy,
				recordObserver,
			)
			if err != nil {
				return counts, records, err
			}
			records++
			if err := ctx.Err(); err != nil {
				return counts, records, err
			}
			counts.PendingItems, err = validationCount(
				counts.PendingItems,
				1,
				metadata.policy.MaxPendingItems,
			)
			if err != nil {
				return counts, records, err
			}
			if Bytes(length) > metadata.policy.MaxPendingPayload-counts.PendingPayload {
				return counts, records, corrupt("pending payload limit")
			}
			counts.PendingPayload += Bytes(length)
			counts.countLimit(limitNumber(attempts.limit), state, attempts.anyFailed())
			switch {
			case state == receiptBlocked:
				counts.blocked++
			case state == receiptDead:
				counts.retries.Dead++
				if attempts.key != nil && attempts.freesKey == 0 {
					counts.stoppedKeys++
				}
			case state == receiptScheduled && attempts.anyFailed():
				counts.retries.Scheduled++
			case state == receiptScheduled:
				counts.delayed++
			}
		}
		counts.Receipts, err = validationCount(counts.Receipts, 1, metadata.policy.MaxReceipts)
		if err != nil {
			return counts, records, err
		}
		records++
		if err := ctx.Err(); err != nil {
			return counts, records, err
		}
	}
	if err := rows.Err(); err != nil {
		return counts, records, err
	}
	if err := rows.Close(); err != nil {
		return counts, records, err
	}
	var payloadCount uint64
	if err := s.conn.QueryRowContext(ctx, "SELECT count(*) FROM payloads").Scan(
		&payloadCount,
	); err != nil {
		return counts, records, err
	}
	if payloadCount != uint64(counts.PendingItems) {
		return counts, records, corrupt("payload relationship")
	}
	var storedErrors uint64
	if err := s.conn.QueryRowContext(ctx, "SELECT count(*) FROM failures").Scan(
		&storedErrors,
	); err != nil {
		return counts, records, err
	}
	if storedErrors != errorRows {
		return counts, records, corrupt("error relationship")
	}
	var misplaced bool
	err = s.conn.QueryRowContext(ctx, validationKeyOrderQuery).Scan(&misplaced)
	if err != nil {
		return counts, records, err
	}
	if misplaced {
		return counts, records, corrupt("order of a serial key")
	}
	return counts, records, nil
}

// validateRetirement checks a receipt against its producer and returns the stored floor.
func (s *store) validateRetirement(ctx context.Context, id []byte, pending bool) ([]byte, error) {
	var retired, cleanup int
	var floor []byte
	err := s.conn.QueryRowContext(
		ctx,
		`SELECT CASE WHEN typeof(has_retirement)='integer' THEN has_retirement ELSE -1 END,
 CASE WHEN typeof(retired_through)='blob' AND length(retired_through)=8
 THEN retired_through END,
 CASE WHEN typeof(cleanup_needed)='integer' THEN cleanup_needed ELSE -1 END
 FROM producers WHERE producer=?`,
		id[:16],
	).Scan(&retired, &floor, &cleanup)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errors.Join(corrupt("receipt producer"), err)
	}
	if err != nil {
		return nil, classifySQLError(err)
	}
	if len(floor) != 8 {
		return nil, corrupt("producer floor")
	}
	covered := retired == 1 && bytes.Compare(id[16:], floor) <= 0
	if covered && (pending || cleanup == 0) {
		return nil, corrupt("retirement relationship")
	}
	return floor, nil
}

func (m storeMetadata) validateStoredToken(stored []byte) error {
	if len(stored) != 16 {
		return corrupt("ack token length")
	}
	epoch, attempt := binary.BigEndian.Uint64(stored), binary.BigEndian.Uint64(stored[8:])
	if epoch == 0 || epoch > m.epoch || attempt == 0 {
		return corrupt("ack token identity")
	}
	return nil
}

// attemptColumns holds the columns of a receipt after ack_token, and the length of its error row.
type attemptColumns struct {
	failed, maximum, failedAt, stateAt, acceptedAt, key []byte
	runAt                                               []byte
	started, errorLength                                sql.NullInt64
	priority, absorbsEqual, limit, freesKey             int64
}

func (a attemptColumns) scanDestinations() int {
	return cap(a.failed) + cap(a.maximum) + cap(a.failedAt) + cap(a.stateAt) + cap(a.acceptedAt) +
		cap(a.key) + cap(a.runAt)
}

// anyFailed requires a pending record's validated columns.
func (a attemptColumns) anyFailed() bool {
	return binary.BigEndian.Uint32(a.failed) != 0
}

func (a attemptColumns) validate(state int, pending bool) error {
	if len(a.stateAt) != 8 {
		return corrupt("state time shape")
	}
	stateAt := binary.BigEndian.Uint64(a.stateAt)
	if stateAt == 0 || stateAt > math.MaxInt64 {
		return corrupt("state time")
	}
	if len(a.acceptedAt) != 8 {
		return corrupt("acceptance time shape")
	}
	acceptedAt := binary.BigEndian.Uint64(a.acceptedAt)
	if acceptedAt == 0 || acceptedAt > math.MaxInt64 {
		return corrupt("acceptance time")
	}
	if !pending {
		empty := a.failed == nil && a.maximum == nil && a.failedAt == nil &&
			!a.started.Valid && !a.errorLength.Valid && a.key == nil && a.priority == 0 &&
			a.absorbsEqual == 0 && a.limit == 0 && a.freesKey == 0 && a.runAt == nil
		if !empty {
			return corrupt("attempts of a finished record")
		}
		return nil
	}

	validStarted := a.started.Valid && a.started.Int64 >= startNone &&
		a.started.Int64 <= startCanceled
	if len(a.failed) != 4 || len(a.maximum) != 4 || len(a.failedAt) != 8 || !validStarted {
		return corrupt("attempt shape")
	}
	failed := binary.BigEndian.Uint32(a.failed)
	failedAt := binary.BigEndian.Uint64(a.failedAt)
	if failedAt > math.MaxInt64 {
		return corrupt("attempt time")
	}
	if (failedAt != 0) != (failed != 0) {
		return corrupt("failure time")
	}
	if state == receiptDead && failed == 0 {
		return corrupt("dead record without a failed attempt")
	}
	if state != receiptDead && failed == math.MaxUint32 {
		return corrupt("attempt count of a live record")
	}
	if a.started.Int64 != startNone && state != receiptReady {
		return corrupt("started attempt")
	}
	if _, err := decodeSerialKey(a.key); err != nil {
		return err
	}
	if a.runAt != nil {
		if len(a.runAt) != 8 {
			return corrupt("planned time shape")
		}
		runAt := binary.BigEndian.Uint64(a.runAt)
		if runAt == 0 || runAt > math.MaxInt64 {
			return corrupt("planned time")
		}
	}
	if a.priority < int64(PriorityLow) || a.priority > int64(PriorityHigh) {
		return corrupt("priority")
	}
	validFlag := a.absorbsEqual == 0 || (a.absorbsEqual == 1 && state != receiptDead)
	if !validFlag {
		return corrupt("flag for equal work")
	}
	if a.freesKey != 0 && (a.freesKey != 1 || a.key == nil) {
		return corrupt("choice to free a serial key")
	}
	if state == receiptBlocked {
		// A due time would make it scheduled without counting its failed attempts.
		retried := a.freesKey == 1 && a.absorbsEqual == 0 && stateAt == acceptedAt
		if a.key == nil || stateAt < acceptedAt || (failed != 0 && !retried) {
			return corrupt("blocked record")
		}
	}
	if a.errorLength.Valid {
		validLength := a.errorLength.Int64 >= 0 && a.errorLength.Int64 <= maxErrorBytes
		if failed == 0 || !validLength {
			return corrupt("error row")
		}
	}
	return nil
}

func (s *store) validatePayloadObserved(
	ctx context.Context,
	key, digest []byte,
	policy Policy,
	observer validationObserver,
) (int, error) {
	var codecLength, payloadLength, storedLength int
	var codecType, payloadType string
	err := s.conn.QueryRowContext(ctx, `SELECT typeof(codec), length(codec), typeof(payload),
 length(payload),
 CASE WHEN typeof(payload_length)='integer' THEN payload_length ELSE -1 END
 FROM payloads WHERE id=?`, key).
		Scan(&codecType, &codecLength, &payloadType, &payloadLength, &storedLength)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, corrupt("missing pending payload")
	}
	if err != nil {
		return 0, err
	}
	if codecType != "blob" || payloadType != "blob" || codecLength < 0 || payloadLength < 0 ||
		uint64(codecLength) > uint64(policy.MaxCodec) ||
		uint64(payloadLength) > uint64(policy.MaxPayload) ||
		storedLength != payloadLength {
		return 0, corrupt("payload shape")
	}
	digestHash := newEntryDigest(uint64(codecLength))
	if err := s.hashPayloadColumnObserved(
		ctx,
		key,
		codecChunkQuery,
		codecLength,
		digestHash,
		observer,
	); err != nil {
		return 0, err
	}
	writeDigestLength(digestHash, uint64(payloadLength))
	if err := s.hashPayloadColumnObserved(
		ctx,
		key,
		payloadChunkQuery,
		payloadLength,
		digestHash,
		observer,
	); err != nil {
		return 0, err
	}
	var actual [32]byte
	copy(actual[:], digestHash.Sum(nil))
	if !bytes.Equal(actual[:], digest) {
		return 0, corrupt("payload digest")
	}
	return payloadLength, nil
}

// validationObserver observes chunk lengths and Scan-destination BLOB capacities only.
// Driver source copies and fixed hash state are covered separately by the layout ledger.
// It never receives the buffer, so it cannot extend that buffer's lifetime.
type validationObserver interface {
	ObserveValidationChunk(query string, offset, transferred, scanDestinations int)
}

// The receipt and producer-floor projections stay live while its payload is hashed.
// Include their Scan destinations without claiming to measure driver-owned buffers.
type validationRecordObserver struct {
	observer         validationObserver
	scanDestinations int
}

func (o validationRecordObserver) ObserveValidationChunk(
	query string,
	offset, transferred, scanDestinations int,
) {
	if o.observer != nil {
		o.observer.ObserveValidationChunk(
			query,
			offset,
			transferred,
			o.scanDestinations+scanDestinations,
		)
	}
}

const validationChunkBytes = 32 << 10

// SQLite reloads at least the whole column for every chunk query, even when an index finds
// the record, so fixed-size chunks would cost quadratic time in the column length. Columns
// above 512 KiB instead use chunks of 1/16 of their length, rounded up. That trades at most
// 16 reloads per column against buffering at most 1/16 of the column per chunk.
const validationMaxChunks = 16

const codecChunkQuery = "SELECT substr(codec,?,?) FROM payloads WHERE id=?"
const payloadChunkQuery = "SELECT substr(payload,?,?) FROM payloads WHERE id=?"

func validationCount(current Count, additional uint64, limit Count) (Count, error) {
	if current > limit || additional > uint64(limit-current) {
		return 0, corrupt("record count limit")
	}
	return Count(uint64(current) + additional), nil
}

func (s *store) hashPayloadColumnObserved(
	ctx context.Context,
	key []byte,
	query string,
	length int,
	digest hash.Hash,
	observer validationObserver,
) error {
	chunkBytes := max(validationChunkBytes, (length+validationMaxChunks-1)/validationMaxChunks)
	for offset := 0; offset < length; {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := min(chunkBytes, length-offset)
		var chunk []byte
		if err := s.conn.QueryRowContext(ctx, query, offset+1, size, key).Scan(&chunk); err != nil {
			return err
		}
		if len(chunk) != size {
			return corrupt("payload chunk length")
		}
		if observer != nil {
			observer.ObserveValidationChunk(query, offset, len(chunk), cap(chunk))
		}
		// hash.Hash writes consume their input and never return an error.
		_, _ = digest.Write(chunk)
		offset += size
	}
	return ctx.Err()
}

const validationProducersQuery = `SELECT
 CASE WHEN typeof(producer)='blob' AND length(producer)=16 THEN producer END,
 CASE WHEN typeof(has_retirement)='integer' THEN has_retirement ELSE -1 END,
 CASE WHEN typeof(retired_through)='blob' AND length(retired_through)=8
 THEN retired_through END,
 CASE WHEN typeof(cleanup_needed)='integer' THEN cleanup_needed ELSE -1 END
 FROM producers ORDER BY producer`

// A record must be blocked exactly if another one precedes it in its key. A store without keys has
// an empty index, which the query names so that it never reads the table instead.
const validationKeyOrderQuery = `SELECT EXISTS(SELECT 1 FROM receipts r INDEXED BY key_order
 WHERE ` + inLineOfKey + ` AND (r.state=6)<>EXISTS(SELECT 1 FROM receipts p
 WHERE p.serial_key=r.serial_key AND p.accept_order<r.accept_order
 AND ` + inLineOfKey + `) LIMIT 1)`

const validationReceiptsQuery = `SELECT
 CASE WHEN typeof(id)='blob' AND length(id)=24 THEN id END,
 CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest END,
 CASE WHEN typeof(state)='integer' THEN state ELSE -1 END,
 CASE WHEN typeof(accept_order)='blob' AND length(accept_order)=8 THEN accept_order END,
 CASE WHEN ack_token IS NULL THEN NULL
 WHEN typeof(ack_token)='blob' AND length(ack_token)=16 THEN ack_token ELSE x'00' END,
 CASE WHEN failed_attempts IS NULL THEN NULL
 WHEN typeof(failed_attempts)='blob' AND length(failed_attempts)=4
 THEN failed_attempts ELSE x'00' END,
 CASE WHEN max_attempts IS NULL THEN NULL
 WHEN typeof(max_attempts)='blob' AND length(max_attempts)=4 THEN max_attempts ELSE x'00' END,
 CASE WHEN failed_at IS NULL THEN NULL
 WHEN typeof(failed_at)='blob' AND length(failed_at)=8 THEN failed_at ELSE x'00' END,
 CASE WHEN state_at IS NULL THEN NULL
 WHEN typeof(state_at)='blob' AND length(state_at)=8 THEN state_at ELSE x'00' END,
 CASE WHEN started IS NULL THEN NULL WHEN typeof(started)='integer' THEN started ELSE -1 END,
 CASE WHEN typeof(accepted_at)='blob' AND length(accepted_at)=8 THEN accepted_at END,
 CASE WHEN serial_key IS NULL THEN NULL
 WHEN typeof(serial_key)='blob' AND length(serial_key)=16 THEN serial_key ELSE x'00' END,
 CASE WHEN typeof(priority)='integer' THEN priority ELSE 8 END,
 CASE WHEN typeof(absorbs_equal)='integer' THEN absorbs_equal ELSE -1 END,
 CASE WHEN typeof(limit_number)='integer' THEN limit_number ELSE -1 END,
 CASE WHEN typeof(frees_serial_key)='integer' THEN frees_serial_key ELSE -1 END,
 CASE WHEN run_at IS NULL THEN NULL
 WHEN typeof(run_at)='blob' AND length(run_at)=8 THEN run_at ELSE x'00' END,
 (SELECT CASE WHEN typeof(error)='blob' THEN length(error) ELSE -1 END
 FROM failures WHERE failures.id=receipts.id) FROM receipts ORDER BY id`
