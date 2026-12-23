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
	"strings"
)

type storeMetadata struct {
	uuid       UUID
	policy     DurablePolicy
	durability Durability
	epoch      uint64
	lastOrder  uint64
	counts     StoreCounts
	// Startup validation counts these, because the metadata table cannot store them.
	retries RetryCounts
	delayed Count
	// Only v2 stores these, in a table of their own.
	retention retentionPeriods
}

// checkConfig returns an ErrConfigMismatch that names each field that differs from the store.
func (m storeMetadata) checkConfig(config Config) error {
	differences := policyDifferences(m.policy, config.Policy)
	if m.durability != config.Durability {
		differences = append(differences, difference("Durability", m.durability, config.Durability))
	}
	if len(differences) == 0 {
		return nil
	}
	return mismatch(differences)
}

// policyDifferences uses reflection, so that it cannot miss a field.
func policyDifferences(stored, given DurablePolicy) []string {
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
		ReceiptRetention: retention.receipts, DeadRetention: retention.dead,
	}
}

// deliverableItems is what a drain waits for, besides delayed records that are due.
func (m storeMetadata) deliverableItems() Count {
	return m.counts.PendingItems - m.retries.Dead - m.delayed
}

type recordCounts struct {
	StoreCounts
	retries RetryCounts
	delayed Count
	// interrupted is set when a record has an unresolved attempt.
	interrupted bool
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

func (s *store) validateSchemaForProfile(ctx context.Context, profile ProfileID) (err error) {
	ddl, err := schemaForProfile(profile)
	if err != nil {
		return err
	}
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
	expected := strings.Split(strings.TrimSuffix(strings.TrimSpace(ddl), ";"), ";")
	for i := range expected {
		expected[i] = strings.Join(strings.Fields(expected[i]), " ")
	}
	// Bound Go transfers before Scan. SQLite's native schema loading is separate.
	rows, err = s.conn.QueryContext(ctx, `SELECT coalesce(substr(name,1,80),''),
 CASE WHEN length(CAST(sql AS BLOB))<=? THEN sql ELSE NULL END
 FROM sqlite_schema WHERE sql IS NOT NULL LIMIT ?`, len(ddl), len(expected)+1)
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
		unknown := fmt.Errorf(
			"unknown layout of the table or index %q, which another release may have written: %w",
			name, ErrUnsupported,
		)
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
		return fmt.Errorf(
			"%d of %d tables and indexes: %w", count, len(expected), ErrUnsupported,
		)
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
	if !isTable || !statement.Valid {
		return fmt.Errorf("unknown layout of the table meta: %w", ErrUnsupported)
	}
	expected := strings.TrimSuffix(strings.TrimSpace(metadataDDL), ";")
	if strings.Join(strings.Fields(statement.String), " ") !=
		strings.Join(strings.Fields(expected), " ") {
		return fmt.Errorf("unknown layout of the table meta: %w", ErrUnsupported)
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
		case metaProfile:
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
	profile := ProfileID(values[metaProfile-1])
	version, err := schemaVersionForProfile(profile)
	if err != nil {
		return storeMetadata{}, err
	}
	for _, field := range []struct {
		name      string
		key       int
		supported uint64
	}{
		{"schema", metaSchema, version},
		{"profile", metaProfileVersion, 1},
		{"accounting", metaAccountingVersion, 1},
	} {
		if found := binary.BigEndian.Uint64(values[field.key-1]); found != field.supported {
			return storeMetadata{}, fmt.Errorf(
				"%s version %d of %s, but this build supports %d: %w",
				field.name, found, profile, field.supported, ErrUnsupported,
			)
		}
	}
	policy, err := decodePolicy(ProfileID(values[metaProfile-1]), values[metaPolicy-1])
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

func (s *store) validateRecordsObserved(
	ctx context.Context,
	metadata storeMetadata,
	observer validationObserver,
) (_ recordCounts, records uint64, err error) {
	var counts recordCounts
	profile := metadata.policy.Profile
	lastState := receiptAcknowledged
	if profile == profileSQLiteWALV2 {
		lastState = receiptExpired
	}
	rows, err := s.conn.QueryContext(ctx, validationProducersQuery)
	if err != nil {
		return counts, records, err
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	for rows.Next() {
		var producer, floor []byte
		var retired, cleanup int
		if err := rows.Scan(&producer, &retired, &floor, &cleanup); err != nil {
			return counts, records, err
		}
		validFlags := retired >= 0 && retired <= 1 && cleanup >= 0 && cleanup <= 1
		if len(producer) != 16 || len(floor) != 8 || !validFlags {
			return counts, records, corrupt("producer shape")
		}
		if retired == 0 {
			if binary.BigEndian.Uint64(floor) != 0 || cleanup != 0 {
				return counts, records, corrupt("unretired producer")
			}
		}
		counts.Producers, err = validationCount(counts.Producers, 1, metadata.policy.MaxProducers)
		if err != nil {
			return counts, records, err
		}
		counts.RetiredProducers += Count(retired)
		counts.CleanupMarkers += Count(cleanup)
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
	rows, err = s.conn.QueryContext(ctx, receiptQueriesForProfile(profile).validate)
	if err != nil {
		return counts, records, err
	}
	defer func(opened *sql.Rows) { err = errors.Join(err, classifySQLError(opened.Close())) }(rows)
	var errorRows uint64
	for rows.Next() {
		var key, digest, order, token []byte
		var state int
		var attempts attemptColumns
		columns := []any{&key, &digest, &state, &order, &token}
		if profile == profileSQLiteWALV2 {
			columns = append(columns, &attempts.failed, &attempts.maximum, &attempts.failedAt,
				&attempts.stateAt, &attempts.started, &attempts.acceptedAt, &attempts.errorLength)
		}
		if err := rows.Scan(columns...); err != nil {
			return counts, records, err
		}
		validState := state >= 0 && state <= lastState
		if len(key) != 24 || len(digest) != 32 || len(order) != 8 || !validState {
			return counts, records, corrupt("receipt shape")
		}
		accepted := binary.BigEndian.Uint64(order)
		if accepted == 0 || accepted > metadata.lastOrder {
			return counts, records, corrupt("acceptance order")
		}
		var retired, cleanup int
		var floor []byte
		err := s.conn.QueryRowContext(
			ctx,
			`SELECT CASE WHEN typeof(has_retirement)='integer' THEN has_retirement ELSE -1 END,
 CASE WHEN typeof(retired_through)='blob' AND length(retired_through)=8
 THEN retired_through END,
 CASE WHEN typeof(cleanup_needed)='integer' THEN cleanup_needed ELSE -1 END
 FROM producers WHERE producer=?`,
			key[:16],
		).Scan(&retired, &floor, &cleanup)
		if errors.Is(err, sql.ErrNoRows) {
			return counts, records, errors.Join(corrupt("receipt producer"), err)
		}
		if err != nil {
			return counts, records, classifySQLError(err)
		}
		if len(floor) != 8 {
			return counts, records, corrupt("producer floor")
		}
		pending := state == receiptReady || state == receiptScheduled || state == receiptDead
		if retired == 1 && bytes.Compare(key[16:], floor) <= 0 {
			if pending || cleanup == 0 {
				return counts, records, corrupt("retirement relationship")
			}
		}
		if profile == profileSQLiteWALV2 {
			if err := attempts.validate(state, pending); err != nil {
				return counts, records, err
			}
			if attempts.errorLength.Valid {
				errorRows++
			}
			if attempts.started.Int64 == 1 {
				counts.interrupted = true
			}
		}
		if state == receiptAcknowledged {
			if err := metadata.validateStoredToken(key, token); err != nil {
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
			switch {
			case state == receiptDead:
				counts.retries.Dead++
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
	if profile != profileSQLiteWALV2 {
		return counts, records, nil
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
	return counts, records, nil
}

func (m storeMetadata) validateStoredToken(key, stored []byte) error {
	length := 56
	if m.policy.Profile == profileSQLiteWALV2 {
		length = 16
	}
	if len(stored) != length {
		return corrupt("ack token length")
	}

	epochBytes, attemptBytes := stored[:8], stored[length-8:]
	if m.policy.Profile != profileSQLiteWALV2 {
		if !bytes.Equal(stored[:16], m.uuid[:]) || !bytes.Equal(stored[24:48], key) {
			return corrupt("ack token identity")
		}
		epochBytes = stored[16:24]
	}
	epoch := binary.BigEndian.Uint64(epochBytes)
	if epoch == 0 || epoch > m.epoch || binary.BigEndian.Uint64(attemptBytes) == 0 {
		return corrupt("ack token identity")
	}
	return nil
}

// attemptColumns holds what only a v2 receipt has, including the length of its error row.
type attemptColumns struct {
	failed, maximum, failedAt, stateAt, acceptedAt []byte
	started, errorLength                           sql.NullInt64
}

func (a attemptColumns) scanDestinations() int {
	return cap(a.failed) + cap(a.maximum) + cap(a.failedAt) + cap(a.stateAt) + cap(a.acceptedAt)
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
	if binary.BigEndian.Uint64(a.acceptedAt) > math.MaxInt64 {
		return corrupt("acceptance time")
	}
	if !pending {
		empty := a.failed == nil && a.maximum == nil && a.failedAt == nil &&
			!a.started.Valid && !a.errorLength.Valid
		if !empty {
			return corrupt("attempts of a finished record")
		}
		return nil
	}

	validStarted := a.started.Valid && (a.started.Int64 == 0 || a.started.Int64 == 1)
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
	if a.started.Int64 == 1 && state != receiptReady {
		return corrupt("started attempt")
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
	policy DurablePolicy,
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

const validationReceiptColumns = `
 CASE WHEN typeof(id)='blob' AND length(id)=24 THEN id END,
 CASE WHEN typeof(digest)='blob' AND length(digest)=32 THEN digest END,
 CASE WHEN typeof(state)='integer' THEN state ELSE -1 END,
 CASE WHEN typeof(accept_order)='blob' AND length(accept_order)=8 THEN accept_order END,
 CASE WHEN ack_token IS NULL THEN NULL
 WHEN typeof(ack_token)='blob' AND length(ack_token) IN (16,56) THEN ack_token ELSE x'00' END`

const validationAttemptColumns = `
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
 (SELECT CASE WHEN typeof(error)='blob' THEN length(error) ELSE -1 END
 FROM failures WHERE failures.id=receipts.id)`
