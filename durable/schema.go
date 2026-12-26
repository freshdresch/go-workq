package durable

import (
	"context"
	"fmt"
)

const metadataDDL = `
CREATE TABLE meta (
 key INTEGER NOT NULL PRIMARY KEY CHECK(typeof(key)='integer' AND key BETWEEN 1 AND 15),
 value BLOB NOT NULL CHECK(typeof(value)='blob'),
 CHECK(length(value)=CASE key
  WHEN 2 THEN 13 WHEN 5 THEN 16 WHEN 6 THEN 56 WHEN 7 THEN 1 ELSE 8 END)
) WITHOUT ROWID;
`

const producersDDL = `CREATE TABLE producers (
 producer BLOB NOT NULL PRIMARY KEY CHECK(typeof(producer)='blob' AND length(producer)=16),
 has_retirement INTEGER NOT NULL
  CHECK(typeof(has_retirement)='integer' AND has_retirement IN (0,1)),
 retired_through BLOB NOT NULL
  CHECK(typeof(retired_through)='blob' AND length(retired_through)=8),
 cleanup_needed INTEGER NOT NULL
  CHECK(typeof(cleanup_needed)='integer' AND cleanup_needed IN (0,1))
) WITHOUT ROWID;
`

const receiptsDDLV1 = `CREATE TABLE receipts (
 id BLOB NOT NULL PRIMARY KEY CHECK(typeof(id)='blob' AND length(id)=24),
 digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32),
 state INTEGER NOT NULL CHECK(typeof(state)='integer' AND state IN (0,1)),
 accept_order BLOB NOT NULL UNIQUE CHECK(typeof(accept_order)='blob' AND length(accept_order)=8),
 ack_token BLOB,
 CHECK((state=0 AND ack_token IS NULL) OR
  (state=1 AND typeof(ack_token)='blob' AND length(ack_token)=56))
) WITHOUT ROWID;
`

// A state above receiptBlocked is for a later release, and validation refuses it until then.
// Every extension, even a new state, must raise the schema version in the same transaction, before
// it writes anything new. Otherwise an older release reports ErrStorage, not ErrUnsupported.
// The constraints have names, so that a later release can replace one with ALTER TABLE.
const receiptsDDLV2 = `CREATE TABLE receipts (
 id BLOB NOT NULL PRIMARY KEY CHECK(typeof(id)='blob' AND length(id)=24),
 digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32),
 state INTEGER NOT NULL
  CONSTRAINT state_range CHECK(typeof(state)='integer' AND state BETWEEN 0 AND 15),
 accept_order BLOB NOT NULL UNIQUE CHECK(typeof(accept_order)='blob' AND length(accept_order)=8),
 ack_token BLOB,
 failed_attempts BLOB,
 max_attempts BLOB,
 failed_at BLOB,
 state_at BLOB NOT NULL
  CHECK(typeof(state_at)='blob' AND length(state_at)=8 AND state_at<>zeroblob(8)),
 started INTEGER,
 accepted_at BLOB NOT NULL CHECK(typeof(accepted_at)='blob' AND length(accepted_at)=8),
 serial_key BLOB,
 priority INTEGER NOT NULL
  CONSTRAINT priority_range CHECK(typeof(priority)='integer' AND priority BETWEEN -128 AND 127),
 absorbs_equal INTEGER NOT NULL
  CONSTRAINT absorbs_equal_flag CHECK(typeof(absorbs_equal)='integer' AND absorbs_equal IN (0,1)),
 limit_number INTEGER NOT NULL
  CONSTRAINT limit_range CHECK(typeof(limit_number)='integer' AND limit_number BETWEEN 0 AND 255),
 leaves_key INTEGER NOT NULL
  CONSTRAINT leaves_key_flag CHECK(typeof(leaves_key)='integer' AND leaves_key IN (0,1)),
 CONSTRAINT token_shape
  CHECK(ack_token IS NULL OR (typeof(ack_token)='blob' AND length(ack_token)=16)),
 CONSTRAINT token_of_ack CHECK(state<>1 OR ack_token IS NOT NULL),
 CONSTRAINT attempt_columns CHECK((failed_attempts IS NULL AND max_attempts IS NULL AND
   failed_at IS NULL AND started IS NULL) OR
  (typeof(failed_attempts)='blob' AND length(failed_attempts)=4 AND
   typeof(max_attempts)='blob' AND length(max_attempts)=4 AND
   typeof(failed_at)='blob' AND length(failed_at)=8 AND
   typeof(started)='integer' AND started IN (0,1))),
 CONSTRAINT serial_key_shape CHECK(serial_key IS NULL OR (failed_attempts IS NOT NULL AND
  typeof(serial_key)='blob' AND length(serial_key)=16 AND serial_key<>zeroblob(16))),
 CONSTRAINT absorbs_equal_use CHECK(absorbs_equal=0 OR (failed_attempts IS NOT NULL AND state<>3)),
 CONSTRAINT limit_use CHECK(limit_number=0 OR failed_attempts IS NOT NULL),
 CONSTRAINT leaves_key_use CHECK(leaves_key=0 OR serial_key IS NOT NULL)
) WITHOUT ROWID;
`

const failuresDDL = `CREATE TABLE failures (
 id BLOB NOT NULL PRIMARY KEY CHECK(typeof(id)='blob' AND length(id)=24),
 error BLOB NOT NULL CHECK(typeof(error)='blob')
) WITHOUT ROWID;
`

// Key 1 is the period of receipts, and key 2 that of dead records.
const retentionDDL = `CREATE TABLE retention (
 key INTEGER NOT NULL PRIMARY KEY CHECK(typeof(key)='integer' AND key IN (1,2)),
 period BLOB NOT NULL CHECK(typeof(period)='blob' AND length(period)=8)
) WITHOUT ROWID;
`

// next_free is a time in nanoseconds. Its fixed size lets Open and Receive change it in a full
// database.
const limitsDDL = `CREATE TABLE limits (
 number INTEGER NOT NULL PRIMARY KEY
  CONSTRAINT number_range CHECK(typeof(number)='integer' AND number BETWEEN 1 AND 255),
 name BLOB NOT NULL UNIQUE CHECK(typeof(name)='blob' AND length(name) BETWEEN 1 AND 64),
 next_free BLOB NOT NULL CHECK(typeof(next_free)='blob' AND length(next_free)=8)
) WITHOUT ROWID;
`

const payloadDDLV1 = `CREATE TABLE payloads (
 id BLOB NOT NULL PRIMARY KEY CHECK(typeof(id)='blob' AND length(id)=24),
 codec BLOB NOT NULL CHECK(typeof(codec)='blob' AND length(codec)<=64),
 payload BLOB NOT NULL CHECK(typeof(payload)='blob' AND length(payload)<=16384),
 payload_length INTEGER NOT NULL
  CHECK(typeof(payload_length)='integer' AND payload_length=length(payload))
) WITHOUT ROWID;
`

const receiptIndexDDLV1 = `CREATE INDEX pending_order ON receipts(accept_order,id) WHERE state=0;
CREATE INDEX pending_producer ON receipts(id) WHERE state=0;
`

const receiptIndexDDLV2 = `CREATE INDEX pending_order
 ON receipts(limit_number,priority,accept_order,id) WHERE state=0;
CREATE INDEX state_order ON receipts(state,state_at,id) WHERE state IN (2,3);
CREATE INDEX failure_order ON receipts(state,id)
 WHERE state IN (2,3) AND failed_attempts>zeroblob(4);
CREATE INDEX pending_producer ON receipts(id) WHERE state IN (0,2,3,6);
CREATE INDEX key_order ON receipts(serial_key,accept_order) WHERE ` + inLineOfKey + `;
CREATE INDEX equal_order ON receipts(digest) WHERE absorbs_equal=1 AND serial_key IS NULL;
`

const cleanupDDL = `CREATE INDEX cleanup_producers ON producers(producer) WHERE cleanup_needed=1;
`

// Unlike the other tables, the v2 payload table keeps its rowid, so an ID search uses the
// small primary key index. WITHOUT ROWID would search whole records, and SQLite loads every
// large record it compares, so one such record would slow each operation on its neighbors.
const payloadDDLV2 = `CREATE TABLE payloads (
 id BLOB NOT NULL PRIMARY KEY CHECK(typeof(id)='blob' AND length(id)=24),
 codec BLOB NOT NULL CHECK(typeof(codec)='blob'),
 payload BLOB NOT NULL CHECK(typeof(payload)='blob'),
 payload_length INTEGER NOT NULL
  CHECK(typeof(payload_length)='integer' AND payload_length=length(payload))
);
`

const schemaDDL = metadataDDL + producersDDL + receiptsDDLV1 + payloadDDLV1 +
	receiptIndexDDLV1 + cleanupDDL
const schemaDDLV2 = metadataDDL + producersDDL + receiptsDDLV2 + payloadDDLV2 + failuresDDL +
	retentionDDL + limitsDDL + receiptIndexDDLV2 + cleanupDDL

// withoutChoices clears what a finished record has no use for, which keeps its receipt small.
const withoutChoices = `serial_key=NULL,priority=0,absorbs_equal=0,limit_number=0,leaves_key=0`

// receiptQueries holds every runtime statement whose text differs between the formats.
type receiptQueries struct {
	validate, insert, deliver, claimed, acknowledge, findPending, findCleanup, hasCleanup string
	// next returns the first ready record after a position. On v2, it then takes the priority and the
	// limit.
	next string
	// stored returns what storedEntry holds.
	stored string
	// status returns the state, accepted_at, and state_at, whose meaning depends on the state.
	status string
}

var receiptQueriesV1 = receiptQueries{
	validate: `SELECT` + validationReceiptColumns + ` FROM receipts ORDER BY id`,
	insert:   "INSERT INTO receipts VALUES(?,?,0,?,NULL)",
	deliver: `SELECT p.payload,p.codec,r.digest,NULL,NULL
 FROM payloads p JOIN receipts r ON r.id=p.id WHERE p.id=?`,
	// v1 records no starts, so every ready record counts as started.
	claimed:     "SELECT state,ack_token,1,NULL,0 FROM receipts WHERE id=?",
	acknowledge: "UPDATE receipts SET state=1,ack_token=? WHERE id=? AND state=0",
	findPending: "SELECT 1 FROM receipts WHERE state=0 AND id>=? AND id<=? LIMIT 1",
	findCleanup: `SELECT id FROM receipts
 WHERE id>=? AND id<=? AND state=1 ORDER BY id LIMIT ?`,
	hasCleanup: "SELECT 1 FROM receipts WHERE id>=? AND id<=? AND state=1 LIMIT 1",
	next: `SELECT accept_order,id FROM receipts
 WHERE state=0 AND (accept_order,id)>(?,?) ORDER BY accept_order,id LIMIT 1`,
	stored: `SELECT p.has_retirement,p.retired_through,r.digest,0,NULL` + storedEntrySource,
	// v1 stores no times, and zero means unknown.
	status: "SELECT state,zeroblob(8),zeroblob(8) FROM receipts WHERE id=?",
}

var receiptQueriesV2 = receiptQueries{
	validate: `SELECT` + validationReceiptColumns + `,` + validationAttemptColumns +
		` FROM receipts ORDER BY id`,
	insert: `INSERT INTO receipts
 VALUES(?1,?2,?5,?3,NULL,zeroblob(4),?4,zeroblob(8),?6,0,?7,?8,?9,?10,?11,?12)`,
	deliver: `SELECT p.payload,p.codec,r.digest,r.failed_attempts,r.max_attempts
 FROM payloads p JOIN receipts r ON r.id=p.id WHERE p.id=?`,
	claimed: `SELECT state,ack_token,coalesce(started,0),serial_key,leaves_key
 FROM receipts WHERE id=?`,
	acknowledge: `UPDATE receipts SET state=1,ack_token=?1,failed_attempts=NULL,max_attempts=NULL,
 failed_at=NULL,state_at=?3,started=NULL,` + withoutChoices + `
 WHERE id=?2 AND state=0`,
	// SQLite uses pending_producer only when the query repeats the index's own condition.
	findPending: "SELECT 1 FROM receipts WHERE state IN (0,2,3,6) AND id>=? AND id<=? LIMIT 1",
	findCleanup: `SELECT id FROM receipts
 WHERE id>=? AND id<=? AND state IN (1,4,5) ORDER BY id LIMIT ?`,
	hasCleanup: "SELECT 1 FROM receipts WHERE id>=? AND id<=? AND state IN (1,4,5) LIMIT 1",
	next: `SELECT accept_order,id FROM receipts
 WHERE state=0 AND limit_number=?4 AND priority=?3 AND (accept_order,id)>(?1,?2)
 ORDER BY accept_order,id LIMIT 1`,
	// Only a pending record has failed_attempts.
	stored: `SELECT p.has_retirement,p.retired_through,r.digest,r.failed_attempts IS NOT NULL,
 r.serial_key` + storedEntrySource,
	status: "SELECT state,accepted_at,state_at FROM receipts WHERE id=?",
}

func receiptQueriesForFormat(format Format) *receiptQueries {
	if format == FormatV2 {
		return &receiptQueriesV2
	}
	return &receiptQueriesV1
}

func schemaForFormat(format Format) (string, error) {
	switch format {
	case FormatV1:
		return schemaDDL, nil
	case FormatV2:
		return schemaDDLV2, nil
	default:
		return "", ErrUnsupported
	}
}

func (s *store) createSchemaForFormat(ctx context.Context, format Format) error {
	ddl, err := schemaForFormat(format)
	if err != nil {
		return err
	}
	if _, err := s.conn.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("create schema: %w: %w", ErrStorage, err)
	}
	return nil
}
