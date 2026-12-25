package durable

import (
	"context"
	"errors"
	"time"
)

const migrationKeysQuery = `SELECT id FROM migration_payloads
 WHERE id>? ORDER BY id LIMIT 256`

const migrationCopyQuery = `INSERT INTO payloads(id,codec,payload,payload_length)
 SELECT id,codec,payload,payload_length FROM migration_payloads WHERE id=?`

// The parameter is the time of the migration, because v1 stores none.
// The || operator returns TEXT but copies every byte, so the CAST restores the exact BLOB.
const migrationReceiptsQuery = `INSERT INTO receipts
 SELECT id,digest,state,accept_order,
 CAST(substr(ack_token,17,8)||substr(ack_token,49,8) AS BLOB),
 CASE state WHEN 0 THEN zeroblob(4) END,CASE state WHEN 0 THEN zeroblob(4) END,
 CASE state WHEN 0 THEN zeroblob(8) END,?,
 CASE state WHEN 0 THEN 0 END,zeroblob(8),NULL,0,0,0,0
 FROM migration_receipts ORDER BY id`

func (s *validatedStore) migrate(ctx context.Context, observer offlineObserver) error {
	// SQLite reports an interrupted RENAME as a generic error that looks like a storage
	// failure. The statement is short because it changes only the schema, so it finishes,
	// and the next statement notices cancellation.
	if _, err := s.storage.conn.ExecContext(
		context.WithoutCancel(ctx),
		"ALTER TABLE payloads RENAME TO migration_payloads",
	); err != nil {
		return classifySQLError(err)
	}
	if err := observeOffline(observer, "migration-renamed", s); err != nil {
		return err
	}
	if _, err := s.storage.conn.ExecContext(ctx, payloadDDLV2); err != nil {
		return classifySQLError(err)
	}
	if err := observeOffline(observer, "migration-created", s); err != nil {
		return err
	}
	// The empty BLOB precedes every valid 24-byte ID, including the all-zero ID.
	lower := []byte{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		keys, count, err := s.storage.migrationKeys(ctx, lower)
		if err != nil {
			return err
		}
		if count == 0 {
			break
		}
		for i := range count {
			if _, err := s.storage.conn.ExecContext(ctx, migrationCopyQuery, keys[i][:]); err != nil {
				return classifySQLError(err)
			}
		}
		if err := observeOffline(observer, "migration-batch", s); err != nil {
			return err
		}
		lower = keys[count-1][:]
	}
	if _, err := s.storage.conn.ExecContext(ctx, "DROP TABLE migration_payloads"); err != nil {
		return classifySQLError(err)
	}
	if err := observeOffline(observer, "migration-dropped", s); err != nil {
		return err
	}
	if err := s.storage.migrateReceipts(ctx); err != nil {
		return err
	}
	version, err := schemaVersionForFormat(FormatV2)
	if err != nil {
		return err
	}
	encoded := encodeUint64(version)
	for _, field := range []struct {
		key   int
		value []byte
	}{
		{metaSchema, encoded[:]},
		{metaFormat, []byte(FormatV2)},
	} {
		if _, err := s.storage.conn.ExecContext(
			ctx,
			"UPDATE meta SET value=? WHERE key=?",
			field.value,
			field.key,
		); err != nil {
			return classifySQLError(err)
		}
	}
	return observeOffline(observer, "migration-metadata", s)
}

func (s *store) migrateReceipts(ctx context.Context) error {
	// This rename must finish for the same reason as the one in migrate.
	if _, err := s.conn.ExecContext(
		context.WithoutCancel(ctx),
		"ALTER TABLE receipts RENAME TO migration_receipts",
	); err != nil {
		return classifySQLError(err)
	}
	migratedAt := storedMillis(ceilMillis(time.Now()))
	for _, statement := range []struct {
		text      string
		arguments []any
	}{
		{"DROP INDEX pending_order", nil},
		{"DROP INDEX pending_producer", nil},
		{receiptsDDLV2, nil},
		// A v1 store holds at most 16,384 receipts, so one statement copies them all.
		{migrationReceiptsQuery, []any{migratedAt[:]}},
		{"DROP TABLE migration_receipts", nil},
		{failuresDDL, nil},
		{retentionDDL, nil},
		{insertRetentionQuery, nil},
		{limitsDDL, nil},
		{receiptIndexDDLV2, nil},
	} {
		if _, err := s.conn.ExecContext(ctx, statement.text, statement.arguments...); err != nil {
			return classifySQLError(err)
		}
	}
	return nil
}

func (s *store) migrationKeys(
	ctx context.Context,
	lower []byte,
) (keys [256][24]byte, count int, err error) {
	rows, err := s.conn.QueryContext(ctx, migrationKeysQuery, lower)
	if err != nil {
		return keys, 0, classifySQLError(err)
	}
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return keys, 0, classifySQLError(errors.Join(err, rows.Close()))
		}
		if len(key) != 24 || count == len(keys) {
			return keys, 0, errors.Join(ErrStorage, rows.Close())
		}
		copy(keys[count][:], key)
		count++
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return keys, 0, classifySQLError(err)
	}
	return keys, count, nil
}
