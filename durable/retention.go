package durable

import (
	"cmp"
	"context"
	"errors"
	"time"
)

const (
	defaultRetention = 7 * 24 * time.Hour
	minimumRetention = time.Millisecond
	// keepForever is the only negative period that a store holds.
	keepForever time.Duration = -1
)

const (
	// Zero BLOBs mean that no session has set a period.
	insertRetentionQuery = "INSERT INTO retention VALUES(1,zeroblob(8)),(2,zeroblob(8))"
	readRetentionQuery   = `SELECT CASE WHEN typeof(key)='integer' THEN key ELSE 0 END,
 CASE WHEN typeof(period)='blob' AND length(period)=8 THEN period END
 FROM retention ORDER BY key LIMIT 3`
	updateRetentionQuery = "UPDATE retention SET period=CASE key WHEN 1 THEN ? ELSE ? END"
)

// retentionPeriods holds zero for a period that no session has set.
type retentionPeriods struct {
	receipts, dead time.Duration
}

// updated returns the periods that a session with config stores.
func (p retentionPeriods) updated(config Config) retentionPeriods {
	if config.PauseRetention {
		return p
	}
	return retentionPeriods{
		receipts: cmp.Or(max(config.ReceiptRetention, keepForever), p.receipts),
		dead:     cmp.Or(max(config.Retry.DeadRetention, keepForever), p.dead),
	}
}

func (m storeMetadata) effectiveRetention() retentionPeriods {
	if m.policy.Profile != profileSQLiteWALV2 {
		return retentionPeriods{receipts: keepForever, dead: keepForever}
	}
	return retentionPeriods{
		receipts: cmp.Or(m.retention.receipts, defaultRetention),
		dead:     cmp.Or(m.retention.dead, defaultRetention),
	}
}

// readRetention requires a validated schema. It returns no periods for v1.
func (s *store) readRetention(
	ctx context.Context,
	profile ProfileID,
) (_ retentionPeriods, err error) {
	if profile != profileSQLiteWALV2 {
		return retentionPeriods{}, nil
	}
	rows, err := s.conn.QueryContext(ctx, readRetentionQuery)
	if err != nil {
		return retentionPeriods{}, classifySQLError(err)
	}
	defer func() { err = errors.Join(err, classifySQLError(rows.Close())) }()
	var periods [2]time.Duration
	count := 0
	for rows.Next() {
		var key int
		var encoded []byte
		if err := rows.Scan(&key, &encoded); err != nil {
			return retentionPeriods{}, classifySQLError(err)
		}
		count++
		if key != count || key > len(periods) {
			return retentionPeriods{}, corrupt("retention key")
		}
		periods[key-1], err = decodeRetention(encoded)
		if err != nil {
			return retentionPeriods{}, err
		}
	}
	if err := rows.Err(); err != nil {
		return retentionPeriods{}, classifySQLError(err)
	}
	if count != len(periods) {
		return retentionPeriods{}, corrupt("missing retention period")
	}
	return retentionPeriods{receipts: periods[0], dead: periods[1]}, nil
}

// writeRetention needs no new page, because the rows keep their size.
func (s *store) writeRetention(ctx context.Context, periods retentionPeriods) error {
	receipts, dead := encodeUint64(uint64(periods.receipts)), encodeUint64(uint64(periods.dead))
	_, err := s.conn.ExecContext(ctx, updateRetentionQuery, receipts[:], dead[:])
	return err
}

func decodeRetention(encoded []byte) (time.Duration, error) {
	value, err := decodeUint64(encoded)
	if err != nil {
		return 0, err
	}
	period := time.Duration(value)
	if period != 0 && period != keepForever && period < minimumRetention {
		return 0, corrupt("retention period")
	}
	return period, nil
}
