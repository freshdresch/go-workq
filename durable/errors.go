package durable

import (
	"context"
	"errors"
	"fmt"
)

// Match these errors with errors.Is, never with ==, because many calls add details to them, such as
// the limit or the ID.
var (
	// ErrInvalidInput identifies an invalid finite argument or configuration, such as a payload,
	// codec, or batch above its limit.
	ErrInvalidInput = errors.New("invalid input")
	// ErrConflict identifies a conflicting retry, a retirement over pending work, or a
	// RetryNow, Drop, or Cancel that the state of the record does not allow, such as a Drop while a
	// caller holds the record, or a RetryNow of a canceled record or of a blocked one that has not
	// failed.
	ErrConflict = errors.New("conflict")
	// ErrNotFound identifies an ID that RetryNow, Drop, or Cancel does not know, or that has no
	// pending record for LookupRecord, Explain, or ReadPayload.
	ErrNotFound = errors.New("not found")
	// ErrStaleToken identifies a token that no longer owns its attempt.
	ErrStaleToken = errors.New("stale token")
	// ErrRetired identifies work at or below a committed retirement floor.
	ErrRetired = errors.New("retired")
	// ErrCapacity identifies a command that would exceed MaxPendingItems, MaxPendingPayload,
	// MaxReceipts, or MaxProducers, new data that does not fit in the database, or a Resize whose
	// requested limits cannot hold the stored records, pages, or file. Open returns it if the store
	// has no room for another entry of Config.Limits. The text names the limit, and [Queue.Snapshot]
	// shows the counts and pages.
	//
	// Finished work gives back MaxPendingItems, MaxPendingPayload, and pages of the database, but
	// not MaxReceipts or MaxProducers. Receipts stay until [Queue.RetireThrough] or the end of
	// Config.ReceiptRetention, 7 days by default on sqlite-wal-v2. A producer goes with
	// its last receipt when that period ends, unless it has a retirement floor. RetireThrough never
	// removes one.
	ErrCapacity = errors.New("capacity")
	// ErrUnknownLimit identifies a new entry whose Entry.LimitName is not in Config.Limits. Add the
	// limit to the configuration, and submit the entry again after the next Open.
	ErrUnknownLimit = errors.New("unknown limit")
	// ErrStopped identifies a session cutoff.
	ErrStopped = errors.New("stopped")
	// ErrDrained identifies a stopped admission stream whose remaining records are all dead,
	// scheduled without a failed attempt and not due yet, held back because Config.Limits does not
	// have their limit, or blocked behind such a record.
	ErrDrained = errors.New("drained")
	// ErrStorage identifies a storage failure and preserves the underlying cause.
	ErrStorage = errors.New("storage")
	// ErrInUse identifies an already owned queue directory.
	ErrInUse = errors.New("in use")
	// ErrConfigMismatch identifies a stored policy, durability, or store UUID that
	// differs from the value the caller supplied.
	ErrConfigMismatch = errors.New("configuration mismatch")
	// ErrUnsupported identifies an unrecognized format or platform, and an operation that the format
	// of the store does not support.
	ErrUnsupported = errors.New("unsupported")
	// ErrMaintenanceRequired identifies an irreversible session pressure stop.
	ErrMaintenanceRequired = errors.New("maintenance required")
	// ErrExhausted identifies an identity counter that cannot advance without wrapping.
	ErrExhausted = errors.New("identity exhausted")
)

var errNilContext = fmt.Errorf("nil context: %w", ErrInvalidInput)

// checkOfflineInput checks what every operation on a directory needs.
func checkOfflineInput(ctx context.Context, directory string) error {
	if ctx == nil {
		return errNilContext
	}
	if directory == "" {
		return fmt.Errorf("empty directory path: %w", ErrInvalidInput)
	}
	return nil
}

// capacityError formats its text only on demand, because an overloaded caller can get it often.
type capacityError struct {
	limit string
	value uint64
	// remedy follows the limit in the text, or is empty.
	remedy string
	// kind is ErrCapacity or errPendingFull.
	kind error
}

func (e *capacityError) Error() string {
	return fmt.Sprintf("no room under %s of %d%s: %v", e.limit, e.value, e.remedy, ErrCapacity)
}

func (e *capacityError) Unwrap() error { return e.kind }

func (id ID) text() string { return id.String() }

func retired(id ID) error {
	return &RecordError{ID: id, Err: fmt.Errorf("record %s: %w", id.text(), ErrRetired)}
}

// RecordError says which entry of a batch an error is about. Find it with errors.As.
type RecordError struct {
	ID  ID
	Err error
}

// Error returns the text of Err, which names the ID.
func (e *RecordError) Error() string { return e.Err.Error() }

// Unwrap returns Err.
func (e *RecordError) Unwrap() error { return e.Err }

// MaintenanceError preserves bounded observations from an incomplete offline checkpoint.
// It matches ErrMaintenanceRequired. WALBytes requires WALValid, and checkpoint
// progress fields require Checkpoint.Valid. Duration records the attempt even when
// progress is unavailable. It does not sample main-file size or page/free counts.
type MaintenanceError struct {
	Operation  DiagnosticOperation
	Reason     MaintenanceReason
	WALValid   bool
	WALBytes   Bytes
	Checkpoint CheckpointStats
}

// Error formats only bounded scalar observations, without retaining error history.
func (e *MaintenanceError) Error() string {
	return fmt.Sprintf(
		"maintenance required: %s: %s: WAL=%d WAL-valid=%t "+
			"checkpoint-valid=%t busy=%d frames=%d completed=%d duration=%s",
		e.Operation,
		e.Reason,
		e.WALBytes,
		e.WALValid,
		e.Checkpoint.Valid,
		e.Checkpoint.Busy,
		e.Checkpoint.Frames,
		e.Checkpoint.Completed,
		e.Checkpoint.Duration,
	)
}

// Unwrap identifies maintenance pressure without implying storage failure.
func (e *MaintenanceError) Unwrap() error { return ErrMaintenanceRequired }
