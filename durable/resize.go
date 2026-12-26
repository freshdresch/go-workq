package durable

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
)

// Resize atomically changes the complete stored policy under exclusive offline
// ownership. It preserves identity, epoch, acceptance order, records, and durability.
// Stop and join workers before calling it. Resize never creates a missing store.
// It uses FULL synchronization even for a store with ProcessCrash durability.
// Migration from v1 to v2 needs temporary space for a second copy of the payloads and then of
// the receipts. If it runs out of room under Next.DatabaseLimit, Resize returns NotApplied with
// ErrStorage, not ErrCapacity. Retry with a larger DatabaseLimit.
// Downgrading v2 to v1 is unsupported.
//
// A matching UUID and an already stored Next return Applied after validation,
// synchronization, and closure. Otherwise Expected must match the full policy.
// Mismatches return NotApplied with ErrConfigMismatch. Limits that cannot contain
// current usage or physical pages return NotApplied with ErrCapacity. Lower row
// limits also require that no receipts of acknowledged, dropped, or expired records remain,
// because their original lengths are unknown. Resize never deletes history or performs implicit
// maintenance.
//
// A migration from v1 starts the default periods of 7 days, also for receipts that v1 kept until
// RetireThrough. To keep them longer, set Config.ReceiptRetention at the first Open after it.
//
// Cancellation before COMMIT rolls back without cancellation. Once COMMIT starts,
// commit, synchronization, and closure finish before return. Uncertain commit or
// rollback and postcommit failures return Unknown. Reconcile through Inspect while
// keeping the store quiescent, then retry the identical request if appropriate.
// NotApplied describes the logical policy change, not recovery or checkpoint work.
// Directory input and its absolute form must each fit 4095 bytes, and its resolved form 490.
func Resize(
	ctx context.Context,
	directory string,
	request ResizeRequest,
) (CommitResult, error) {
	return resizeObserved(ctx, directory, request, nil)
}

func resizeObserved(
	ctx context.Context,
	directory string,
	request ResizeRequest,
	observer offlineObserver,
) (result CommitResult, err error) {
	result.Decision = NotApplied
	if err := checkOfflineInput(ctx, directory); err != nil {
		return result, err
	}
	if err = validatePolicy(request.Expected); err != nil {
		return result, fmt.Errorf("ResizeRequest.Expected: %w", err)
	}
	if err = validatePolicy(request.Next); err != nil {
		return result, fmt.Errorf("ResizeRequest.Next: %w", err)
	}
	if request.Expected.Format == FormatV2 &&
		request.Next.Format == FormatV1 {
		return result, ErrUnsupported
	}
	opened, err := openOffline(ctx, directory)
	if err != nil {
		return result, err
	}
	committed := false
	defer func() {
		err = errors.Join(err, closeOffline(opened, observer))
		// Capacity refusal is an expected policy outcome, not a storage failure.
		if !errors.Is(err, ErrCapacity) && !errors.Is(err, ErrMaintenanceRequired) {
			err = classifyStartupError(err)
		}
		if !committed && ctx.Err() != nil {
			err = errors.Join(err, ctx.Err(), context.Cause(ctx))
		}
		if err != nil && result.Decision == Applied {
			result.Decision = Unknown
		}
	}()
	if opened.metadata.uuid != request.UUID {
		return result, fmt.Errorf(
			"UUID (stored %x, given %x): %w", opened.metadata.uuid, request.UUID, ErrConfigMismatch,
		)
	}
	if err = observeOffline(observer, "before-barrier", opened); err != nil {
		return result, err
	}
	if err = opened.offlineBarrier(ctx); err != nil {
		return result, err
	}
	if err = observeOffline(observer, "after-barrier", opened); err != nil {
		return result, err
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if opened.metadata.policy == request.Next {
		committed = true
		result.Decision = Applied
		return result, nil
	}
	if opened.metadata.policy != request.Expected {
		differences := policyDifferences(opened.metadata.policy, request.Expected)
		return result, mismatch(differences)
	}
	if err = opened.checkResizeUsage(ctx, request.Next); err != nil {
		return result, err
	}
	if err = opened.checkResizeSize(ctx, request.Next.DatabaseLimit); err != nil {
		return result, err
	}
	path := filepath.Join(opened.owner.path, databaseName)
	// max_page_count is connection-local and survives ROLLBACK. Every exit closes
	// this connection, and every reopen reinstalls the authoritative stored policy.
	if err = opened.storage.configurePolicy(ctx, path, request.Next); err != nil {
		return result, err
	}
	if err = observeOffline(observer, "before-mutation", opened); err != nil {
		return result, err
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if _, err = opened.storage.conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return result, classifySQLError(err)
	}
	boundary := context.WithoutCancel(ctx)
	rollback := func(cause error) (CommitResult, error) {
		rollbackErr := opened.storage.rollbackBeforeCommit(boundary)
		if rollbackErr != nil {
			result.Decision = Unknown
		}
		return result, errors.Join(cause, rollbackErr)
	}
	if request.Expected.Format != request.Next.Format {
		if err = opened.migrate(ctx, observer); err != nil {
			return rollback(err)
		}
	}
	policy := encodePolicy(request.Next)
	_, err = opened.storage.conn.ExecContext(
		ctx,
		"UPDATE meta SET value=? WHERE key=?",
		policy[:],
		metaPolicy,
	)
	if err != nil {
		return rollback(classifySQLError(err))
	}
	if err = opened.checkResizeSize(ctx, request.Next.DatabaseLimit); err != nil {
		return rollback(err)
	}
	if err = opened.storage.validateSchemaForFormat(ctx, request.Next.Format); err != nil {
		return rollback(err)
	}
	if err = observeOffline(observer, "before-commit", opened); err != nil {
		return rollback(err)
	}
	if err = ctx.Err(); err != nil {
		return rollback(err)
	}
	committed = true
	result.Decision = Unknown
	if _, err = opened.storage.conn.ExecContext(boundary, "COMMIT"); err != nil {
		return result, errors.Join(ErrStorage, err)
	}
	if err = observeOffline(observer, "after-commit", opened); err != nil {
		return result, err
	}
	metadata, err := opened.storage.readMetadata(boundary)
	if err != nil {
		return result, err
	}
	expected := opened.metadata
	expected.policy = request.Next
	// The metadata table does not hold these, so a fresh read has none.
	expected.retries, expected.delayed, expected.blocked = RetryCounts{}, 0, 0
	expected.stoppedKeys = 0
	expected.retention = retentionPeriods{}
	expected.limited = [maxStoredLimits + 1]limitCounts{}
	if metadata != expected {
		return result, ErrStorage
	}
	if err = observeOffline(observer, "before-final-barrier", opened); err != nil {
		return result, err
	}
	if err = opened.offlineBarrier(boundary); err != nil {
		return result, err
	}
	result.Decision = Applied
	return result, nil
}

func (s *validatedStore) checkResizeUsage(ctx context.Context, next Policy) error {
	counts := s.metadata.counts
	for _, usage := range []struct {
		name          string
		limit, stored uint64
	}{
		{"MaxPendingItems", uint64(next.MaxPendingItems), uint64(counts.PendingItems)},
		{"MaxPendingPayload", uint64(next.MaxPendingPayload), uint64(counts.PendingPayload)},
		{"MaxReceipts", uint64(next.MaxReceipts), uint64(counts.Receipts)},
		{"MaxProducers", uint64(next.MaxProducers), uint64(counts.Producers)},
	} {
		if usage.stored > usage.limit {
			return belowStored(usage.name, usage.limit, usage.stored)
		}
	}
	old := s.metadata.policy
	smallerRows := next.MaxPayload < old.MaxPayload || next.MaxCodec < old.MaxCodec
	if smallerRows && counts.Receipts > counts.PendingItems {
		return fmt.Errorf(
			"cannot lower MaxPayload or MaxCodec with %d receipts of finished records: %w",
			counts.Receipts-counts.PendingItems, ErrCapacity,
		)
	}
	var tooLarge bool
	err := s.storage.conn.QueryRowContext(
		ctx,
		`SELECT EXISTS(
 SELECT 1 FROM payloads WHERE payload_length>? OR length(codec)>?)`,
		uint64(next.MaxPayload),
		uint64(next.MaxCodec),
	).Scan(&tooLarge)
	if err != nil {
		return err
	}
	if tooLarge {
		return fmt.Errorf(
			"a pending record exceeds MaxPayload of %d or MaxCodec of %d: %w",
			next.MaxPayload, next.MaxCodec, ErrCapacity,
		)
	}
	return nil
}

func (s *validatedStore) checkResizeSize(ctx context.Context, limit Bytes) error {
	var pages int64
	if err := s.storage.conn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return err
	}
	if pages < 0 {
		return ErrStorage
	}
	info, err := s.main.Stat()
	if err != nil {
		return err
	}
	if info.Size() < 0 {
		return ErrStorage
	}
	if stored := max(Bytes(pages)*pageSize, Bytes(info.Size())); stored > limit {
		return belowStored("DatabaseLimit", uint64(limit), uint64(stored))
	}
	return nil
}

func belowStored(name string, limit, stored uint64) error {
	return fmt.Errorf("%s of %d is below the stored %d: %w", name, limit, stored, ErrCapacity)
}
