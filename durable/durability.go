package durable

import (
	"context"
	"errors"
	"fmt"
)

// ChangeDurability changes the stored durability while no session owns the directory.
// Another UUID returns NotApplied with ErrConfigMismatch. Otherwise, it synchronizes recovered
// state first. An already stored Next is Applied after that barrier, even if Expected differs.
// Any other mismatch returns NotApplied with ErrConfigMismatch. Cancellation before mutation is
// NotApplied. Once commit begins, it finishes safely and returns Applied or Unknown.
// Observable closure errors after commit return Unknown and require Inspect.
// Directory input and its absolute form must each fit 4095 bytes, and its resolved form 490.
// Longer paths return [ErrInvalidInput].
func ChangeDurability(
	ctx context.Context,
	directory string,
	request DurabilityRequest,
) (CommitResult, error) {
	return changeDurabilityObserved(ctx, directory, request, nil)
}

func changeDurabilityObserved(
	ctx context.Context,
	directory string,
	request DurabilityRequest,
	observer offlineObserver,
) (result CommitResult, err error) {
	result.Decision = NotApplied
	if err := checkOfflineInput(ctx, directory); err != nil {
		return result, err
	}
	if request.Expected > ProcessCrash || request.Next > ProcessCrash {
		return result, fmt.Errorf(
			"change from %v to %v: %w", request.Expected, request.Next, ErrInvalidInput,
		)
	}
	opened, err := openOffline(ctx, directory)
	if err != nil {
		return result, err
	}
	entered := false
	defer func() {
		err = errors.Join(err, closeOffline(opened, observer))
		if !entered {
			err = offlineError(ctx, err)
		} else {
			err = classifyStartupError(err)
		}
		if err != nil && result.Decision == Applied {
			result.Decision = Unknown
		}
	}()
	if err = opened.checkUUID(request.UUID); err != nil {
		return result, err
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
	if opened.metadata.durability == request.Next {
		result.Decision = Applied
		entered = true
		return result, nil
	}
	if stored := opened.metadata.durability; stored != request.Expected {
		return result, mismatch([]string{difference("Durability", stored, request.Expected)})
	}
	if err = observeOffline(observer, "before-mutation", opened); err != nil {
		return result, err
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	entered = true
	boundary := context.WithoutCancel(ctx)
	if _, err = opened.storage.conn.ExecContext(boundary, "BEGIN IMMEDIATE"); err != nil {
		return result, errors.Join(ErrStorage, err)
	}
	if _, err = opened.storage.conn.ExecContext(boundary,
		"UPDATE meta SET value=? WHERE key=?", []byte{byte(request.Next)}, metaDurability); err != nil {
		rollbackErr := opened.storage.rollbackBeforeCommit(boundary)
		if rollbackErr != nil {
			result.Decision = Unknown
		}
		return result, errors.Join(ErrStorage, err, rollbackErr)
	}
	result.Decision = Unknown
	if err = observeOffline(observer, "before-commit", opened); err != nil {
		rollbackErr := opened.storage.rollbackBeforeCommit(boundary)
		if rollbackErr == nil {
			result.Decision = NotApplied
		}
		return result, errors.Join(err, rollbackErr)
	}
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
	if metadata.durability != request.Next {
		return result, ErrStorage
	}
	if err = opened.storage.selectDurability(boundary, Synchronized); err != nil {
		return result, err
	}
	result.Decision = Applied
	return result, nil
}
