package outbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

type relay struct {
	queue  *durable.Queue
	config Config
	// confirmed holds the accepted rows that Settle confirmed since the last read without an error.
	confirmed map[durable.ID]struct{}
}

// pause is what comes between two passes.
type pause uint8

const (
	noPause pause = iota
	// pauseOrWake ends early if a value arrives on Config.Wake.
	pauseOrWake
	fullPause
)

// stopped reports whether Run must end, and with which error.
func (r *relay) stopped(ctx context.Context) (bool, error) {
	if ctx.Err() != nil {
		return true, nil
	}
	// Close also stops admission, so read this first to not take a Close for a StopAdmission.
	admissionStopped := r.queue.Snapshot().AdmissionStopped
	select {
	case <-r.queue.Stopping():
		// Once Stopping is closed, Receive takes no record and returns the queue's error at once.
		_, err := r.queue.Receive(context.WithoutCancel(ctx), 1)
		return true, err
	default:
		return admissionStopped, nil
	}
}

func (r *relay) wait(ctx context.Context, length pause) {
	// The select below does not see that StopAdmission was called during the pass.
	if stopped, _ := r.stopped(ctx); stopped || length == noPause {
		return
	}
	wake := r.config.Wake
	if length == fullPause {
		wake = nil
	}
	timer := time.NewTimer(r.config.PollInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.queue.Stopping():
			return
		case <-timer.C:
			return
		case _, open := <-wake:
			if open {
				return
			}
			// A closed channel would otherwise end every wait.
			wake, r.config.Wake = nil, nil
		}
	}
}

func (r *relay) report(ctx context.Context, problem Problem) {
	ctx, cancel := outlive(ctx)
	defer cancel()
	r.config.OnProblem(ctx, problem)
}

// outlive returns the context of a call that a stop must not cut short.
func outlive(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
}

// verdict is what the relay does after a submission.
type verdict uint8

const (
	rowsAccepted verdict = iota
	relayStopped
	// rowsRefused means that nothing was stored because of at least one of the rows.
	rowsRefused
	relayFailed
)

// judge asks about a stop before it looks at err, because the cause of a canceled context or of an
// aborted queue can wrap any error.
func (r *relay) judge(ctx context.Context, decision durable.Decision, err error) verdict {
	if err == nil {
		return rowsAccepted
	}
	if stopped, _ := r.stopped(ctx); stopped {
		return relayStopped
	}
	rowError := mustWait(err) || errors.Is(err, durable.ErrConflict) ||
		errors.Is(err, durable.ErrRetired) || errors.Is(err, durable.ErrInvalidInput)
	if decision == durable.NotApplied && rowError {
		return rowsRefused
	}
	return relayFailed
}

// mustWait reports whether the queue can accept the row later, after work has finished or after a
// session with its limit has started.
func mustWait(err error) bool {
	return errors.Is(err, durable.ErrCapacity) || errors.Is(err, durable.ErrUnknownLimit)
}

// submit returns one result for each row if the queue accepted them.
func (r *relay) submit(
	ctx context.Context,
	rows []durable.Entry,
) ([]Result, verdict, error) {
	submitted, err := r.queue.SubmitBatch(ctx, rows)
	if got := r.judge(ctx, submitted.Decision, err); got != rowsAccepted {
		return nil, got, err
	}
	results := make([]Result, len(rows))
	skipped := submitted.Skipped
	for index, row := range rows {
		results[index].ID = row.ID
		// Skipped has the order of the batch.
		if len(skipped) > 0 && skipped[0].ID == row.ID {
			results[index].Skipped = &skipped[0]
			skipped = skipped[1:]
		}
	}
	return results, rowsAccepted, nil
}

// pass reads one batch, submits it, and settles it. At a stop, it returns noPause, and Run then
// finds out why.
func (r *relay) pass(ctx context.Context) (pause, error) {
	reading, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	rows, err := r.config.Source.Unsettled(reading, r.config.BatchItems)
	if err != nil {
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}
		r.report(ctx, Problem{Kind: ProblemReading, Err: err})
		return fullPause, nil
	}
	id, err := r.check(rows)
	// The next pass submits a row that is still there, or it would stop the relay for good.
	clear(r.confirmed)
	if err != nil {
		r.report(ctx, Problem{Kind: ProblemReading, ID: id, Err: err})
		return fullPause, nil
	}
	if len(rows) == 0 {
		return pauseOrWake, nil
	}

	next := pauseOrWake
	if len(rows) == r.config.BatchItems {
		next = noPause
	}
	return r.submitRows(ctx, rows, next)
}

// check returns an error for rows that a correct source does not return, with the ID of the row if
// it concerns one.
func (r *relay) check(rows []durable.Entry) (durable.ID, error) {
	if len(rows) > r.config.BatchItems {
		return durable.ID{}, fmt.Errorf(
			"source returned %d rows for a limit of %d", len(rows), r.config.BatchItems,
		)
	}
	seen := make(map[durable.ID]struct{}, len(rows))
	for _, row := range rows {
		if _, repeated := seen[row.ID]; repeated {
			return row.ID, errors.New("source returned two rows with one ID")
		}
		seen[row.ID] = struct{}{}
		if _, settled := r.confirmed[row.ID]; settled {
			return row.ID, errors.New("source returned a row again after Settle confirmed it")
		}
	}
	return durable.ID{}, nil
}

// submitRows submits rows in order and settles them. It halves a batch that the queue refuses until
// one row is left, and returns next if no row is a problem.
func (r *relay) submitRows(
	ctx context.Context,
	rows []durable.Entry,
	next pause,
) (pause, error) {
	var accepted []Result
	size := len(rows)
	for len(rows) > 0 {
		size = min(size, len(rows))
		results, got, err := r.submit(ctx, rows[:size])
		if got == rowsAccepted {
			accepted = append(accepted, results...)
			rows = rows[size:]
			continue
		}
		if got == rowsRefused && size > 1 {
			size /= 2
			continue
		}

		if got == relayFailed {
			return noPause, errors.Join(err, r.settleOnce(ctx, accepted))
		}
		// A source can fail for a refused row on purpose, which must not hold up the rows before it.
		if err := r.settle(ctx, accepted); err != nil {
			return noPause, err
		}
		accepted = nil
		// The stop can also have come during Settle, and another call would then prolong it.
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}
		row := rows[0]
		if mustWait(err) {
			// A later row could fit, but it would overtake this one, which breaks a serial key.
			r.report(ctx, Problem{Kind: ProblemNoRoom, ID: row.ID, Err: err})
			return fullPause, nil
		}
		r.report(ctx, Problem{Kind: ProblemRefused, ID: row.ID, Err: err})
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}
		if err := r.settle(ctx, []Result{{ID: row.ID, Refused: err}}); err != nil {
			return noPause, err
		}
		next = fullPause
		rows = rows[1:]
		size = len(rows)
	}
	return next, r.settle(ctx, accepted)
}

// settle repeats settleOnce until it succeeds or the relay is stopped.
func (r *relay) settle(ctx context.Context, results []Result) error {
	for {
		err := r.settleOnce(ctx, results)
		if err == nil {
			break
		}
		if stopped, _ := r.stopped(ctx); stopped {
			return err
		}
		r.wait(ctx, fullPause)
	}

	for _, result := range results {
		// The application can make a refused row unsettled again at any time.
		if result.Refused == nil {
			r.confirmed[result.ID] = struct{}{}
		}
	}
	return nil
}

func (r *relay) settleOnce(ctx context.Context, results []Result) error {
	if len(results) == 0 {
		return nil
	}
	settling, cancel := outlive(ctx)
	defer cancel()
	// The source may keep the slice it gets, and a later attempt needs this one unchanged.
	err := r.config.Source.Settle(settling, slices.Clone(results))
	if err == nil {
		return nil
	}
	r.report(ctx, Problem{Kind: ProblemSettling, Err: err})
	return fmt.Errorf("settle %d rows: %w", len(results), err)
}
