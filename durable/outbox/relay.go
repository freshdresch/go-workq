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
	pauseIgnoringWake
)

// stopped reports whether Run must end, and with which error.
func (r *relay) stopped(ctx context.Context) (bool, error) {
	if ctx.Err() != nil {
		return true, nil
	}
	// Close also stops admission, so read this first to not take a Close for a StopAdmission.
	admissionStopped := r.queue.Snapshot().AdmissionStopped
	if err := r.queue.Err(); err != nil {
		return true, err
	}
	return admissionStopped, nil
}

func (r *relay) wait(ctx context.Context, next pause) {
	// The select below does not see that StopAdmission was called during the pass.
	if stopped, _ := r.stopped(ctx); stopped || next == noPause {
		return
	}

	wake := r.config.Wake
	if next == pauseIgnoringWake {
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
	ctx, cancel := callContext(ctx)
	defer cancel()
	r.config.OnProblem(ctx, problem)
}

// callContext returns the context of a call to the application that a stop must not cut short.
func callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
}

// verdict says how a submission ended.
type verdict uint8

const (
	rowsAccepted verdict = iota
	relayStopped
	// batchRejected means that the queue stored nothing, because of one of the rows or because the
	// batch is too large. Smaller parts of it can be accepted.
	batchRejected
	// submissionFailed means any other error, which ends Run.
	submissionFailed
)

// verdictOn asks about a stop before it looks at err, because the cause of a canceled context or of
// an aborted queue can wrap any error.
func (r *relay) verdictOn(ctx context.Context, decision durable.Decision, err error) verdict {
	if err == nil {
		return rowsAccepted
	}
	if stopped, _ := r.stopped(ctx); stopped {
		return relayStopped
	}

	rowError := rowMustWait(err) || errors.Is(err, durable.ErrConflict) ||
		errors.Is(err, durable.ErrRetired) || errors.Is(err, durable.ErrInvalidInput)
	if decision == durable.NotApplied && rowError {
		return batchRejected
	}
	return submissionFailed
}

// rowMustWait reports whether the queue may accept the row later, after work has finished or after
// a session with its limit has started.
func rowMustWait(err error) bool {
	return errors.Is(err, durable.ErrCapacity) || errors.Is(err, durable.ErrUnknownLimit)
}

// submit returns one result for each row if the queue accepted them.
func (r *relay) submit(
	ctx context.Context,
	rows []durable.Entry,
) ([]Result, verdict, error) {
	submitted, err := r.queue.SubmitBatch(ctx, rows)
	if ended := r.verdictOn(ctx, submitted.Decision, err); ended != rowsAccepted {
		return nil, ended, err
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

// pass reads one batch, submits it, and settles it. An error ends Run. At a stop, pass returns
// noPause, and Run then finds out why.
func (r *relay) pass(ctx context.Context) (pause, error) {
	reading, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	rows, err := r.config.Source.Unsettled(reading, r.config.BatchItems)
	if err != nil {
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}
		r.report(ctx, Problem{Kind: ProblemReading, Err: err})
		return pauseIgnoringWake, nil
	}

	id, err := r.check(rows)
	// Only one pass reports a confirmed row that is still there, and the next one submits it.
	// Otherwise, the row would hold up the relay for good.
	clear(r.confirmed)
	if err != nil {
		r.report(ctx, Problem{Kind: ProblemReading, ID: id, Err: err})
		return pauseIgnoringWake, nil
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
		if _, confirmed := r.confirmed[row.ID]; confirmed {
			return row.ID, errors.New("source returned a row again after Settle confirmed it")
		}
	}
	return durable.ID{}, nil
}

// submitRows submits rows in order and settles them. It halves a batch that the queue rejects until
// one row is left. If no row is a problem, it returns pauseAfter.
func (r *relay) submitRows(
	ctx context.Context,
	rows []durable.Entry,
	pauseAfter pause,
) (pause, error) {
	var accepted []Result
	size := len(rows)
	for len(rows) > 0 {
		size = min(size, len(rows))
		results, ended, submitErr := r.submit(ctx, rows[:size])
		switch ended {
		case rowsAccepted:
			accepted = append(accepted, results...)
			rows = rows[size:]
			continue
		case relayStopped:
			return noPause, r.settle(ctx, accepted)
		case submissionFailed:
			// Run ends with this error, so a failed Settle is not repeated.
			return noPause, errors.Join(submitErr, r.settleOnce(ctx, accepted))
		case batchRejected:
			if size > 1 {
				size /= 2
				continue
			}
		}

		// The queue rejected a single row. A source can fail for a refused row on purpose, which must
		// not hold up the rows before it.
		if err := r.settle(ctx, accepted); err != nil {
			return noPause, err
		}
		accepted = nil
		// The stop can also have come during Settle, and another call would then prolong it.
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}

		row := rows[0]
		if rowMustWait(submitErr) {
			// A later row could fit, but it would overtake this one, which breaks a serial key.
			r.report(ctx, Problem{Kind: ProblemNoRoom, ID: row.ID, Err: submitErr})
			return pauseIgnoringWake, nil
		}

		r.report(ctx, Problem{Kind: ProblemRefused, ID: row.ID, Err: submitErr})
		if stopped, _ := r.stopped(ctx); stopped {
			return noPause, nil
		}
		if err := r.settle(ctx, []Result{{ID: row.ID, Refused: submitErr}}); err != nil {
			return noPause, err
		}
		// A table full of bad rows must not keep the relay busy.
		pauseAfter = pauseIgnoringWake
		rows = rows[1:]
		size = len(rows)
	}
	return pauseAfter, r.settle(ctx, accepted)
}

// settle repeats settleOnce until it succeeds or the relay is stopped, and remembers the accepted
// rows in confirmed.
func (r *relay) settle(ctx context.Context, results []Result) error {
	for {
		err := r.settleOnce(ctx, results)
		if err == nil {
			break
		}
		if stopped, _ := r.stopped(ctx); stopped {
			return err
		}
		r.wait(ctx, pauseIgnoringWake)
	}

	for _, result := range results {
		// The application can make a refused row unsettled again at any time.
		if result.Refused == nil {
			r.confirmed[result.ID] = struct{}{}
		}
	}
	return nil
}

// settleOnce also reports an error of Settle to OnProblem.
func (r *relay) settleOnce(ctx context.Context, results []Result) error {
	if len(results) == 0 {
		return nil
	}
	settling, cancel := callContext(ctx)
	defer cancel()
	// The source may keep the slice it gets, and a later attempt needs this one unchanged.
	err := r.config.Source.Settle(settling, slices.Clone(results))
	if err == nil {
		return nil
	}
	r.report(ctx, Problem{Kind: ProblemSettling, Err: err})
	return fmt.Errorf("settle %d rows: %w", len(results), err)
}
