package worker

import (
	"errors"
	"fmt"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// ErrStopping is the cause of a handler's canceled context when a stop ended it.
var ErrStopping = errors.New("worker is stopping")

var errGoexit = errors.New("goroutine ended by runtime.Goexit")

// PanicError is the error of an attempt whose handler panicked. The queue stores its text, which
// holds the text of Value and can be sensitive. It does not unwrap Value or HandlerErr.
type PanicError struct {
	Value any
	Stack []byte
	// HandlerErr is the handler's error if one of its methods or the retry policy panicked. Its
	// Error method can panic, so the text leaves it out.
	HandlerErr error
}

// Error returns the text of Value.
func (e *PanicError) Error() string { return fmt.Sprintf("panic: %v", e.Value) }

// ResultError reports a handler that finished but whose result the queue did not confirm.
// Reconcile the record before you repeat its effect.
type ResultError struct {
	ID durable.ID
	// Decision is NotApplied if the queue refused the result. It is Unknown if the result may
	// be stored, or if the queue did not confirm a release.
	Decision durable.Decision
	// HandlerErr is nil if the handler succeeded, and a *PanicError if reporting its error panicked.
	HandlerErr error
	Err        error
}

// Error describes the record, what the handler returned, and why the result is not confirmed.
func (e *ResultError) Error() string {
	outcome := "success"
	if e.HandlerErr != nil {
		outcome = fmt.Sprintf("failure (%v)", e.HandlerErr)
	}
	return fmt.Sprintf(
		"%s of record %x/%d not confirmed (%s): %v",
		outcome, e.ID.Producer, e.ID.Sequence, e.Decision, e.Err,
	)
}

// Unwrap returns the queue's error, not the handler's.
func (e *ResultError) Unwrap() error { return e.Err }

type finalError struct{ err error }

func (e *finalError) Error() string { return e.err.Error() }
func (e *finalError) Unwrap() error { return e.err }

// Final marks err as final, so the record becomes dead even if attempts remain. It wins over
// [Snooze] and a stop. Final(nil) returns nil.
func Final(err error) error {
	if err == nil {
		return nil
	}
	return &finalError{err: err}
}

type snoozeError struct{ delay time.Duration }

func (e *snoozeError) Error() string { return fmt.Sprintf("snoozed for %v", e.delay) }

// Snooze puts the record off without counting the attempt. A negative delay counts as zero. The
// queue does not store an error that is joined with a snooze.
func Snooze(delay time.Duration) error {
	return &snoozeError{delay: max(delay, 0)}
}
