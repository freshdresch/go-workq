package runner

import (
	"errors"
	"fmt"
)

// ResultState describes one position in a handler response. Undeclared values are invalid.
type ResultState uint8

const (
	// ResultUnknown is the state of a Result that the handler never set. It is invalid.
	ResultUnknown ResultState = iota
	// ResultSucceeded establishes success and requires a nil error.
	ResultSucceeded
	// ResultFailed reports an attempted operation and requires a non-nil error.
	ResultFailed
	// ResultUnattempted reports no attempt and requires a nil error and runner abort. If the abort of
	// another runner made Items skip the item, it counts as a failed attempt.
	ResultUnattempted
	// ResultInterrupted reports an attempted operation interrupted by runner abort.
	// Only PeerCanceled, Items, and WholeBatch construct a valid one.
	ResultInterrupted
)

// Result describes a handler position. A nil response slice means every position succeeded.
type Result struct {
	// State selects the validation and classification rules for this position.
	State ResultState
	// byAbort says that Items, WholeBatch, or PeerCanceled found the abort of a runner in its
	// context. If that was another runner, an interrupted or unattempted position is a failure.
	byAbort bool
	// Err must be non-nil only for ResultFailed and ResultInterrupted.
	Err error
}

// TerminalState describes final ownership disposition, not exactly-once external effects.
type TerminalState uint8

const (
	// TerminalUnknown is the zero value. The runner never reports it.
	TerminalUnknown TerminalState = iota
	// TerminalSucceeded means the handler established success, even if abort raced it.
	TerminalSucceeded
	// TerminalFailed means success was not established. Effects might already have occurred.
	TerminalFailed
	// TerminalAbandoned means work stopped before success, possibly after earlier attempts.
	TerminalAbandoned
)

// ItemOutcome is delivered once per accepted occurrence, including duplicate payload values.
type ItemOutcome struct {
	// State is the final disposition of this occurrence.
	State TerminalState
	// Attempts counts invocations containing this item, excluding positions that the abort of this
	// runner left unattempted.
	Attempts int
	// Err is nil on success and the terminal failure error on failure. On abandonment, it wraps the
	// latest ordinary error, or the abort cause when there was no ordinary error. If the abort
	// interrupted a handler, it also wraps the error of the interrupted result.
	Err error
}

func validateResults(results []Result, count int, aborted bool) error {
	if results == nil {
		return nil
	}
	if len(results) != count {
		return fmt.Errorf("runner: handler returned %d results for %d items", len(results), count)
	}
	for index, result := range results {
		if err := validateResult(result, aborted); err != nil {
			return fmt.Errorf("runner: result %d: %w", index, err)
		}
	}
	return nil
}

func validateResult(result Result, aborted bool) error {
	switch result.State {
	case ResultUnknown:
		if result.Err != nil {
			return fmt.Errorf("the handler did not set a state: %w", result.Err)
		}
		return errors.New("the handler did not set a state")
	case ResultSucceeded:
		if result.Err != nil {
			return fmt.Errorf("succeeded result has an error: %w", result.Err)
		}
	case ResultFailed:
		if result.Err == nil {
			return errors.New("failed result has no error")
		}
	case ResultUnattempted:
		if result.Err != nil {
			return fmt.Errorf("unattempted result has an error: %w", result.Err)
		}
		if !aborted && !result.byAbort {
			return errors.New("unattempted result without abort")
		}
	case ResultInterrupted:
		if !result.byAbort || result.Err == nil {
			return errors.New("interrupted result not from an adapter or PeerCanceled after an abort")
		}
	default:
		return fmt.Errorf("unknown result state: %d", result.State)
	}
	return nil
}
