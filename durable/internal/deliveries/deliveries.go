// Package deliveries lets the package jobs recognize that Open refused durable.Config.Deliveries.
package deliveries

// Error wraps the refusal without a text of its own.
type Error struct{ Err error }

func (e *Error) Error() string { return e.Err.Error() }

func (e *Error) Unwrap() error { return e.Err }
