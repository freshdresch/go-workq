package runner

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var succeeded = Result{State: ResultSucceeded}

// interruptedErr is the outcome error of an item whose handler returned PeerCanceled.
func interruptedErr(reason error) error {
	return fmt.Errorf("%w: %w", reason, context.Canceled)
}

// A handler that skips the positions it did not reach must not report them as succeeded.
func TestResultsNeverSetAbortTheRun(t *testing.T) {
	config := validConfig()
	config.Workers = 1
	config.Handler = func(_ context.Context, items []int) []Result {
		return make([]Result, len(items))
	}
	run, err := New(config)
	require.NoError(t, err)
	require.NoError(t, run.Submit(context.Background(), 1))

	err = run.Shutdown(context.Background())
	require.Error(t, err)
	assert.ErrorContains(t, err, "result 0")
	summary := run.Summary()
	assert.Zero(t, summary.Succeeded)
	assert.Equal(t, uint64(1), summary.Failed)
	assert.Equal(t, BoundaryResultValidation, summary.Failures[0].Boundary)
}

func TestResponseValidation(t *testing.T) {
	failure := errors.New("failure")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cases := []struct {
		name    string
		results []Result
		count   int
		aborted bool
		valid   bool
	}{
		{"nil", nil, 3, false, true},
		{"empty", []Result{}, 0, false, true},
		{"empty nonnil", []Result{}, 1, false, false},
		{"short", []Result{succeeded}, 2, false, false},
		{"long", []Result{succeeded, succeeded}, 1, false, false},
		{"success", []Result{succeeded}, 1, false, true},
		{"success error", []Result{{Err: failure}}, 1, false, false},
		{"failed", []Result{{State: ResultFailed, Err: failure}}, 1, false, true},
		{"failed nil", []Result{{State: ResultFailed}}, 1, true, false},
		{"unattempted", []Result{{State: ResultUnattempted}}, 1, true, true},
		{"unattempted live", []Result{{State: ResultUnattempted}}, 1, false, false},
		{
			"unattempted error", []Result{{State: ResultUnattempted, Err: failure}},
			1, true, false,
		},
		{"interrupted", []Result{PeerCanceled(ctx)}, 1, true, true},
		{"unknown", []Result{{State: ResultState(255)}}, 1, true, false},
		{
			"mixed", []Result{succeeded, {State: ResultFailed, Err: failure}, PeerCanceled(ctx)},
			3, true, true,
		},
		{"late invalid", []Result{succeeded, {State: ResultState(255)}}, 2, true, false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := validateResults(test.results, test.count, test.aborted)
			if test.valid {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
		})
	}
	results := []Result{succeeded, {Err: failure}}
	err := validateResults(results, 2, false)
	require.Error(t, err)
	assert.ErrorContains(t, err, "result 1")
	assert.ErrorIs(t, err, failure)
	assert.Equal(t, []Result{succeeded, {Err: failure}}, results)
}

func TestEnumNames(t *testing.T) {
	names := map[fmt.Stringer]string{
		FailureModeAbort:         "abort",
		FailureModeContinue:      "continue",
		FailureMode(2):           "FailureMode(2)",
		ResultUnknown:            "unknown",
		ResultInterrupted:        "interrupted",
		ResultState(5):           "ResultState(5)",
		TerminalUnknown:          "unknown",
		TerminalAbandoned:        "abandoned",
		TerminalState(4):         "TerminalState(4)",
		BoundaryUnknown:          "unknown",
		BoundaryTerminalCallback: "terminal-callback",
		FailureBoundary(6):       "FailureBoundary(6)",
	}
	for value, name := range names {
		assert.Equal(t, name, value.String())
	}
}
