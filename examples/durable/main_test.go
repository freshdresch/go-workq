package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
)

type retryAtOnce struct{}

func (retryAtOnce) RetryDelay(durable.FailedAttempt) time.Duration { return 0 }

func openQueue(t *testing.T) (*durable.Queue, string) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "queue")
	config, err := exampleConfig()
	require.NoError(t, err)
	config.Retry.Policy = retryAtOnce{}
	queue, err := durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close(context.Background())) })
	return queue, directory
}

func TestRunGracefulAndIdenticalSourceRetry(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	getenv := func(string) string { return directory }
	var output, diagnostics bytes.Buffer
	require.NoError(t, run(t.Context(), []string{"durable"}, getenv, nil, &output, &diagnostics))
	assert.Contains(t, output.String(), "1: one\n")
	assert.Contains(t, output.String(), "3: three\n")
	output.Reset()
	require.NoError(t, run(t.Context(), []string{"durable"}, getenv, nil, &output, &diagnostics))
	assert.Equal(t, "all source records acknowledged\n", output.String())
	inspection, err := durable.Inspect(t.Context(), directory, []durable.ID{sourceEntries()[0].ID})
	require.NoError(t, err)
	assert.Equal(t, durable.Acknowledged, inspection.Statuses[0].Kind)
	assert.Zero(t, inspection.Store.Counts.PendingItems)
}

type writerFunc func(line string) error

func (f writerFunc) Write(line []byte) (int, error) { return len(line), f(string(line)) }

func TestInterruptedRunKeepsRemainingRecords(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	getenv := func(string) string { return directory }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	interrupt := writerFunc(func(string) error {
		cancel()
		return nil
	})
	args := []string{"durable"}
	require.ErrorIs(t, run(ctx, args, getenv, nil, interrupt, io.Discard), context.Canceled)
	var output bytes.Buffer
	require.NoError(t, run(t.Context(), args, getenv, nil, &output, io.Discard))
	assert.Equal(t, "2: two\n3: three\nall source records acknowledged\n", output.String())
}

func TestFailedRecordRetriesOrDies(t *testing.T) {
	t.Parallel()
	queue, directory := openQueue(t)
	attempts := make(map[string]int)
	output := writerFunc(func(line string) error {
		attempts[line]++
		// The first record fails once, and the second fails every time.
		if line == "2: two\n" || line == "1: one\n" && attempts[line] == 1 {
			return errors.New("refused")
		}
		return nil
	})
	assert.ErrorContains(t, processSource(t.Context(), queue, output), "sequence 2 died")
	assert.Equal(t, map[string]int{"1: one\n": 2, "2: two\n": 3, "3: three\n": 1}, attempts)
	require.NoError(t, queue.Close(t.Context()))

	var repeated bytes.Buffer
	getenv := func(string) string { return directory }
	runAgain := func() error {
		return run(t.Context(), []string{"durable"}, getenv, nil, &repeated, io.Discard)
	}
	assert.ErrorContains(t, runAgain(), "sequence 2 died")

	config, err := exampleConfig()
	require.NoError(t, err)
	config.Retry.DeadRetention = time.Millisecond
	queue, err = durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Eventually(t, func() bool {
		return queue.Snapshot().Outcomes.Expired == 1
	}, 10*time.Second, time.Millisecond)
	require.NoError(t, queue.Close(t.Context()))
	assert.ErrorContains(t, runAgain(), "sequence 2 is expired")
	assert.Empty(t, repeated.String(), "no claim that every record was acknowledged")
}

func TestRunRequiresDirectory(t *testing.T) {
	t.Parallel()
	err := run(
		t.Context(),
		[]string{"durable"},
		func(string) string { return "" },
		nil,
		io.Discard,
		io.Discard,
	)
	assert.Error(t, err)
}
