//go:build (linux || darwin) && (amd64 || arm64) && cgo

package main

import (
	"context"
	"database/sql"
	"io"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
)

// blockWrites holds the write lock of the queue database, so that a call waits in its commit, until
// the returned function runs.
func blockWrites(t *testing.T, directory string) (unblock func()) {
	t.Helper()
	uri := url.URL{
		Scheme: "file", Path: filepath.Join(directory, "queue.sqlite3"), RawQuery: "_txlock=immediate",
	}
	database, err := sql.Open("sqlite3", uri.String())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	transaction, err := database.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	return func() { require.NoError(t, transaction.Rollback()) }
}

// cancelDuringWrite calls cancel once the queue has started to write a call.
func cancelDuringWrite(ctx context.Context, queue *durable.Queue, cancel context.CancelFunc) {
	for ctx.Err() == nil && queue.Snapshot().CurrentGroup.Commands == 0 {
		time.Sleep(time.Millisecond)
	}
	cancel()
}

// assertNextRunFinishes checks that a normal run applies only the changes that are missing.
func assertNextRunFinishes(t *testing.T, directory, destination string) {
	t.Helper()
	args := []string{"transactional", "-directory", directory, "-destination", destination}
	require.NoError(t, runExample(t, args, io.Discard))
	assertDestination(t, destination, 14, 3)
	assertCompleted(t, directory)
}

func TestNextRunSettlesUnknownSubmission(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	directory := filepath.Join(root, "queue")
	queue := openRecoveryQueue(t, directory)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	unblock := blockWrites(t, directory)
	go cancelDuringWrite(ctx, queue, cancel)

	err := submitSource(ctx, queue)
	unblock()
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "submit source records (unknown)")
	require.NoError(t, queue.Close(t.Context()))
	assertNextRunFinishes(t, directory, filepath.Join(root, "inventory.sqlite"))
}

func TestNextRunSettlesUnknownAck(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	directory := filepath.Join(root, "queue")
	destination := filepath.Join(root, "inventory.sqlite")
	queue := openRecoveryQueue(t, directory)
	store := openRecoveryStore(t, destination)
	require.NoError(t, submitSource(t.Context(), queue))
	ackCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var unblock func()
	afterApply := func() {
		unblock = blockWrites(t, directory)
		go cancelDuringWrite(ackCtx, queue, cancel)
	}

	counts, err := work(t.Context(), ackCtx, queue, store, io.Discard, false, afterApply)
	require.NotNil(t, unblock, "%v", err)
	unblock()
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "destination=succeeded: acknowledge (unknown)")
	assert.Equal(t, workCounts{attempts: 1, commits: 1}, counts)
	require.NoError(t, store.Close())
	require.NoError(t, queue.Close(t.Context()))
	assertNextRunFinishes(t, directory, destination)
}
