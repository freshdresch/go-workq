//go:build (linux || darwin) && (amd64 || arm64) && cgo

package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/outbox"
)

const outboxBatchLimit = 4

type outboxIntent struct {
	entry  durable.Entry
	key    []byte
	amount int64
}

func openOutbox(t *testing.T, path string) *sql.DB {
	t.Helper()
	uri := url.URL{Scheme: "file", Path: path}
	query := url.Values{
		"_journal_mode": {"WAL"}, "_synchronous": {"FULL"},
		"_busy_timeout": {"5000"}, "_txlock": {"immediate"},
	}
	uri.RawQuery = query.Encode()
	database, err := sql.Open("sqlite3", uri.String())
	require.NoError(t, err)
	database.SetMaxOpenConns(1)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	var mode string
	var synchronous, timeout int
	require.NoError(t, database.QueryRow("PRAGMA journal_mode").Scan(&mode))
	require.NoError(t, database.QueryRow("PRAGMA synchronous").Scan(&synchronous))
	require.NoError(t, database.QueryRow("PRAGMA busy_timeout").Scan(&timeout))
	assert.Equal(t, "wal", mode)
	assert.Equal(t, 2, synchronous)
	assert.Equal(t, 5000, timeout)
	_, err = database.Exec(`
 CREATE TABLE IF NOT EXISTS source_changes(sequence BLOB PRIMARY KEY, amount INTEGER);
 CREATE TABLE IF NOT EXISTS outbox(
  sequence BLOB PRIMARY KEY, key BLOB NOT NULL, producer BLOB NOT NULL,
  codec TEXT NOT NULL, payload BLOB NOT NULL,
  settled INTEGER NOT NULL DEFAULT 0 CHECK(settled IN (0,1)), refused TEXT
 );`)
	require.NoError(t, err)
	return database
}

func newOutboxIntent(t *testing.T, sequence uint64) outboxIntent {
	t.Helper()
	entry := sourceEntries()[0]
	entry.ID.Sequence = sequence
	key, err := effectRequest(durable.Delivery{
		ID: entry.ID, Codec: entry.Codec, Payload: entry.Payload,
	}).Key.Encode()
	require.NoError(t, err)
	return outboxIntent{entry: entry, key: []byte(key), amount: 3}
}

func outboxSequence(sequence uint64) []byte {
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint64(encoded, sequence)
	return encoded
}

// The gate runs inside the transaction so a killed process leaves neither source row.
func commitOutboxIntent(
	ctx context.Context,
	database *sql.DB,
	intent outboxIntent,
	beforeCommit func(),
) (err error) {
	transaction, err := database.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return err
	}
	defer func() {
		rollbackErr := transaction.Rollback()
		if !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
	}()
	sequence := outboxSequence(intent.entry.ID.Sequence)
	_, err = transaction.ExecContext(ctx,
		"INSERT INTO source_changes(sequence, amount) VALUES (?, ?)", sequence, intent.amount)
	if err != nil {
		return err
	}
	_, err = transaction.ExecContext(ctx, `
 INSERT INTO outbox(sequence, key, producer, codec, payload) VALUES (?, ?, ?, ?, ?)`,
		sequence, intent.key, intent.entry.ID.Producer[:], intent.entry.Codec, intent.entry.Payload)
	if err != nil {
		return err
	}
	if beforeCommit != nil {
		beforeCommit()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return transaction.Commit()
}

// outboxSource is the outbox.Source over the table. Its hooks can be nil.
type outboxSource struct {
	database *sql.DB
	// onStage runs before and after the transaction of Settle, and before its commit.
	onStage func(stage string)
	// onEmpty runs when no row is left.
	onEmpty func()
}

func (s outboxSource) Unsettled(
	ctx context.Context,
	limit int,
) (entries []durable.Entry, err error) {
	rows, err := s.database.QueryContext(ctx, `
 SELECT sequence, producer, codec, payload FROM outbox
 WHERE settled = 0 ORDER BY sequence LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var entry durable.Entry
		var sequence, producer []byte
		if err := rows.Scan(&sequence, &producer, &entry.Codec, &entry.Payload); err != nil {
			return nil, err
		}
		if len(sequence) != 8 || len(producer) != 16 {
			return nil, errors.New("invalid persisted outbox identity")
		}
		entry.ID.Sequence = binary.BigEndian.Uint64(sequence)
		copy(entry.ID.Producer[:], producer)
		entries = append(entries, entry)
	}
	if len(entries) == 0 && s.onEmpty != nil {
		s.onEmpty()
	}
	return entries, rows.Err()
}

func (s outboxSource) Settle(ctx context.Context, results []outbox.Result) (err error) {
	s.reach("queue-accepted")
	transaction, err := s.database.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		rollbackErr := transaction.Rollback()
		if !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
	}()
	for _, result := range results {
		var refused sql.NullString
		if result.Refused != nil {
			refused = sql.NullString{String: result.Refused.Error(), Valid: true}
		}
		_, err := transaction.ExecContext(ctx, `
 UPDATE outbox SET settled = 1, refused = ? WHERE producer = ? AND sequence = ? AND settled = 0`,
			refused, result.ID.Producer[:], outboxSequence(result.ID.Sequence))
		if err != nil {
			return err
		}
	}
	s.reach("before-marker-commit")
	if err := transaction.Commit(); err != nil {
		return err
	}
	s.reach("after-marker-commit")
	return nil
}

func (s outboxSource) reach(stage string) {
	if s.onStage != nil {
		s.onStage(stage)
	}
}

func openOutboxQueue(t *testing.T, directory string) *durable.Queue {
	t.Helper()
	config := exampleConfig()
	config.Policy.Format = durable.FormatV2
	queue, err := durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close(context.Background())) })
	return queue
}

// relayOutbox runs a relay until the table has no unsettled row.
func relayOutbox(t *testing.T, database *sql.DB, queue *durable.Queue) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, runOutbox(ctx, t, queue, outboxSource{database: database, onEmpty: cancel}))
}

func runOutbox(
	ctx context.Context,
	t *testing.T,
	queue *durable.Queue,
	source outbox.Source,
) error {
	return outbox.Run(ctx, queue, outbox.Config{
		Source: source, BatchItems: outboxBatchLimit,
		OnProblem: func(_ context.Context, problem outbox.Problem) {
			t.Errorf("outbox problem %s of row %d: %v", problem.Kind, problem.ID.Sequence, problem.Err)
		},
	})
}

// This oracle uses an independent connection and includes settled rows, which remain retained.
func assertOutboxRows(t *testing.T, path string, settled int, expected ...outboxIntent) {
	t.Helper()
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	database, err := sql.Open("sqlite3", uri.String())
	require.NoError(t, err)
	defer func() { assert.NoError(t, database.Close()) }()
	var changes, outboxRows int
	require.NoError(t, database.QueryRow("SELECT count(*) FROM source_changes").Scan(&changes))
	require.NoError(t, database.QueryRow("SELECT count(*) FROM outbox").Scan(&outboxRows))
	assert.Equal(t, len(expected), changes)
	assert.Equal(t, len(expected), outboxRows)
	for _, intent := range expected {
		var key, producer, payload []byte
		var codec string
		var amount int64
		var marked int
		err := database.QueryRow(`
 SELECT s.amount, o.key, o.producer, o.codec, o.payload, o.settled
 FROM source_changes s JOIN outbox o USING(sequence) WHERE sequence = ?`,
			outboxSequence(intent.entry.ID.Sequence)).Scan(&amount, &key, &producer,
			&codec, &payload, &marked)
		require.NoError(t, err)
		assert.Equal(t, intent.amount, amount)
		assert.Equal(t, intent.key, key)
		assert.Equal(t, intent.entry.ID.Producer[:], producer)
		assert.Equal(t, intent.entry.Codec, codec)
		assert.Equal(t, intent.entry.Payload, payload)
		assert.Equal(t, settled, marked)
	}
}

func finishOutbox(
	t *testing.T,
	queue *durable.Queue,
	destination string,
	intents ...outboxIntent,
) {
	t.Helper()
	store := openRecoveryStore(t, destination)
	var receipts []expectedReceipt
	quantity := int64(10)
	expected := make(map[durable.ID]outboxIntent, len(intents))
	for _, intent := range intents {
		expected[intent.entry.ID] = intent
	}
	for range len(intents) {
		delivery := receiveRecoveryEntry(t, queue)
		intent, exists := expected[delivery.ID]
		require.True(t, exists, "unexpected delivery ID: %v", delivery.ID)
		delete(expected, delivery.ID)
		assert.Equal(t, intent.entry.Codec, delivery.Codec)
		assert.Equal(t, intent.entry.Payload, delivery.Payload)
		request := effectRequest(delivery)
		encodedKey, err := request.Key.Encode()
		require.NoError(t, err)
		assert.Equal(t, intent.key, []byte(encodedKey))
		_, err = store.Apply(t.Context(), request)
		require.NoError(t, err)
		require.NoError(t, acknowledge(t.Context(), queue, delivery))
		quantity += 3
		receipts = append(receipts, expectedReceipt{request: request, quantity: quantity})
		assertQueueStatus(t, queue, delivery.ID, durable.StatusAcknowledged)
	}
	assertRecoveryDestination(t, destination, quantity, receipts...)
}

func TestOutboxFindsLowerLateSequence(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	path := filepath.Join(root, "source.sqlite")
	database := openOutbox(t, path)
	queue := openOutboxQueue(t, filepath.Join(root, "queue"))
	// Allocation precedes the higher IDs, but its SQLite write transaction starts later.
	lower := newOutboxIntent(t, 1)
	intents := []outboxIntent{newOutboxIntent(t, ^uint64(0))}
	for sequence := uint64(2); sequence <= outboxBatchLimit+1; sequence++ {
		intents = append(intents, newOutboxIntent(t, sequence))
	}
	for _, intent := range intents {
		require.NoError(t, commitOutboxIntent(t.Context(), database, intent, nil))
	}
	relayOutbox(t, database, queue)
	assertOutboxRows(t, path, 1, intents...)

	require.NoError(t, commitOutboxIntent(t.Context(), database, lower, nil))
	relayOutbox(t, database, queue)
	intents = append(intents, lower)
	assertOutboxRows(t, path, 1, intents...)
	finishOutbox(t, queue, filepath.Join(root, "inventory.sqlite"), intents...)
}

func TestOutboxCrashRecovery(t *testing.T) {
	for _, stage := range []string{
		"before-source-commit", "after-source-commit", "queue-accepted", "job-finished",
		"before-marker-commit", "after-marker-commit",
	} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			path := filepath.Join(root, "source.sqlite")
			directory := filepath.Join(root, "queue")
			database := openOutbox(t, path)
			queue := openOutboxQueue(t, directory)
			require.NoError(t, database.Close())
			require.NoError(t, queue.Close(t.Context()))
			destination := filepath.Join(root, "inventory.sqlite")
			store := openRecoveryStore(t, destination)
			require.NoError(t, store.Close())
			killOutboxChild(t, root, stage)
			database = openOutbox(t, path)
			queue = openOutboxQueue(t, directory)
			intent := newOutboxIntent(t, 1)
			if stage == "job-finished" {
				assertOutboxRows(t, path, 0, intent)
				relayOutbox(t, database, queue)
				assertOutboxRows(t, path, 1, intent)
				assertQueueStatus(t, queue, intent.entry.ID, durable.StatusAcknowledged)
				assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems, "the job does not run again")
				return
			}
			assertRecoveryDestination(t, destination, 10)
			if stage == "before-source-commit" {
				assertOutboxRows(t, path, 0)
				assertQueueStatus(t, queue, intent.entry.ID, durable.StatusAbsent)
				relayOutbox(t, database, queue)
				assertQueueStatus(t, queue, intent.entry.ID, durable.StatusAbsent)
				return
			}
			marked := 0
			if stage == "after-marker-commit" {
				marked = 1
			}
			assertOutboxRows(t, path, marked, intent)
			status := durable.StatusPending
			if stage == "after-source-commit" {
				status = durable.StatusAbsent
			}
			assertQueueStatus(t, queue, intent.entry.ID, status)
			relayOutbox(t, database, queue)
			assertOutboxRows(t, path, 1, intent)
			finishOutbox(t, queue, destination, intent)
			assertOutboxRows(t, path, 1, intent)
		})
	}
}

func TestOutboxCrashChild(t *testing.T) {
	stage := os.Getenv("OUTBOX_CRASH_STAGE")
	if stage == "" {
		return
	}
	root := os.Getenv("OUTBOX_CRASH_ROOT")
	stagePipe := os.NewFile(3, "outbox-stage")
	releasePipe := os.NewFile(4, "outbox-release")
	require.NotNil(t, stagePipe)
	require.NotNil(t, releasePipe)
	t.Cleanup(func() {
		assert.NoError(t, stagePipe.Close())
		assert.NoError(t, releasePipe.Close())
	})
	stop := func(current string) {
		if current != stage {
			return
		}
		_, err := fmt.Fprintln(stagePipe, current)
		require.NoError(t, err)
		var release [1]byte
		_, err = io.ReadFull(releasePipe, release[:])
		require.NoError(t, err)
		t.Fatal("parent released crash point instead of killing child")
	}
	database := openOutbox(t, filepath.Join(root, "source.sqlite"))
	queue := openOutboxQueue(t, filepath.Join(root, "queue"))
	intent := newOutboxIntent(t, 1)
	require.NoError(t, commitOutboxIntent(t.Context(), database, intent, func() {
		stop("before-source-commit")
	}))
	stop("after-source-commit")
	source := outboxSource{database: database, onStage: func(current string) {
		stop(current)
		if current == "queue-accepted" && stage == "job-finished" {
			finishOutbox(t, queue, filepath.Join(root, "inventory.sqlite"), intent)
			stop(stage)
		}
	}}
	require.NoError(t, runOutbox(t.Context(), t, queue, source))
	t.Fatal("child did not reach requested crash stage")
}

func killOutboxChild(t *testing.T, root, stage string) {
	t.Helper()
	stageReader, stageWriter, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = stageReader.Close() }) // Covers failed Start and earlier assertions.
	t.Cleanup(func() { _ = stageWriter.Close() })
	releaseReader, releaseWriter, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = releaseReader.Close() })
	t.Cleanup(func() { _ = releaseWriter.Close() })
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	command := exec.CommandContext(ctx, executable, "-test.run=^TestOutboxCrashChild$")
	command.Env = append(os.Environ(), "OUTBOX_CRASH_ROOT="+root, "OUTBOX_CRASH_STAGE="+stage)
	command.ExtraFiles = []*os.File{stageWriter, releaseReader}
	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output
	require.NoError(t, command.Start())
	joined := false
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	t.Cleanup(func() {
		if joined {
			return
		}
		// Kill can race with timeout or early exit. Wait still owns reaping.
		_ = command.Process.Kill()
		select {
		case err := <-done:
			var exitErr *exec.ExitError
			if err != nil && !errors.As(err, &exitErr) {
				t.Errorf("wait for outbox child: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("outbox child did not exit during cleanup")
		}
	})
	require.NoError(t, stageWriter.Close())
	require.NoError(t, releaseReader.Close())
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.NoError(t, stageReader.SetReadDeadline(deadline))
	record, err := bufio.NewReader(stageReader).ReadString('\n')
	require.NoError(t, err, "child did not report stage")
	require.Equal(t, stage+"\n", record)
	require.NoError(t, command.Process.Kill())
	select {
	case err := <-done:
		joined = true
		var exitErr *exec.ExitError
		require.True(t, errors.As(err, &exitErr), "child exit: %v\n%s", err, output.String())
		assert.False(t, exitErr.Success())
	case <-ctx.Done():
		t.Fatal("outbox child did not exit after kill")
	}
}
