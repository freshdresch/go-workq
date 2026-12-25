package durable

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMain resolves TMPDIR, which is below a symlink on macOS, because tests compare real paths.
func TestMain(m *testing.M) {
	directory, err := filepath.EvalSymlinks(os.TempDir())
	if err == nil {
		err = os.Setenv("TMPDIR", directory)
	}
	if err != nil {
		panic(err)
	}
	m.Run()
}

const (
	zeroMark    = "\x00\x00\x00\x00\x00\x00\x00\x00"
	missingMark = "missing"
)

func TestStartupLockWithoutDatabase(t *testing.T) {
	for mark, reason := range map[string]string{
		"": "", zeroMark: "", zeroMark + "\x00": "", creatingMark: "",
		createdMark: "restore a backup", "damaged": "copy queue.sqlite3",
	} {
		t.Run(strconv.Quote(mark), func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			files := map[string]string{"LOCK": mark}
			writeFiles(t, directory, files)
			_, err := Inspect(t.Context(), directory, nil)
			assert.ErrorIs(t, err, ErrStorage)
			assert.ErrorContains(t, err, cmp.Or(reason, "call Open to finish it"))
			assert.Equal(t, files, readFiles(t, directory))
			opened, err := startStore(t.Context(), directory, testConfig(t))
			if reason == "" {
				require.NoError(t, err)
				require.NoError(t, opened.close())
				return
			}
			assert.ErrorIs(t, err, ErrStorage)
			assert.ErrorContains(t, err, reason)
			assert.Equal(t, files, readFiles(t, directory))
		})
	}
}

func readFiles(t *testing.T, directory string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	files := make(map[string]string)
	for _, entry := range entries {
		contents, err := os.ReadFile(filepath.Join(directory, entry.Name()))
		require.NoError(t, err)
		files[entry.Name()] = string(contents)
	}
	return files
}

func writeFiles(t *testing.T, directory string, files map[string]string) {
	t.Helper()
	for name, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), []byte(contents), 0600))
	}
}

// crashImage returns the files that SIGKILL leaves of a store whose record is only in the WAL.
func crashImage(t *testing.T, mark string) (map[string]string, UUID) {
	t.Helper()
	directory := t.TempDir()
	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	seedPending(t, opened)
	files := readFiles(t, directory)
	require.NoError(t, opened.close())
	delete(files, databaseName+"-shm")
	files["LOCK"] = mark
	if mark == missingMark {
		delete(files, "LOCK")
	}
	return files, opened.metadata.uuid
}

// unfinishedFiles returns what SIGKILL leaves of a transaction on the temporary name.
func unfinishedFiles(t *testing.T) map[string]string {
	t.Helper()
	directory := t.TempDir()
	db, err := sql.Open("sqlite3", filepath.Join(directory, temporaryName))
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(t.Context(), "CREATE TABLE a(b); BEGIN; INSERT INTO a VALUES(1)")
	require.NoError(t, err)
	files := readFiles(t, directory)
	require.NoError(t, db.Close())
	require.NotEmpty(t, files[temporaryName+"-journal"])
	return files
}

func requireRestored(t *testing.T, directory string, uuid UUID) {
	t.Helper()
	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	assert.Equal(t, uuid, opened.metadata.uuid)
	assert.Equal(t, Count(1), opened.metadata.counts.PendingItems)
	files := readFiles(t, directory)
	assert.Equal(t, createdMark, files["LOCK"])
	assert.Subset(t, []string{databaseName, walName, databaseName + "-shm", "LOCK"},
		slices.Collect(maps.Keys(files)))
	require.NoError(t, opened.close())
}

func TestStartupOpensStoreInWAL(t *testing.T) {
	for _, mark := range []string{createdMark, creatingMark, "", zeroMark, missingMark} {
		t.Run(strconv.Quote(mark), func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			files, uuid := crashImage(t, mark)
			maps.Copy(files, unfinishedFiles(t))
			writeFiles(t, directory, files)
			other := testConfig(t)
			other.Policy.MaxProducers--
			_, err := startStore(t.Context(), directory, other)
			require.ErrorIs(t, err, ErrConfigMismatch)
			after := readFiles(t, directory)
			delete(after, databaseName+"-shm")
			require.Equal(t, files, after)
			requireRestored(t, directory, uuid)
		})
	}
}

func TestStartupRestoreDuringCreation(t *testing.T) {
	for _, stage := range []startupStage{startupBeforeInitialize, startupAfterInitialize} {
		t.Run(stage.String(), func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			files, uuid := crashImage(t, missingMark)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			observer := &cancelStartup{stage: stage, cancel: func() {
				writeFiles(t, directory, map[string]string{walName: files[walName]})
				cancel()
			}}
			_, err := startStoreObserved(ctx, directory, testConfig(t), observer)
			require.Error(t, err)
			require.Contains(t, readFiles(t, directory), temporaryName)
			require.NotContains(t, readFiles(t, directory), databaseName, "the restore is not complete")
			writeFiles(t, directory, files)
			requireRestored(t, directory, uuid)
		})
	}
}

func TestStartupInterruptedAfterLink(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observer := &cancelStartup{stage: startupBeforeEpoch, cancel: cancel}
	_, err := startStoreObserved(ctx, directory, testConfig(t), observer)
	require.ErrorIs(t, err, context.Canceled)
	temporary := filepath.Join(directory, temporaryName)
	require.NoError(t, os.Link(filepath.Join(directory, databaseName), temporary))

	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	assert.NoFileExists(t, temporary)
	seedPending(t, opened)
	require.NoError(t, opened.close())
	requireRestored(t, directory, opened.metadata.uuid)
}

func TestPublishDatabaseKeepsOtherStores(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	owner, err := acquireDirectory(directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, owner.close()) }()
	files := map[string]string{"LOCK": "", temporaryName: "new", databaseName: "store"}
	writeFiles(t, directory, files)
	require.ErrorIs(t, owner.publishDatabase(), os.ErrExist)
	assert.Equal(t, files, readFiles(t, directory))

	moved := directory + ".moved"
	require.NoError(t, os.Rename(directory, moved))
	require.NoError(t, os.Mkdir(directory, 0700))
	writeFiles(t, directory, files)
	require.NoError(t, os.Remove(filepath.Join(moved, databaseName)))
	require.ErrorIs(t, owner.publishDatabase(), ErrStorage)
	require.NoError(t, owner.removeUnfinished())
	assert.Equal(t, files, readFiles(t, directory))
	assert.Equal(t, map[string]string{"LOCK": ""}, readFiles(t, moved))

	require.NoError(t, owner.root.Close())
	owner.root, err = os.OpenRoot(directory)
	require.NoError(t, err)
	assert.ErrorIs(t, owner.verifyRoot(), ErrStorage)
}

func TestStartupRefusalKeepsFiles(t *testing.T) {
	finished := []string{createdMark, "", zeroMark, missingMark}
	all := append([]string{creatingMark}, finished...)
	damages := []struct {
		name   string
		marks  []string
		damage func(files map[string]string)
	}{
		{"missing database", all, func(files map[string]string) { delete(files, databaseName) }},
		{"empty database", all, func(files map[string]string) { files[databaseName] = "" }},
		{"missing WAL", finished, func(files map[string]string) { delete(files, walName) }},
		{"damaged frame", finished, func(files map[string]string) {
			files[walName] = files[walName][:60] + "damaged" + files[walName][67:]
		}},
	}
	for _, tc := range damages {
		for _, mark := range tc.marks {
			t.Run(tc.name+"/"+strconv.Quote(mark), func(t *testing.T) {
				t.Parallel()
				directory := t.TempDir()
				files, _ := crashImage(t, mark)
				maps.Copy(files, unfinishedFiles(t))
				tc.damage(files)
				writeFiles(t, directory, files)

				_, err := Inspect(t.Context(), directory, nil)
				assert.ErrorIs(t, err, ErrStorage)
				if mark == missingMark {
					assert.ErrorContains(t, err, "LOCK is missing")
				}
				// The second Open must not accept what the first one left.
				for range 2 {
					_, err = startStore(t.Context(), directory, testConfig(t))
					assert.ErrorIs(t, err, ErrStorage)
				}
				after := readFiles(t, directory)
				delete(after, databaseName+"-shm")
				if after[walName] == "" {
					delete(after, walName) // SQLite creates an empty WAL when it finds none.
				}
				assert.Equal(t, files, after)
			})
		}
	}
}

func TestStartupConcurrentCreation(t *testing.T) {
	t.Parallel()
	for range 25 {
		directory := filepath.Join(t.TempDir(), "queue")
		var sessions atomic.Uint64
		var opens sync.WaitGroup
		for range 4 {
			opens.Go(func() {
				opened, err := startStore(t.Context(), directory, Config{})
				if err != nil {
					assert.ErrorIs(t, err, ErrInUse)
					return
				}
				sessions.Add(1)
				assert.NoError(t, opened.close())
			})
		}
		opens.Wait()
		opened, err := startStore(t.Context(), directory, Config{})
		require.NoError(t, err)
		assert.Equal(t, sessions.Load()+1, opened.metadata.epoch, "each owner must add one epoch")
		assert.Equal(t, defaultPolicy, opened.metadata.policy)
		require.NoError(t, opened.close())
	}
}

func TestRemovedLockHasNoOwner(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := acquireDirectory(directory)
	require.NoError(t, err)
	second := &directoryOwner{path: first.path}
	second.directory, err = os.Open(first.path)
	require.NoError(t, err)
	second.lock, err = os.Open(filepath.Join(first.path, "LOCK"))
	require.NoError(t, err)
	defer func() { assert.NoError(t, second.close()) }()

	require.ErrorIs(t, second.lockExclusive(), ErrInUse)
	require.NoError(t, first.removeCreatedLock())
	require.NoError(t, first.close())
	assert.ErrorIs(t, second.lockExclusive(), ErrInUse, "the next Open creates and locks a new LOCK")
}

func TestStartupCreateReopenAndPolicy(t *testing.T) {
	for _, durability := range []Durability{Synchronized, ProcessCrash} {
		t.Run(durability.String(), func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			config := testConfig(t)
			config.Durability = durability
			first, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, uint64(1), first.metadata.epoch)
			uuid := first.metadata.uuid
			settings, err := first.storage.readSettings(t.Context())
			require.NoError(t, err)
			expected := int64(2)
			if durability == ProcessCrash {
				expected = 1
			}
			assert.Equal(t, expected, settings.Synchronous)
			require.NoError(t, first.close())
			_, err = os.Stat(filepath.Join(directory, walName))
			require.ErrorIs(t, err, os.ErrNotExist)
			second, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, uuid, second.metadata.uuid)
			assert.Equal(t, uint64(2), second.metadata.epoch)
			wal, err := os.Stat(filepath.Join(directory, walName))
			require.NoError(t, err)
			assert.Positive(t, wal.Size())
			require.NoError(t, second.close())
			other := config
			other.Durability = Durability(1 - byte(durability))
			refused, err := startStore(t.Context(), directory, other)
			assert.Nil(t, refused)
			assert.ErrorIs(t, err, ErrConfigMismatch)
			reopened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, uint64(3), reopened.metadata.epoch)
			require.NoError(t, reopened.close())
		})
	}
}

func TestStartupOwnershipAndCanonicalAlias(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	directory := filepath.Join(parent, "queue")
	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	alias := filepath.Join(parent, "alias")
	require.NoError(t, os.Symlink(directory, alias))
	duplicate, err := startStore(t.Context(), alias, testConfig(t))
	assert.Nil(t, duplicate)
	assert.ErrorIs(t, err, ErrInUse)
	require.NoError(t, opened.close())
	reopened, err := startStore(t.Context(), alias, testConfig(t))
	require.NoError(t, err)
	assert.Equal(t, directory, reopened.owner.path)
	require.NoError(t, reopened.close())
}

func TestStartupChildExclusion(t *testing.T) {
	if directory := os.Getenv("DURABLE_LOCK_CHILD"); directory != "" {
		opened, err := startStore(t.Context(), directory, testConfig(t))
		assert.Nil(t, opened)
		require.ErrorIs(t, err, ErrInUse)
		return
	}
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	executable, err := os.Executable()
	require.NoError(t, err)
	command := exec.CommandContext(t.Context(), executable, "-test.run=^TestStartupChildExclusion$")
	command.Env = append(os.Environ(), "DURABLE_LOCK_CHILD="+directory)
	output, err := command.CombinedOutput()
	assert.NoError(t, err, "%s", output)
	require.NoError(t, opened.close())
	reopened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, reopened.close())
}

type cancelStartup struct {
	stage  startupStage
	cancel context.CancelFunc
}

func (c *cancelStartup) Observe(stage startupStage) {
	if stage == c.stage {
		c.cancel()
	}
}

func TestStartupCancellationAtEpochBoundary(t *testing.T) {
	for _, stage := range []startupStage{startupBeforeEpoch, startupAfterEpoch} {
		t.Run(stage.String(), func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			config := testConfig(t)
			initial, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			require.NoError(t, initial.close())
			require.NoError(t, os.Remove(filepath.Join(directory, "LOCK")), "a backup does not need it")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			observer := &cancelStartup{stage: stage, cancel: cancel}
			refused, err := startStoreObserved(ctx, directory, config, observer)
			assert.Nil(t, refused)
			require.ErrorIs(t, err, context.Canceled)
			mark := ""
			if stage == startupAfterEpoch {
				mark = createdMark
			}
			assert.Equal(t, mark, readFiles(t, directory)["LOCK"], "only a written mark must stay")
			recovered, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			expected := uint64(2)
			if stage == startupAfterEpoch {
				expected = 3
			}
			assert.Equal(t, expected, recovered.metadata.epoch)
			require.NoError(t, recovered.close())
		})
	}
}

func TestStartupFinishesCanceledCreation(t *testing.T) {
	for stage := startupBeforeEpoch; stage <= startupDuringEpoch; stage++ {
		t.Run(stage.String(), func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			observer := &cancelStartup{stage: stage, cancel: cancel}
			refused, err := startStoreObserved(ctx, directory, testConfig(t), observer)
			assert.Nil(t, refused)
			require.ErrorIs(t, err, context.Canceled)
			policy := testPolicy()
			if _, linked := readFiles(t, directory)[databaseName]; !linked {
				policy = defaultPolicy
			}
			opened, err := startStore(t.Context(), directory, Config{})
			require.NoError(t, err)
			assert.Equal(t, policy, opened.metadata.policy)
			require.NoError(t, opened.close())
		})
	}
}

func TestStartupCorruptionAndUnsupportedSchema(t *testing.T) {
	tests := []struct {
		name     string
		mutate   string
		args     []any
		expected error
	}{
		{name: "count", mutate: "UPDATE meta SET value=? WHERE key=10",
			args: []any{[]byte{0, 0, 0, 0, 0, 0, 0, 1}}, expected: ErrStorage},
		{name: "schema-version", mutate: "UPDATE meta SET value=? WHERE key=1",
			args: []any{[]byte{0, 0, 0, 0, 0, 0, 0, 2}}, expected: ErrUnsupported},
		{name: "metadata-length", mutate: "UPDATE meta SET value=x'00' WHERE key=8",
			expected: ErrStorage},
		{name: "extra-table", mutate: "CREATE TABLE extra(value BLOB)", expected: ErrUnsupported},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			config := testConfig(t)
			opened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			_, err = opened.storage.conn.ExecContext(t.Context(), "PRAGMA ignore_check_constraints=ON")
			require.NoError(t, err)
			_, err = opened.storage.conn.ExecContext(t.Context(), test.mutate, test.args...)
			require.NoError(t, err)
			require.NoError(t, opened.close())
			refused, err := startStore(t.Context(), directory, config)
			assert.Nil(t, refused)
			assert.ErrorIs(t, err, test.expected)
			owner, err := acquireDirectory(directory)
			require.NoError(t, err)
			require.NoError(t, owner.close())
		})
	}
}

func TestOwnedDescriptorRejectsPathReplacement(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "original")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0600))
	file, err := os.Open(path)
	require.NoError(t, err)
	defer func() { assert.NoError(t, file.Close()) }()
	require.NoError(t, os.Rename(path, path+".retained"))
	require.NoError(t, os.WriteFile(path, []byte("new"), 0600))
	assert.ErrorIs(t, syncOwnedDescriptor(file, path), ErrStorage)
}

func seedPending(t *testing.T, opened *validatedStore) {
	t.Helper()
	id := encodeID(ID{Producer: [16]byte{0xff}, Sequence: ^uint64(0)})
	order := encodeUint64(1)
	floor := encodeUint64(0)
	payload := []byte("payload")
	digest := entryDigest("raw", payload)
	_, err := opened.storage.conn.ExecContext(t.Context(),
		"INSERT INTO producers VALUES(?,0,?,0)", id[:16], floor[:])
	require.NoError(t, err)
	_, err = opened.storage.conn.ExecContext(t.Context(),
		"INSERT INTO receipts VALUES(?,?,0,?,NULL)", id[:], digest[:], order[:])
	require.NoError(t, err)
	_, err = opened.storage.conn.ExecContext(t.Context(),
		"INSERT INTO payloads VALUES(?,?,?,?)", id[:], []byte("raw"), payload, len(payload))
	require.NoError(t, err)
	for _, key := range []int{metaLastOrder, metaPendingItems, metaReceipts, metaProducers} {
		_, err = opened.storage.conn.ExecContext(t.Context(),
			"UPDATE meta SET value=? WHERE key=?", order[:], key)
		require.NoError(t, err)
	}
	length := encodeUint64(uint64(len(payload)))
	_, err = opened.storage.conn.ExecContext(t.Context(),
		"UPDATE meta SET value=? WHERE key=?", length[:], metaPendingPayload)
	require.NoError(t, err)
}

func TestStartupValidatesPendingPayloadAndRelationships(t *testing.T) {
	tests := []struct{ name, mutation string }{
		{name: "valid"},
		{name: "digest", mutation: "UPDATE receipts SET digest=zeroblob(32)"},
		{name: "payload-length", mutation: "UPDATE payloads SET payload_length=2"},
		{name: "payload-limit", mutation: "UPDATE payloads SET payload=zeroblob(16385)"},
		{name: "missing-payload", mutation: "DELETE FROM payloads"},
		{name: "missing-producer", mutation: "DELETE FROM producers"},
		{name: "payload-type", mutation: "UPDATE payloads SET payload='payload'"},
		{name: "receipt-length", mutation: "UPDATE receipts SET id=x'00'"},
		{name: "zero-order", mutation: "UPDATE receipts SET accept_order=zeroblob(8)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := testConfig(t)
			directory := filepath.Join(t.TempDir(), "queue")
			opened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			seedPending(t, opened)
			if test.mutation != "" {
				_, err = opened.storage.conn.ExecContext(t.Context(), "PRAGMA ignore_check_constraints=ON")
				require.NoError(t, err)
				_, err = opened.storage.conn.ExecContext(t.Context(), test.mutation)
				require.NoError(t, err)
			}
			require.NoError(t, opened.close())
			recovered, err := startStore(t.Context(), directory, config)
			if test.mutation == "" {
				require.NoError(t, err)
				assert.Equal(t, Count(1), recovered.metadata.counts.PendingItems)
				assert.Equal(t, Bytes(7), recovered.metadata.counts.PendingPayload)
				assert.Equal(t, uint64(18), recovered.validation.LogicalRecords)
				require.NoError(t, recovered.close())
				return
			}
			assert.Nil(t, recovered)
			assert.ErrorIs(t, err, ErrStorage)
			owner, err := acquireDirectory(directory)
			require.NoError(t, err)
			require.NoError(t, owner.close())
		})
	}
}

func TestStartupCanceledBeforeCreation(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	opened, err := startStore(ctx, directory, testConfig(t))
	assert.Nil(t, opened)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = os.Stat(directory)
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestStartupRejectsUnexpectedArtifact(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, "unrelated"), []byte("retain"), 0600))
	opened, err := startStore(t.Context(), directory, testConfig(t))
	assert.Nil(t, opened)
	assert.ErrorIs(t, err, ErrStorage)
	contents, err := os.ReadFile(filepath.Join(directory, "unrelated"))
	require.NoError(t, err)
	assert.Equal(t, "retain", string(contents))
	require.NoError(t, os.Remove(filepath.Join(directory, "unrelated")))
	opened, err = startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err, "removing the file must be enough")
	require.NoError(t, opened.close())
	for _, name := range []string{walName, databaseName + "-shm", ".DS_Store", "extra"} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), nil, 0600))
	}
	opened, err = startStore(t.Context(), directory, testConfig(t))
	assert.Nil(t, opened)
	assert.ErrorContains(t, err, `"extra"`)
	lock := filepath.Join(directory, "LOCK")
	assert.FileExists(t, lock)

	require.NoError(t, os.Remove(filepath.Join(directory, "extra")))
	journal := filepath.Join(directory, databaseName+"-journal")
	require.NoError(t, os.WriteFile(journal, nil, 0600))
	opened, err = startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err, "an empty journal has nothing to undo")
	require.NoError(t, opened.close())
	require.NoError(t, os.WriteFile(journal, []byte("change"), 0600))
	_, err = startStore(t.Context(), directory, testConfig(t))
	assert.ErrorContains(t, err, "do not delete it")
	require.NoError(t, os.Remove(lock))
	require.NoError(t, os.Mkdir(lock, 0700))
	_, err = startStore(t.Context(), directory, testConfig(t))
	assert.ErrorContains(t, err, lock)
}

func TestStartupIgnoresFinderFile(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	finderFile := filepath.Join(directory, ".DS_Store")
	require.NoError(t, os.WriteFile(finderFile, nil, 0600))
	opened, err := startStore(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, opened.close())
	_, err = Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	require.NoError(t, os.Remove(finderFile))
	require.NoError(t, os.Mkdir(finderFile, 0700))
	_, err = Inspect(t.Context(), directory, nil)
	assert.ErrorContains(t, err, `".DS_Store"`)
}

func TestStartupSmallerDatabasePolicyMismatch(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := testConfig(t)
	opened, err := startStore(t.Context(), directory, config)
	require.NoError(t, err)
	require.NoError(t, opened.close())
	smaller := config
	smaller.Policy.DatabaseLimit = 4096
	require.NoError(t, validateConfig(smaller))
	refused, err := startStore(t.Context(), directory, smaller)
	assert.Nil(t, refused)
	assert.ErrorIs(t, err, ErrConfigMismatch)
	reopened, reopenErr := startStore(t.Context(), directory, config)
	require.NoError(t, reopenErr)
	assert.Equal(t, uint64(2), reopened.metadata.epoch)
	require.NoError(t, reopened.close())
}

func TestRecordValidationClosesEarlierRowsAfterLaterQueryError(t *testing.T) {
	t.Parallel()
	storage, _ := newTestStore(t)
	_, err := storage.conn.ExecContext(t.Context(), "DROP TABLE receipts")
	require.NoError(t, err)
	require.NotPanics(t, func() {
		metadata := storeMetadata{policy: testConfig(t).Policy}
		_, _, err := storage.validateRecordsObserved(t.Context(), metadata, nil)
		assert.Error(t, err)
	})
}

func TestOwnershipReleaseWithDuplicatedDescriptor(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	owner, err := acquireDirectory(directory)
	require.NoError(t, err)
	duplicate, err := syscall.Dup(int(owner.lock.Fd()))
	require.NoError(t, err)
	defer func() { assert.NoError(t, syscall.Close(duplicate)) }()
	require.NoError(t, owner.close())
	replacement, err := acquireDirectory(directory)
	require.NoError(t, err)
	require.NoError(t, replacement.close())
}

func TestStartupClassifiesMissingParent(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "absent", "queue")
	opened, err := startStore(t.Context(), directory, testConfig(t))
	assert.Nil(t, opened)
	assert.ErrorIs(t, err, os.ErrNotExist)
	assert.ErrorIs(t, err, ErrStorage)
}

func TestStartupClassifiesInitializationFull(t *testing.T) {
	t.Parallel()
	config := testConfig(t)
	config.Policy.DatabaseLimit = 4096
	directory := filepath.Join(t.TempDir(), "queue")
	opened, err := startStore(t.Context(), directory, config)
	assert.Nil(t, opened)
	assert.ErrorIs(t, err, ErrStorage)
	var sqliteErr sqlite3.Error
	require.ErrorAs(t, err, &sqliteErr)
	assert.Equal(t, sqlite3.ErrFull, sqliteErr.Code)
	owner, err := acquireDirectory(directory)
	require.NoError(t, err)
	require.NoError(t, owner.close())
}

type observeStartup func(startupStage)

func (observe observeStartup) Observe(stage startupStage) { observe(stage) }

func TestStartupCanceledCreationReopenSynchronizesParent(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := testConfig(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	refused, err := startStoreObserved(ctx, directory, config, &cancelStartup{
		stage: startupBeforeEpoch, cancel: cancel,
	})
	assert.Nil(t, refused)
	require.ErrorIs(t, err, context.Canceled)
	parentSynced := false
	observer := observeStartup(func(stage startupStage) {
		if stage == startupAfterParentSync {
			parentSynced = true
		}
	})
	opened, err := startStoreObserved(t.Context(), directory, config, observer)
	require.NoError(t, err)
	assert.True(t, parentSynced, "successful reopen must synchronize the queue's parent entry")
	assert.Equal(t, uint64(1), opened.metadata.epoch)
	require.NoError(t, opened.close())
}

func TestStartupConcurrentCreatorSynchronizesParent(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := testConfig(t)
	created := make(chan struct{})
	resume := make(chan struct{})
	result := make(chan error, 1)
	observer := observeStartup(func(stage startupStage) {
		if stage == startupDirectoryReady {
			close(created)
			<-resume
		}
	})
	go func() {
		opened, err := startStoreObserved(t.Context(), directory, config, observer)
		if opened != nil {
			err = errors.Join(err, opened.close())
		}
		result <- err
	}()
	<-created
	parentSynced := false
	winnerObserver := observeStartup(func(stage startupStage) {
		if stage == startupAfterParentSync {
			parentSynced = true
		}
	})
	winner, err := startStoreObserved(t.Context(), directory, config, winnerObserver)
	close(resume)
	loserErr := <-result
	require.NoError(t, err)
	assert.ErrorIs(t, loserErr, ErrInUse)
	assert.True(t, parentSynced, "the flock winner must synchronize the creator's parent entry")
	assert.Equal(t, uint64(1), winner.metadata.epoch)
	require.NoError(t, winner.close())
	reopened, err := startStore(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), reopened.metadata.epoch)
	require.NoError(t, reopened.close())
}

func TestStartupExistingParentDescriptorFailure(t *testing.T) {
	for _, invalid := range []string{"wrong", "closed"} {
		t.Run(invalid, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			config := testConfig(t)
			initial, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			require.NoError(t, initial.close())
			opened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			parent := opened.owner.parent
			badParent, err := os.Open(t.TempDir())
			require.NoError(t, err)
			if invalid == "closed" {
				require.NoError(t, badParent.Close())
			} else {
				defer func() { assert.NoError(t, badParent.Close()) }()
			}
			opened.owner.parent = badParent
			err = opened.synchronizeCreation(nil)
			opened.owner.parent = parent
			if invalid == "closed" {
				assert.ErrorIs(t, err, os.ErrClosed)
			} else {
				assert.ErrorIs(t, err, ErrStorage)
			}
			require.NoError(t, opened.close())
		})
	}
}

func TestStartupStoredFormatErrorCategories(t *testing.T) {
	for _, unknown := range []bool{true, false} {
		name := "supported-malformed-limits"
		if unknown {
			name = "unknown-format"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			config := testConfig(t)
			opened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			key := metaPolicy
			policy := encodePolicy(config.Policy)
			value := make([]byte, len(policy))
			if unknown {
				key = metaFormat
				value = []byte("sqlite-wal-v2")
			}
			_, err = opened.storage.conn.ExecContext(t.Context(),
				"UPDATE meta SET value=? WHERE key=?", value, key)
			require.NoError(t, err)
			require.NoError(t, opened.close())
			refused, err := startStore(t.Context(), directory, config)
			assert.Nil(t, refused)
			if unknown {
				assert.ErrorIs(t, err, ErrUnsupported)
				assert.NotErrorIs(t, err, ErrStorage)
				assert.NotErrorIs(t, err, ErrInvalidInput)
			} else {
				assert.ErrorIs(t, err, ErrStorage)
				assert.NotErrorIs(t, err, ErrUnsupported)
				assert.NotErrorIs(t, err, ErrInvalidInput)
			}
			owner, err := acquireDirectory(directory)
			require.NoError(t, err)
			storage, err := connectStore(t.Context(),
				filepath.Join(directory, databaseName), config, false)
			require.NoError(t, err)
			if unknown {
				value = []byte(config.Policy.Format)
			} else {
				value = policy[:]
			}
			_, err = storage.conn.ExecContext(t.Context(),
				"UPDATE meta SET value=? WHERE key=?", value, key)
			require.NoError(t, err)
			require.NoError(t, storage.close())
			require.NoError(t, owner.close())
			reopened, err := startStore(t.Context(), directory, config)
			require.NoError(t, err)
			assert.Equal(t, uint64(2), reopened.metadata.epoch, "refusal must not advance epoch")
			require.NoError(t, reopened.close())
		})
	}
}

func TestDirectoryInputLimitRejectsBeforeArtifacts(t *testing.T) {
	for _, operation := range []string{"Open", "Inspect", "Maintain", "ChangeDurability"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			parent := t.TempDir()
			directory := parent + "/" + strings.Repeat("./", 2<<20) + "queue"
			var err error
			switch operation {
			case "Open":
				var queue *Queue
				queue, err = Open(t.Context(), directory, testConfig(t))
				if queue != nil {
					require.NoError(t, queue.Close(t.Context()))
				}
			case "Inspect":
				_, err = Inspect(t.Context(), directory, nil)
			case "Maintain":
				_, err = Maintain(t.Context(), directory)
			case "ChangeDurability":
				_, err = ChangeDurability(t.Context(), directory, Synchronized, ProcessCrash)
			}
			assert.ErrorIs(t, err, ErrInvalidInput)
			entries, readErr := os.ReadDir(parent)
			require.NoError(t, readErr)
			assert.Empty(t, entries)
		})
	}
}

func TestDirectoryInputLimitBoundary(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	directory := parent + strings.Repeat("/", 4095-len(parent)-len("queue")) + "queue"
	require.Len(t, directory, 4095)
	queue, err := Open(t.Context(), directory+"/", testConfig(t))
	if queue != nil {
		require.NoError(t, queue.Close(t.Context()))
	}
	assert.ErrorIs(t, err, ErrInvalidInput)
	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	assert.Empty(t, entries)
	queue, err = Open(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	cwd, err := os.Getwd()
	require.NoError(t, err)
	relative, err := filepath.Rel(cwd, filepath.Join(parent, "queue"))
	require.NoError(t, err)
	queue, err = Open(t.Context(), relative, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
}

func TestDirectoryAbsoluteLimit(t *testing.T) {
	t.Parallel()
	directory := strings.Repeat("a/", 2047) + "a"
	require.Len(t, directory, 4095)
	owner, err := acquireDirectory(directory)
	if owner != nil {
		require.NoError(t, owner.close())
	}
	assert.Nil(t, owner)
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestDirectoryCanonicalLimit(t *testing.T) {
	t.Parallel()
	parent := filepath.Join(t.TempDir(), strings.Repeat("p", 240))
	require.NoError(t, os.Mkdir(parent, 0700))
	directory := parent + "/" + strings.Repeat("q", 490-len(parent)-1)
	queue, err := Open(t.Context(), directory, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	longer := directory + "q"
	_, err = Open(t.Context(), longer, testConfig(t))
	assert.ErrorIs(t, err, ErrInvalidInput)
	assert.NoDirExists(t, longer)
	require.NoError(t, os.Symlink(directory, longer))
	_, err = Inspect(t.Context(), longer, nil)
	assert.NoError(t, err, "only the resolved form has the shorter limit")
	name := strings.Repeat("c", 300)
	for _, path := range []string{parent + name + "/queue", filepath.Join(t.TempDir(), name)} {
		_, err = Open(t.Context(), path, testConfig(t))
		assert.ErrorIs(t, err, ErrInvalidInput)
		_, err = Inspect(t.Context(), path, nil)
		assert.ErrorIs(t, err, ErrInvalidInput)
	}
}
