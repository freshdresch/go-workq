//go:build durable_faulttest && (linux || darwin) && (amd64 || arm64) && cgo

package durable

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable/internal/sqlitefault"
)

// inFaultChild reports whether this is the child process. In the parent, it runs t in one.
func inFaultChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv("WORKQ_DURABLE_FAULT_CHILD") == "1" {
		return true
	}
	command := exec.CommandContext(
		t.Context(),
		os.Args[0],
		"-test.run=^"+t.Name()+"$",
		"-test.v",
	)
	command.Env = append(os.Environ(), "WORKQ_DURABLE_FAULT_CHILD=1")
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
	t.Log(string(output))
	return false
}

func attachFault(t *testing.T) (string, *sqlitefault.Controller) {
	t.Helper()
	root := t.TempDir()
	_, controller, err := sqlitefault.Attach(root, sqlitefault.Limits{Events: 4096})
	require.NoError(t, err)
	faultController.Store(controller)
	t.Cleanup(func() {
		faultController.Store(nil)
		assert.NoError(t, controller.Close())
	})
	return root, controller
}

func TestFaultSynchronizedCommitUsesFullSync(t *testing.T) {
	if !inFaultChild(t) {
		return
	}
	const syncFull = 3 // SQLITE_SYNC_FULL, which SQLite turns into F_FULLFSYNC on macOS.
	root, controller := attachFault(t)
	queue, err := Open(t.Context(), root, testConfig(t))
	require.NoError(t, err)

	opened := len(controller.Events())
	result, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: 1}}})
	require.NoError(t, err)
	require.Equal(t, Applied, result.Decision)
	committed := len(controller.Events())
	require.NoError(t, queue.Close(t.Context()))

	events := controller.Events()
	assert.Equal(t, []int{syncFull}, syncFlags(events[opened:committed], "wal"))
	checkpoint := syncFlags(events[committed:], "main")
	require.NotEmpty(t, checkpoint)
	assert.NotContains(t, checkpoint, 2, "an ordinary sync")
}

// If a power loss undid the release of a record but not its start, Open would make the record dead,
// although a skip relies on it.
func TestFaultSkipProtectsTheWaitingRecord(t *testing.T) {
	if !inFaultChild(t) {
		return
	}
	root, controller := attachFault(t)
	config := retryConfig(t, 1, 0)
	queue, err := Open(t.Context(), root, config)
	require.NoError(t, err)
	require.Nil(t, submitFlagged(t, queue, flagged(0, "w")))
	held := receiveOne(t, queue)
	// This commit syncs the start, and nothing but the skip syncs the release.
	submitEntries(t, queue, Entry{ID: ID{Sequence: 2}})
	releaseHeld(t, queue, held.Token)
	require.Len(t, submitFlagged(t, queue, flagged(1, "w")), 1)

	var written, synced int64
	for _, event := range controller.Events() {
		if event.Role != "wal" || event.Phase != "after" {
			continue
		}
		switch event.Operation {
		case "native-write":
			written = max(written, event.Offset+event.Length)
		case "native-sync":
			synced = written
		}
	}
	files := readFiles(t, root)
	delete(files, "queue.sqlite3-shm")
	files["queue.sqlite3-wal"] = files["queue.sqlite3-wal"][:synced]
	require.NoError(t, queue.Close(t.Context()))
	faultController.Store(nil)
	survived := t.TempDir()
	writeFiles(t, survived, files)
	queue, err = Open(t.Context(), survived, config)
	require.NoError(t, err)
	assert.Zero(t, queue.Snapshot().Outcomes.Dead)
	receiveSequence(t, queue, 0)
	require.NoError(t, queue.Close(t.Context()))
}

func syncFlags(events []sqlitefault.Event, role string) []int {
	var flags []int
	for _, event := range events {
		synced := event.Operation == "native-sync" && event.Phase == "after"
		if synced && event.Role == role {
			flags = append(flags, event.SyncFlags)
		}
	}
	return flags
}

func TestFaultProductionSync(t *testing.T) {
	if !inFaultChild(t) {
		return
	}
	root, controller := attachFault(t)
	started, err := startStore(t.Context(), root, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, started.close())
	var main, directory, parent bool
	for _, event := range controller.Events() {
		if event.Operation != "owned-sync" || event.Phase != "after" {
			continue
		}
		assert.Zero(t, event.Result)
		assert.Equal(t, event.Expected, event.Actual)
		switch event.Role {
		case "main":
			main = true
		case "directory":
			directory = true
		case "parent":
			parent = true
		}
	}
	assert.True(t, main)
	assert.True(t, directory)
	assert.True(t, parent)
	path := filepath.Join(root, "queue.sqlite3")
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { assert.NoError(t, file.Close()) }()
	require.NoError(t, controller.Arm("owned-sync", "main", 1, "before", sqlitefault.SyncError))
	require.ErrorIs(t, syncOwnedDescriptor(file, path), sqlitefault.ErrInjected)
	events := controller.Events()
	last := events[len(events)-1]
	assert.Equal(t, "after", last.Phase)
	assert.NotZero(t, last.Result)

	other, err := os.Create(filepath.Join(root, "other"))
	require.NoError(t, err)
	defer func() { assert.NoError(t, other.Close()) }()
	before := len(events)
	require.ErrorIs(t, syncOwnedDescriptor(other, path), ErrStorage)
	assert.Len(t, controller.Events(), before, "identity refusal precedes observer and Sync")
}

func TestFaultProductionDirectorySyncError(t *testing.T) {
	for _, phase := range []string{"before", "after"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			_, controller, err := sqlitefault.Attach(root, sqlitefault.Limits{Events: 32})
			require.NoError(t, err)
			faultController.Store(controller)
			t.Cleanup(func() {
				faultController.Store(nil)
				assert.NoError(t, controller.Close())
			})
			file, err := os.Open(root)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, file.Close()) })
			require.NoError(t, controller.Arm("owned-sync", "directory", 1, phase, sqlitefault.SyncError))
			require.ErrorIs(t, syncOwnedDescriptor(file, root), sqlitefault.ErrInjected)
			events := controller.Events()
			require.Len(t, events, 2)
			assert.Equal(t, phase == "after", events[1].Performed)
			assert.Zero(t, events[1].ActualResult)
			assert.True(t, events[1].Injected)
			assert.Equal(t, events[1].Expected, events[1].Actual)
			require.NoError(t, syncOwnedDescriptor(file, root), "one-shot fault")
		})
	}
}
