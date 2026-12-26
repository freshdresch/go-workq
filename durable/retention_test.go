//go:build linux || darwin

package durable

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func periodsConfig(t *testing.T, receipts, dead time.Duration) Config {
	t.Helper()
	config := v2Config(t, Synchronized)
	config.ReceiptRetention, config.Retry.DeadRetention = receipts, dead
	return config
}

// checkPeriods checks both reports of a store that a session has just closed.
func checkPeriods(t *testing.T, queue *Queue, directory string, receipts, dead time.Duration) {
	t.Helper()
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	want := []time.Duration{receipts, dead}
	for _, info := range []StoreInfo{queue.Snapshot().Store, inspection.Store} {
		assert.Equal(t, want, []time.Duration{info.ReceiptRetention, info.DeadRetention})
	}
}

func TestLaterSessionAppliesStoredPeriods(t *testing.T) {
	for _, test := range []struct {
		name           string
		period, age    time.Duration
		stored         time.Duration
		receipt, death StatusKind
	}{
		{"default ended", 0, 8 * day, 7 * day, StatusAbsent, StatusExpired},
		{"default runs", 0, 6 * day, 7 * day, StatusAcknowledged, StatusDead},
		{"set ended", time.Hour, 2 * time.Hour, time.Hour, StatusAbsent, StatusExpired},
		{"forever", -5, 8 * day, -1, StatusAcknowledged, StatusDead},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue, directory := openTestQueue(t, periodsConfig(t, test.period, test.period))
			acknowledged, dead := ID{Producer: [16]byte{1}}, ID{Producer: [16]byte{2}}
			submitAndAck(t, queue, acknowledged)
			_, err := queue.SubmitBatch(t.Context(), []Entry{{ID: dead}})
			require.NoError(t, err)
			failOne(t, queue, FailRequest{Final: true})
			require.NoError(t, queue.Close(t.Context()))
			editStore(t, directory, fmt.Sprintf(
				"UPDATE receipts SET state_at=x'%x'", storedMillis(time.Now().Add(-test.age))))

			paused := periodsConfig(t, time.Millisecond, time.Millisecond)
			paused.PauseRetention = true
			for _, session := range []struct {
				config         Config
				receipt, death StatusKind
			}{
				{paused, StatusAcknowledged, StatusDead},
				{periodsConfig(t, 0, 0), test.receipt, test.death},
			} {
				queue, err = Open(t.Context(), directory, session.config)
				require.NoError(t, err)
				assert.Equal(t, session.config.PauseRetention, queue.Snapshot().RetentionPaused)
				passMaintenanceTurn(t, queue)
				statuses, err := queue.Lookup(t.Context(), []ID{acknowledged, dead})
				require.NoError(t, err)
				assert.Equal(t, session.receipt, statuses[0].Kind)
				assert.Equal(t, session.death, statuses[1].Kind)
				require.NoError(t, queue.Close(t.Context()))
				if test.name == "default runs" && !session.config.PauseRetention {
					assert.Equal(t, time.Hour, queue.sweep.next.Sub(queue.sweep.ended))
				}
				checkPeriods(t, queue, directory, test.stored, test.stored)
			}
		})
	}
}

func TestOfflineOperationsKeepPeriods(t *testing.T) {
	queue, directory := openTestQueue(t, testConfig(t))
	require.NoError(t, queue.Close(t.Context()))
	checkPeriods(t, queue, directory, -1, -1)
	request := resizeRequest(t, directory)
	request.Next = v2Policy()
	_, err := Resize(t.Context(), directory, request)
	require.NoError(t, err)
	config := periodsConfig(t, 0, 0)
	reopen := func(receipts, dead time.Duration) {
		t.Helper()
		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		require.NoError(t, queue.Close(t.Context()))
		checkPeriods(t, queue, directory, receipts, dead)
	}
	reopen(7*day, 7*day)
	// Each period changes alone, and a later session finds it.
	config.Retry.DeadRetention = -1
	reopen(7*day, -1)
	config.ReceiptRetention, config.Retry.DeadRetention = time.Hour, 0
	reopen(time.Hour, -1)
	config.ReceiptRetention = 0

	_, err = Maintain(t.Context(), directory)
	require.NoError(t, err)
	_, err = ChangeDurability(t.Context(), directory, Synchronized, ProcessCrash)
	require.NoError(t, err)
	request = resizeRequest(t, directory)
	request.Next.MaxReceipts++
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)
	config.Policy, config.Durability = request.Next, ProcessCrash
	reopen(time.Hour, -1)

	backup := readFiles(t, directory)
	delete(backup, "LOCK")
	directory = t.TempDir()
	writeFiles(t, directory, backup)
	config.PauseRetention = true
	reopen(time.Hour, -1)
}

func TestInterruptedOpenLeavesOldOrNewPeriods(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "queue")
	images := make(map[startupStage]map[string]string)
	opened, err := startStoreObserved(t.Context(), directory, periodsConfig(t, time.Hour, -1),
		observeStartup(func(stage startupStage) {
			if stage == startupBeforeEpoch || stage == startupDuringEpoch || stage == startupAfterEpoch {
				images[stage] = readFiles(t, directory)
			}
		}))
	require.NoError(t, err)
	require.NoError(t, opened.close())
	for stage, want := range map[startupStage]time.Duration{
		startupBeforeEpoch: 7 * day, startupDuringEpoch: 7 * day, startupAfterEpoch: time.Hour,
	} {
		killed := t.TempDir()
		delete(images[stage], "queue.sqlite3-shm")
		writeFiles(t, killed, images[stage])
		inspection, err := Inspect(t.Context(), killed, nil)
		require.NoError(t, err, "%v", stage)
		assert.Equal(t, want, inspection.Store.ReceiptRetention, "%v", stage)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = startStoreObserved(ctx, directory, periodsConfig(t, day, day),
		&cancelStartup{stage: startupBeforeEpoch, cancel: cancel})
	require.ErrorIs(t, err, context.Canceled)
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	assert.Equal(t, time.Hour, inspection.Store.ReceiptRetention)
	assert.Equal(t, time.Duration(-1), inspection.Store.DeadRetention)
}

func TestDamagedPeriodsAreRefused(t *testing.T) {
	for _, statement := range []string{
		"DELETE FROM retention",
		"DELETE FROM retention WHERE key=2",
		"UPDATE retention SET key=3 WHERE key=1",
		"INSERT INTO retention VALUES(3,zeroblob(8))",
		"UPDATE retention SET period=zeroblob(65536)",
		"UPDATE retention SET period='12345678'",
		"UPDATE retention SET period=x'0000000000000001'",
		"UPDATE retention SET period=x'00000000000f423f'",
		"UPDATE retention SET period=x'fffffffffffffffe'",
		"UPDATE retention SET period=x'8000000000000000'",
	} {
		t.Run(statement, func(t *testing.T) {
			config := periodsConfig(t, 0, 0)
			directory := offlineFixture(t, config)
			editStore(t, directory, "PRAGMA ignore_check_constraints=ON; "+statement)
			before := readFiles(t, directory)[databaseName]
			_, err := Inspect(t.Context(), directory, nil)
			assert.ErrorIs(t, err, ErrStorage)
			config.PauseRetention = true
			_, err = Open(t.Context(), directory, config)
			assert.ErrorIs(t, err, ErrStorage)
			assert.Equal(t, before, readFiles(t, directory)[databaseName])
		})
	}
}

func TestFullDatabaseStoresNewPeriods(t *testing.T) {
	config := periodsConfig(t, 0, 0)
	config.Policy.DatabaseLimit = 1 << 20
	queue, directory := openTestQueue(t, config)
	fillDatabase(t, queue, 1000, 0)
	require.NoError(t, queue.Close(t.Context()))
	_, err := Maintain(t.Context(), directory)
	require.NoError(t, err)
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	require.Zero(t, inspection.Store.FreePages)
	request := resizeRequest(t, directory)
	request.Next.DatabaseLimit = inspection.Store.DatabaseBytes
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)

	config.Policy = request.Next
	config.ReceiptRetention, config.Retry.DeadRetention = day, -1
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	checkPeriods(t, queue, directory, day, -1)
}
