//go:build linux || darwin

package durable

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const producerText = "00000000000000000000000000000000/"

func checkReason(t *testing.T, queue *Queue, sequence uint64, reason Reason, sentence string) {
	t.Helper()
	explanation, err := queue.Explain(t.Context(), ID{Sequence: sequence})
	require.NoError(t, err)
	assert.Equal(t, reason, explanation.Reason)
	assert.Equal(t, sentence, strings.ReplaceAll(explanation.String(), producerText, "producer/"))
	record, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
	require.NoError(t, err)
	assert.Equal(t, record, explanation.Record)
	assert.Equal(t, reason == ReasonBlocked, explanation.Head.State != RecordUnknown)
	assert.Equal(t, queue.Snapshot().Delivery, explanation.Delivery)
}

// openInBubble leaves Close to the test, because a cleanup runs outside the bubble.
func openInBubble(t *testing.T, config Config) *Queue {
	t.Helper()
	queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	return queue
}

func TestExplainBlockedRecordAndEachStateOfItsHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, retryConfig(t, 2, 26*time.Hour))
		submitEntries(t, queue, keyed(1, "a"), keyed(2, "a"), keyed(3, "a"))
		settleLoads(t, queue)
		const blocked = "blocked by producer/1, which is "
		const loaded = "ready since 00:00 UTC and loaded, " +
			"and waits for a Receive call, but none is waiting"
		checkReason(t, queue, 1, ReasonLoaded, loaded)
		checkReason(t, queue, 3, ReasonBlocked, blocked+loaded)

		time.Sleep(time.Hour)
		held := receiveOne(t, queue)
		checkReason(t, queue, 1, ReasonHeld, "held by a caller since 01:00 UTC")
		checkReason(t, queue, 2, ReasonBlocked, blocked+"held by a caller since 01:00 UTC")
		explanation, err := queue.Explain(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		head, err := queue.LookupRecord(t.Context(), ID{Sequence: 1})
		require.NoError(t, err)
		assert.Equal(t, head, explanation.Head)
		assert.True(t, head.Held && head.Blocking)

		_, err = queue.Snooze(t.Context(), SnoozeRequest{Token: held.Token, Delay: time.Hour})
		require.NoError(t, err)
		checkReason(t, queue, 1, ReasonScheduled, "scheduled for 02:00 UTC")
		checkReason(t, queue, 2, ReasonBlocked, blocked+"scheduled for 02:00 UTC")

		failOne(t, queue, FailRequest{})
		const retry = "scheduled for a retry at 2000-01-02 04:00 UTC after 1 failed attempt"
		checkReason(t, queue, 1, ReasonScheduled, retry)
		checkReason(t, queue, 2, ReasonBlocked, blocked+retry)

		failOne(t, queue, FailRequest{})
		const dead = "dead since 04:00 UTC after 2 attempts"
		const expires = ", and expires at 2000-01-09 04:00 UTC"
		checkReason(t, queue, 1, ReasonDead, dead+expires)
		checkReason(t, queue, 2, ReasonBlocked, blocked+dead+expires)
		explanation, err = queue.Explain(t.Context(), ID{Sequence: 1})
		require.NoError(t, err)
		assert.Equal(t, explanation.Record.DeadAt.Add(7*day), explanation.ExpiresAt)
		assert.NotContains(t, explanation.String(), errWork.Error())
		behind, err := queue.Explain(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		assert.Equal(t, explanation.ExpiresAt, behind.ExpiresAt)

		// After a stop, a due record stays scheduled.
		submitAt(t, queue, 5, time.Now().Add(time.Hour))
		queue.StopDelivery()
		time.Sleep(2 * time.Hour)
		const stopped = ", and this session delivers no more records"
		checkReason(t, queue, 5, ReasonScheduled, "due since 05:00 UTC"+stopped)
		checkReason(t, queue, 2, ReasonBlocked, blocked+dead+expires+stopped)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestExplainDueRecordThatIsNotReadyYet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Without a coordinator, nothing makes the record ready.
		queue := groupFixture(t, retryConfig(t, 0, 0))
		runGroup(t, queue, submitCommand(Entry{RunAt: time.Now().Add(time.Hour)}))
		time.Sleep(time.Hour)
		explanation, err := queue.explain(t.Context(), ID{})
		require.NoError(t, err)
		assert.Equal(t, "due since 01:00 UTC and about to become ready", explanation.String())
	})
}

func TestExplainDeadRecordThatDoesNotExpire(t *testing.T) {
	const kept = "dead since 00:00 UTC after 1 attempt, and does not expire in this session"
	for name, test := range map[string]struct {
		change   func(*Config)
		stop     func(*Queue)
		sentence string
		closed   error
	}{
		"kept forever": {
			change: func(config *Config) { config.Retry.DeadRetention = -1 }, sentence: kept,
		},
		"pause": {
			change: func(config *Config) { config.PauseRetention = true }, sentence: kept,
		},
		"maintenance": {
			stop: func(queue *Queue) {
				queue.mu.Lock()
				defer queue.mu.Unlock()
				_ = queue.enterMaintenanceLocked(MaintenanceWALRefusal)
			},
			sentence: kept +
				", and this session delivers no more records, because it needs maintenance",
			closed: ErrMaintenanceRequired,
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := retryConfig(t, 0, 0)
				if test.change != nil {
					test.change(&config)
				}
				queue := openInBubble(t, config)
				submitSequences(t, queue, 1)
				failOne(t, queue, FailRequest{Final: true})
				if test.stop != nil {
					test.stop(queue)
				}
				checkReason(t, queue, 0, ReasonDead, test.sentence)
				explanation, err := queue.Explain(t.Context(), ID{})
				require.NoError(t, err)
				assert.Zero(t, explanation.ExpiresAt)
				assert.ErrorIs(t, queue.Close(t.Context()), test.closed)
			})
		})
	}
}

func TestExplainReadyRecordWithoutRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := claimsConfig(t, 2)
		queue := openInBubble(t, config)
		submitSequences(t, queue, 3)
		receiveSequence(t, queue, 0)
		settleLoads(t, queue)
		checkReason(t, queue, 2, ReasonReady, "ready since 00:00 UTC, but not loaded yet, "+
			"with 1 held and 1 loaded of at most 2 records and 512 bytes of at most 4.0 MiB of memory")
		queue.StopAdmission()
		explanation, err := queue.Explain(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		assert.True(t, explanation.AdmissionStopped && !explanation.DeliveryStopped)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestExplainRecordsThatADrainLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, retryConfig(t, 2, time.Hour))
		submitEntries(t, queue, keyed(1, "a"), keyed(2, "a"))
		failOne(t, queue, FailRequest{})
		first := keyed(3, "b")
		first.RunAt = time.Now().Add(time.Hour)
		submitEntries(t, queue, first)
		submitEntries(t, queue, keyed(4, "b"))
		queue.StopAdmission()
		const retry = "scheduled for a retry at 01:00 UTC after 1 failed attempt"
		const left = "scheduled for 01:00 UTC, and a drain does not wait for it"
		checkReason(t, queue, 1, ReasonScheduled, retry)
		checkReason(t, queue, 2, ReasonBlocked, "blocked by producer/1, which is "+retry)
		checkReason(t, queue, 3, ReasonScheduled, left)
		checkReason(t, queue, 4, ReasonBlocked, "blocked by producer/3, which is "+left)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestExplainRecordsBehindOneThatDoesNotFit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := limitedConfig(t, Limit{Name: "full", MaxRunning: 1},
			Limit{Name: "free", MaxRunning: 2}, Limit{Name: "urgent", MaxRunning: 1})
		config.Policy.MaxPayload, config.Policy.MaxCodec = 1<<20, 0
		runtime, err := DefaultRuntime(config.Policy)
		require.NoError(t, err)
		runtime.Delivery.Retained = 3 << 20 // One large record takes 2 MiB.
		config.Runtime = runtime
		queue := openInBubble(t, config)
		large := func(sequence uint64) Entry {
			return Entry{ID: ID{Sequence: sequence}, Payload: make([]byte, 1<<20)}
		}
		less, more := limitedEntry(8, "urgent"), large(9)
		less.Priority = PriorityLow
		more.LimitName, more.Priority = "urgent", PriorityHigh
		submitEntries(t, queue, large(0), less)
		settleLoads(t, queue)
		submitEntries(t, queue, large(1), Entry{ID: ID{Sequence: 2}},
			Entry{ID: ID{Sequence: 3}, Priority: PriorityLow},
			limitedEntry(4, "full"), limitedEntry(5, "full"),
			limitedEntry(6, "free"), limitedEntry(7, "free"))
		settleLoads(t, queue)
		const sentence = "ready since 00:00 UTC, but nothing loads until the next record fits in " +
			"the memory, of which 2.0 MiB of 3.0 MiB are in use"
		for _, sequence := range []uint64{1, 2, 3, 7} {
			checkReason(t, queue, sequence, ReasonMemory, sentence)
		}
		checkReason(t, queue, 5, ReasonLimited, "ready since 00:00 UTC, but loaded records of its "+
			`limit "full" go first and wait for a Receive call, but none is waiting`)
		held := receiveSequence(t, queue, 0)
		settleLoads(t, queue)
		checkReason(t, queue, 2, ReasonMemory, sentence)

		// The urgent record takes the place of the loaded one of its limit as soon as it fits.
		submitEntries(t, queue, more)
		settleLoads(t, queue)
		checkReason(t, queue, 9, ReasonMemory, sentence)
		ackOne(t, queue, held)
		settleLoads(t, queue)
		checkReason(t, queue, 9, ReasonLoaded,
			"ready since 00:00 UTC and loaded, and waits for a Receive call, but none is waiting")
		checkReason(t, queue, 1, ReasonMemory, sentence)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestExplainOnlyPendingRecords(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	submitSequences(t, queue, 1)
	ackOne(t, queue, receiveOne(t, queue))
	for _, sequence := range []uint64{0, 9} {
		explanation, err := queue.Explain(t.Context(), ID{Sequence: sequence})
		assert.ErrorIs(t, err, ErrNotFound)
		assert.Zero(t, explanation)
	}
	require.NoError(t, queue.Close(t.Context()))
	_, err := queue.Explain(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrStopped)
}

func TestReceiversAreCountedWhileTheyWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, retryConfig(t, 0, 0))
		returned := make(chan error)
		receive := func(ctx context.Context) {
			go func() { returned <- errorOf(queue.Receive(ctx, 1)) }()
		}
		check := func(want Count) {
			t.Helper()
			synctest.Wait()
			assert.Equal(t, want, queue.Snapshot().Delivery.Receivers)
		}
		canceled, cancel := context.WithCancel(t.Context())
		receive(canceled)
		for range 4 {
			receive(t.Context())
		}
		check(5)
		cancel()
		assert.ErrorIs(t, <-returned, context.Canceled)
		check(4)
		submitSequences(t, queue, 1)
		require.NoError(t, <-returned)
		check(3)

		// These calls wait for room to store their start, although a record is loaded.
		room, err := queue.reserve(
			t.Context(), &queue.progress, queue.config.Runtime.Progress.Retained, false,
		)
		require.NoError(t, err)
		submitEntries(t, queue, Entry{ID: ID{Sequence: 1}})
		check(3)
		checkReason(t, queue, 1, ReasonLoaded,
			"ready since 00:00 UTC and loaded, and waits for room in Progress to store its start")
		queue.mu.Lock()
		queue.clearLocked(&queue.progress, room)
		queue.mu.Unlock()
		require.NoError(t, <-returned)
		check(2)

		queue.StopAdmission()
		check(2) // Two records are held, and they could come back.
		for _, sequence := range []uint64{0, 1} {
			queue.mu.Lock()
			token := queue.claims[queue.claimLocked(ID{Sequence: sequence})].delivery.Token
			queue.mu.Unlock()
			ackOne(t, queue, Delivery{Token: token})
		}
		assert.ErrorIs(t, <-returned, ErrDrained)
		assert.ErrorIs(t, <-returned, ErrDrained)
		check(0)
		require.NoError(t, queue.Close(t.Context()))

		queue = openInBubble(t, retryConfig(t, 0, 0))
		receive(t.Context())
		check(1)
		queue.StopDelivery()
		assert.Zero(t, queue.Snapshot().Delivery.Receivers, "at once")
		assert.ErrorIs(t, <-returned, ErrStopped)
		check(0)
		require.NoError(t, queue.Close(t.Context()))
	})
}
