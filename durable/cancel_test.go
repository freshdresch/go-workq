//go:build linux || darwin

package durable

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cancelHeld(t *testing.T, queue *Queue, delivery Delivery) {
	t.Helper()
	assert.False(t, isCanceled(delivery))
	// The second call changes nothing.
	for range 2 {
		result, err := queue.Cancel(t.Context(), delivery.ID)
		require.NoError(t, err)
		assert.Equal(t, CancelResult{Decision: Applied, Held: true}, result)
		assert.True(t, isCanceled(delivery))
	}
}

func isCanceled(delivery Delivery) bool {
	select {
	case <-delivery.Canceled():
		return true
	default:
		return false
	}
}

func enterMaintenance(queue *Queue) {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	_ = queue.enterMaintenanceLocked(MaintenanceWALRefusal)
}

// reopened closes the queue in any state and checks the counts in memory against a full validation.
func reopened(t *testing.T, queue *Queue, directory string, config Config) *Queue {
	t.Helper()
	// Some tests stop the queue with an error, which Close repeats.
	_ = queue.Close(t.Context())
	inspection, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	last := queue.Snapshot().Store
	assert.Equal(t, inspection.Store.Counts, last.Counts)
	assert.Equal(t, inspection.Store.Retries, last.Retries)
	assert.Equal(t, inspection.Store.Blocked, last.Blocked)
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	return queue
}

func TestEachEndOfACanceledAttempt(t *testing.T) {
	fail := func(final bool) func(*testing.T, *Queue, Token) {
		return func(t *testing.T, queue *Queue, token Token) {
			result, err := queue.Fail(t.Context(), FailRequest{Token: token, Err: errWork, Final: final})
			require.NoError(t, err)
			assert.Equal(t, FailResult{Decision: Applied, Attempt: 2, Dropped: true}, result)
		}
	}
	release := func(t *testing.T, queue *Queue, token Token) {
		result, err := queue.Release(t.Context(), token)
		require.NoError(t, err)
		assert.Equal(t, ReleaseResult{Decision: Applied, Dropped: true}, result)
	}
	for _, test := range []struct {
		name string
		end  func(*testing.T, *Queue, Token)
		want StatusKind
		// atOpen means that the next Open drops the record.
		atOpen bool
	}{
		{"ack", func(t *testing.T, queue *Queue, token Token) {
			require.NoError(t, errorOf(queue.AckBatch(t.Context(), []Token{token})))
		}, StatusAcknowledged, false},
		{"fail", fail(false), StatusDropped, false},
		{"last failure", fail(true), StatusDropped, false},
		{"snooze", func(t *testing.T, queue *Queue, token Token) {
			result, err := queue.Snooze(t.Context(), SnoozeRequest{Token: token, Delay: time.Hour})
			require.NoError(t, err)
			assert.Equal(t, SnoozeResult{Decision: Applied, Dropped: true}, result)
		}, StatusDropped, false},
		{"release", release, StatusDropped, false},
		{"release in maintenance", func(t *testing.T, queue *Queue, token Token) {
			enterMaintenance(queue)
			release(t, queue, token)
			checkReason(t, queue, 1, ReasonReady, "canceled, and ends at the next Open")
			page, err := queue.ListRecords(t.Context(), RecordQuery{List: ListReady})
			require.NoError(t, err)
			require.NotEmpty(t, page.Records)
			assert.True(t, page.Records[0].Canceled)
		}, StatusDropped, true},
		{"abort", func(_ *testing.T, queue *Queue, _ Token) { queue.Abort(nil) }, StatusDropped, true},
		{"close", func(*testing.T, *Queue, Token) {}, StatusDropped, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := limitedConfig(t, Limit{Name: "api", MaxRunning: 1})
			config.Retry.Policy = retryAfter(0)
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := Open(t.Context(), directory, config)
			require.NoError(t, err)
			first, second := keyed(1, "a"), keyed(2, "a")
			first.LimitName, second.Payload = "api", []byte("work")
			submitEntries(t, queue, first)
			// The failure adds an error text, which must go too.
			failOne(t, queue, FailRequest{})
			held := receiveOne(t, queue)
			submitEntries(t, queue, second, limitedEntry(3, "api"))
			cancelHeld(t, queue, held)

			record, err := queue.LookupRecord(t.Context(), held.ID)
			require.NoError(t, err)
			assert.True(t, record.Held && record.Canceled && record.Blocking)
			_, err = queue.Drop(t.Context(), held.ID)
			assert.ErrorIs(t, err, ErrConflict)
			assert.Zero(t, queue.Snapshot().Delivery.Loaded, "the key and the limit are still taken")

			test.end(t, queue, held.Token)
			if !test.atOpen {
				_, err := queue.Release(t.Context(), held.Token)
				assert.ErrorIs(t, err, ErrStaleToken)
				next := []uint64{receiveOne(t, queue).ID.Sequence, receiveOne(t, queue).ID.Sequence}
				assert.ElementsMatch(t, []uint64{2, 3}, next)
			}
			droppedNow := test.want == StatusDropped && !test.atOpen
			assert.Equal(t, droppedNow, queue.Snapshot().Outcomes.Canceled == 1)

			queue = reopened(t, queue, directory, config)
			statuses, err := queue.Lookup(t.Context(), []ID{held.ID})
			require.NoError(t, err)
			assert.Equal(t, test.want, statuses[0].Kind)
			if test.atOpen {
				outcomes := queue.Snapshot().Outcomes
				assert.Equal(t, []uint64{1, 1}, []uint64{outcomes.Interrupted, outcomes.Canceled})
				next := []uint64{receiveOne(t, queue).ID.Sequence, receiveOne(t, queue).ID.Sequence}
				assert.ElementsMatch(t, []uint64{2, 3}, next)
			}
		})
	}
}

func TestCanceledRecordStaysDroppedAfterCrashes(t *testing.T) {
	config := v2Config(t, Synchronized)
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	submitEntries(t, queue, Entry{Payload: []byte("work")}, keyed(1, "a"), keyed(2, "a"))
	cancelHeld(t, queue, receiveOne(t, queue))
	cancelHeld(t, queue, receiveSequence(t, queue, 1))
	queue.Abort(nil)
	require.ErrorIs(t, queue.Wait(), ErrStopped)

	request := resizeRequest(t, directory)
	request.Next.MaxReceipts++
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)
	config.Policy = request.Next

	// No session commits anything of its own, so only the recovery of the first one stores the counts.
	for _, dropped := range []uint64{2, 0, 0} {
		queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
		snapshot := queue.Snapshot()
		assert.Equal(t, dropped, snapshot.Outcomes.Canceled)
		assert.Equal(t, StoreCounts{PendingItems: 1, Receipts: 3, Producers: 1}, snapshot.Store.Counts)
		queue.Abort(nil)
		require.ErrorIs(t, queue.Wait(), ErrStopped)
	}
}

func TestCancelInOneGroup(t *testing.T) {
	token := func(queue *Queue) Token { return encodeToken(queue.opened.metadata.uuid, 1, ID{}, 1) }
	fail := func(queue *Queue) *command {
		return &command{kind: failCommand, token: token(queue), failure: &failure{text: []byte{}}}
	}
	snoozed := func(queue *Queue) *command {
		return &command{kind: snoozeCommand, token: token(queue), snooze: &snooze{}}
	}
	ack := func(queue *Queue) *command {
		return &command{kind: ackCommand, tokens: []Token{token(queue)}}
	}
	retry := func(*Queue) *command { return &command{kind: retryNowCommand} }
	drop := func(*Queue) *command { return &command{kind: dropCommand} }
	cancel := func(*Queue) *command { return &command{kind: dropCommand, cancel: &cancelRequest{}} }
	type steps []func(*Queue) *command
	for _, test := range []struct {
		name     string
		commands steps
		errs     []error
		held     bool
		canceled uint64
		want     StatusKind
	}{
		{"fail, retry, and drop", steps{fail, retry, drop}, []error{nil, nil, nil},
			false, 0, StatusDropped},
		{"fail, retry, and cancel", steps{fail, retry, cancel}, []error{nil, nil, nil},
			false, 0, StatusDropped},
		{"snooze, retry, and cancel", steps{snoozed, retry, cancel}, []error{nil, nil, nil},
			false, 0, StatusDropped},
		{"fail and cancel", steps{fail, cancel}, []error{nil, nil}, false, 0, StatusDropped},
		{"ack and cancel", steps{ack, cancel}, []error{nil, ErrConflict},
			false, 0, StatusAcknowledged},
		{"cancel, retry, and fail", steps{cancel, retry, fail}, []error{nil, ErrConflict, nil},
			true, 1, StatusDropped},
		{"cancel and snooze", steps{cancel, snoozed}, []error{nil, nil}, true, 1, StatusDropped},
		{"cancel and ack", steps{cancel, ack}, []error{nil, nil}, true, 0, StatusAcknowledged},
		{"cancel and drop", steps{cancel, cancel, drop}, []error{nil, nil, ErrConflict},
			true, 0, StatusPending},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue := groupFixture(t, v2Config(t, Synchronized))
			runGroup(t, queue, submitCommand(Entry{Payload: []byte("work")}))
			delivery := Delivery{
				Token: token(queue), Attempt: 1, MaxAttempts: 2, canceled: make(chan struct{}),
			}
			queue.claims[0] = claim{used: true, acquired: true, start: 1, delivery: delivery}
			startClaims(t, queue)
			commands := make([]*command, len(test.commands))
			for index, step := range test.commands {
				commands[index] = step(queue)
				commands[index].sequence = uint64(index + 2)
			}
			group := runGroup(t, queue, commands...)
			// The coordinator finishes the commands of a group in this order.
			queue.mu.Lock()
			for index := range group.count {
				finished := group.commands[index]
				if request := finished.slot.cancel; request != nil && finished.err == nil {
					assert.Equal(t, test.held, request.held)
				}
				queue.finishLocked(&queue.ordinary, finished.slot, finished.result, nil, finished.err)
			}
			queue.mu.Unlock()

			for index, want := range test.errs {
				assert.ErrorIs(t, group.commands[index].err, want)
			}
			assert.Equal(t, test.held, isCanceled(delivery))
			assert.Equal(t, test.canceled, queue.Snapshot().Outcomes.Canceled)
			assert.Equal(t, test.want == StatusPending, queue.claims[0].used)
			statuses, err := queue.opened.storage.lookup(t.Context(), FormatV2, []ID{{}})
			require.NoError(t, err)
			assert.Equal(t, test.want, statuses[0].Kind)
			metadata := queue.opened.metadata
			counts, _, err := queue.opened.storage.validateLogicalState(t.Context(), metadata)
			require.NoError(t, err)
			assert.Equal(t, counts.retries, metadata.retries)
		})
	}
}

func TestCancelBesideTheStartOfAnAttempt(t *testing.T) {
	for name, cancelFirst := range map[string]bool{"before Receive": true, "after Receive": false} {
		t.Run(name, func(t *testing.T) {
			queue, directory := openTestQueue(t, v2Config(t, Synchronized))
			submitSequences(t, queue, 1)
			settleLoads(t, queue)
			entered, resume := make(chan struct{}), make(chan struct{})
			gate := make(chan error, 1)
			go func() {
				observer := executionGate{entered: entered, release: resume}
				gate <- errorOf(queue.submitBatchObserved(t.Context(), nil, observer))
			}()
			<-entered

			canceled := make(chan CancelResult, 1)
			received := make(chan Delivery, 1)
			steps := []func(){
				func() {
					result, err := queue.Cancel(t.Context(), ID{})
					assert.NoError(t, err)
					canceled <- result
				},
				func() {
					deliveries, err := queue.Receive(t.Context(), 1)
					assert.NoError(t, err)
					received <- deliveries[0]
				},
			}
			if !cancelFirst {
				steps[0], steps[1] = steps[1], steps[0]
			}
			for _, step := range steps {
				queue.mu.Lock()
				target := queue.lastSequence + 1
				queue.mu.Unlock()
				go step()
				waitForHandoff(t, queue, target)
			}
			close(resume)
			require.NoError(t, <-gate)

			assert.Equal(t, CancelResult{Decision: Applied, Held: true}, <-canceled)
			held := <-received
			assert.True(t, isCanceled(held), "it arrives with the channel closed")
			result, err := queue.Fail(t.Context(), FailRequest{Token: held.Token, Err: errWork})
			require.NoError(t, err)
			assert.True(t, result.Dropped, "the start keeps the request")
			reopened(t, queue, directory, v2Config(t, Synchronized))
		})
	}
}

// TestConcurrentCancelAndReportsHaveOneWinner is also for the race detector.
func TestConcurrentCancelAndReportsHaveOneWinner(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Durability = ProcessCrash
	queue, directory := openTestQueue(t, config)
	const records = 400
	submitSequences(t, queue, records)
	queue.StopAdmission()

	var gone, canceled [records]atomic.Bool
	var acked, dropped, droppedByHolder atomic.Int32
	var callers sync.WaitGroup
	for first := range 4 {
		callers.Go(func() {
			for sequence := first; sequence < records; sequence += 4 {
				result, err := queue.Cancel(t.Context(), ID{Sequence: uint64(sequence)})
				if err != nil {
					assert.ErrorIs(t, err, ErrConflict)
					continue
				}
				canceled[sequence].Store(true)
				if !result.Held {
					gone[sequence].Store(true)
					dropped.Add(1)
				}
			}
		})
		callers.Go(func() {
			for {
				received, err := queue.Receive(t.Context(), 1)
				if err != nil {
					assert.ErrorIs(t, err, ErrDrained)
					return
				}
				held := received[0]
				assert.False(t, gone[held.ID.Sequence].Load(), "a dropped record started")
				again := canceled[held.ID.Sequence].Load() && !isCanceled(held)
				assert.False(t, again, "a canceled record started again")
				var ended bool
				switch rand.IntN(4) {
				case 0:
					result, err := queue.Fail(t.Context(), FailRequest{Token: held.Token, Err: errWork})
					assert.NoError(t, err)
					ended = result.Dropped
				case 1:
					result, err := queue.Snooze(t.Context(), SnoozeRequest{Token: held.Token})
					assert.NoError(t, err)
					ended = result.Dropped
				case 2:
					result, err := queue.Release(t.Context(), held.Token)
					assert.NoError(t, err)
					ended = result.Dropped
				default:
					assert.NoError(t, errorOf(queue.AckBatch(t.Context(), []Token{held.Token})))
					acked.Add(1)
				}
				if ended {
					droppedByHolder.Add(1)
				}
			}
		})
	}
	callers.Wait()

	total := acked.Load() + dropped.Load() + droppedByHolder.Load()
	assert.Equal(t, int32(records), total, "each record ends once")
	assert.Equal(t, uint64(droppedByHolder.Load()), queue.Snapshot().Outcomes.Canceled)
	assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems)
	reopened(t, queue, directory, config)
}

func TestCancelEndsADrainOnceTheHolderReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, retryConfig(t, 0, 0))
		submitEntries(t, queue, keyed(1, "a"), keyed(2, "a"))
		held := receiveOne(t, queue)
		checkReason(t, queue, 1, ReasonHeld, "held by a caller since 00:00 UTC")
		cancelHeld(t, queue, held)
		const sentence = "held by a caller since 00:00 UTC, " +
			"and canceled, so it ends when its handler returns"
		checkReason(t, queue, 1, ReasonHeld, sentence)
		checkReason(t, queue, 2, ReasonBlocked, "blocked by producer/1, which is "+sentence)

		queue.StopAdmission()
		next := make(chan Delivery)
		drained := make(chan error)
		go func() {
			next <- receiveOne(t, queue)
			_, err := queue.Receive(t.Context(), 1)
			drained <- err
		}()
		synctest.Wait()
		_, err := queue.Release(t.Context(), held.Token)
		require.NoError(t, err)
		last := <-next
		assert.Equal(t, uint64(2), last.ID.Sequence)
		cancelHeld(t, queue, last)
		_, err = queue.Release(t.Context(), last.Token)
		require.NoError(t, err)
		assert.ErrorIs(t, <-drained, ErrDrained)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestSubmissionIsNotSkippedForACanceledRecord(t *testing.T) {
	queue, _ := openTestQueue(t, v2Config(t, Synchronized))
	submitEntries(t, queue, Entry{SkipIfWaiting: true})
	cancelHeld(t, queue, receiveOne(t, queue))
	result, err := queue.SubmitBatch(t.Context(), []Entry{{ID: ID{Sequence: 1}, SkipIfWaiting: true}})
	require.NoError(t, err)
	assert.Empty(t, result.Skipped)
}

func TestCancelRefusals(t *testing.T) {
	assert.Nil(t, Delivery{}.Canceled())
	v1, _ := openTestQueue(t, testConfig(t))
	submitSequences(t, v1, 1)
	assert.Nil(t, receiveOne(t, v1).Canceled())
	result, err := v1.Cancel(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrUnsupported)
	assert.Equal(t, CancelResult{Decision: NotApplied}, result)

	queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "queue"), v2Config(t, Synchronized))
	require.NoError(t, err)
	submitSequences(t, queue, 1)
	held := receiveOne(t, queue)
	_, err = json.Marshal(held)
	assert.NoError(t, err)
	enterMaintenance(queue)
	_, err = queue.Cancel(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrMaintenanceRequired)
	assert.False(t, isCanceled(held))
	require.ErrorIs(t, queue.Close(t.Context()), ErrMaintenanceRequired)
	_, err = queue.Cancel(t.Context(), ID{})
	assert.ErrorIs(t, err, ErrStopped)
}

func TestFullDatabaseCancelsItsRecords(t *testing.T) {
	config := claimsConfig(t, 256)
	config.Policy.DatabaseLimit = 1 << 20
	queue, directory := openTestQueue(t, config)
	fillDatabase(t, queue, 0, 0)
	const held = 256
	for index := range held {
		delivery := receiveOne(t, queue)
		_, err := queue.Cancel(t.Context(), delivery.ID)
		require.NoError(t, err)
		if index%2 == 0 {
			continue
		}
		_, err = queue.Snooze(t.Context(), SnoozeRequest{Token: delivery.Token})
		require.NoError(t, err)
	}
	queue = reopened(t, queue, directory, config)
	assert.Equal(t, uint64(held/2), queue.Snapshot().Outcomes.Canceled)
}
