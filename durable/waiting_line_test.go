//go:build linux || darwin

package durable

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type reservation struct {
	slot *command
	err  error
}

// fullQueue returns a queue whose ordinary pool has no slot left, and the slot that fills it.
func fullQueue(t *testing.T) (*Queue, *command) {
	t.Helper()
	config := testConfig(t)
	config.Runtime.Ordinary.Commands = 2
	queue, _ := openTestQueue(t, config)
	first, err := queue.reserve(t.Context(), &queue.ordinary, fixedCharge, true)
	require.NoError(t, err)
	large := queue.config.Runtime.Ordinary.Retained - fixedCharge
	_, err = queue.reserve(t.Context(), &queue.ordinary, large, true)
	require.NoError(t, err)
	return queue, first
}

// joinLine adds a caller to the line, which then has the given length.
func joinLine(
	ctx context.Context,
	t *testing.T,
	queue *Queue,
	charge Bytes,
	submit bool,
	length uint64,
) <-chan reservation {
	t.Helper()
	done := make(chan reservation, 1)
	go func() {
		slot, err := queue.reserve(ctx, &queue.ordinary, charge, submit)
		done <- reservation{slot, err}
	}()
	awaitWaiters(t, queue, length, 0)
	return done
}

func release(queue *Queue, slot *command) {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	queue.clearLocked(&queue.ordinary, slot)
}

func TestFreedSlotGoesToLongestWaiter(t *testing.T) {
	t.Parallel()
	queue, first := fullQueue(t)
	large := joinLine(t.Context(), t, queue, 2*fixedCharge, true, 1)
	small := joinLine(t.Context(), t, queue, fixedCharge, true, 2)

	// The freed slot has room for a small command, but the large one was first.
	release(queue, first)
	late := joinLine(t.Context(), t, queue, fixedCharge, true, 3)
	release(queue, &queue.ordinary.slots[1])
	require.NoError(t, (<-large).err)
	second := <-small
	require.NoError(t, second.err)
	assert.Empty(t, late)
	release(queue, second.slot)
	require.NoError(t, (<-late).err)
	assert.Zero(t, queue.Snapshot().Ordinary.Waiters)
}

func TestCanceledWaiterLetsNextOneIn(t *testing.T) {
	t.Parallel()
	queue, first := fullQueue(t)
	ctx, cancel := context.WithCancel(t.Context())
	large := joinLine(ctx, t, queue, 2*fixedCharge, true, 1)
	small := joinLine(t.Context(), t, queue, fixedCharge, true, 2)
	release(queue, first)
	assert.Empty(t, small)

	cancel()
	require.ErrorIs(t, (<-large).err, context.Canceled)
	require.NoError(t, (<-small).err)
}

// A caller that is canceled after it got a slot, but before it runs, must give the slot back.
func TestCanceledWaiterReturnsItsSlot(t *testing.T) {
	t.Parallel()
	queue, first := fullQueue(t)
	ctx, cancel := context.WithCancel(t.Context())
	canceled := joinLine(ctx, t, queue, fixedCharge, true, 1)
	next := joinLine(t.Context(), t, queue, fixedCharge, true, 2)
	queue.mu.Lock()
	queue.clearLocked(&queue.ordinary, first)
	cancel()
	queue.mu.Unlock()

	require.ErrorIs(t, (<-canceled).err, context.Canceled)
	require.NoError(t, (<-next).err)
}

func TestStopAdmissionRefusesOnlyWaitingSubmissions(t *testing.T) {
	t.Parallel()
	queue, first := fullQueue(t)
	submission := joinLine(t.Context(), t, queue, 2*fixedCharge, true, 1)
	lookup := joinLine(t.Context(), t, queue, fixedCharge, false, 2)
	release(queue, first)
	assert.Empty(t, lookup)

	queue.StopAdmission()
	require.ErrorIs(t, (<-submission).err, ErrStopped)
	admitted := <-lookup
	require.NoError(t, admitted.err)
	assert.NotNil(t, admitted.slot)
}

// blockedReceive starts a Receive that finds a record but no room for its Start, because the
// returned command holds the whole Progress budget.
func blockedReceive(
	ctx context.Context,
	t *testing.T,
	commands Count,
) (queue *Queue, held *command, received <-chan error) {
	t.Helper()
	config := largeConfig(t, ProcessCrash)
	config.Runtime.Progress.Commands = commands
	queue, _ = openTestQueue(t, config)
	held, err := queue.reserve(t.Context(), &queue.progress, config.Runtime.Progress.Retained, false)
	require.NoError(t, err)
	submitSequences(t, queue, 1)
	done := make(chan error, 1)
	go func() {
		_, err := queue.Receive(ctx, 1)
		done <- err
	}()
	require.Eventually(t, func() bool {
		queue.mu.Lock()
		defer queue.mu.Unlock()
		return queue.blockedStarts == 1
	}, 10*time.Second, time.Millisecond)
	return queue, held, done
}

func TestWaitingAckLeavesRoomForReceive(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		commands Count
		charge   Bytes
	}{
		"last slot":   {1, fixedCharge},
		"last memory": {64, largeConfig(t, ProcessCrash).Runtime.Progress.Retained},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue, held, received := blockedReceive(t.Context(), t, test.commands)
			admitted := make(chan error, 1)
			go func() {
				// This caller never gives its slot back, so Receive returns only if it comes first.
				_, err := queue.reserve(t.Context(), &queue.progress, test.charge, false)
				admitted <- err
			}()
			awaitWaiters(t, queue, 0, 1)

			queue.mu.Lock()
			queue.clearLocked(&queue.progress, held)
			newcomer := queue.takeLocked(&queue.progress, test.charge, false)
			queue.mu.Unlock()
			assert.Nil(t, newcomer)
			require.NoError(t, <-received)
			require.NoError(t, <-admitted)
		})
	}
}

func TestCanceledReceiveLetsWaitingAckIn(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	queue, held, received := blockedReceive(ctx, t, 1)
	admitted := make(chan error, 1)
	go func() {
		_, err := queue.reserve(t.Context(), &queue.progress, fixedCharge, false)
		admitted <- err
	}()
	awaitWaiters(t, queue, 0, 1)

	queue.mu.Lock()
	queue.clearLocked(&queue.progress, held)
	cancel()
	queue.mu.Unlock()
	require.ErrorIs(t, <-received, context.Canceled)
	require.NoError(t, <-admitted)
}

func TestEmptyAckWaitsForTheRoomOfAStart(t *testing.T) {
	t.Parallel()
	queue, held, received := blockedReceive(t.Context(), t, 64)
	acked := make(chan error, 1)
	go func() {
		_, err := queue.AckBatch(t.Context(), nil)
		acked <- err
	}()
	awaitWaiters(t, queue, 0, 1)

	queue.mu.Lock()
	waiter := queue.progress.waiting.Front().Value.(*admissionWaiter)
	queue.clearLocked(&queue.progress, held)
	queue.mu.Unlock()
	assert.GreaterOrEqual(t, waiter.charge, fixedCharge, "it could get in where a Start cannot")
	require.NoError(t, <-received)
	require.NoError(t, <-acked)
}
