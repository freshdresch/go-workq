//go:build linux || darwin

package durable

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dropSequence returns after the next loads, because the coordinator loads before each command.
func dropSequence(t *testing.T, queue *Queue, sequence uint64) {
	t.Helper()
	result, err := queue.Drop(t.Context(), ID{Sequence: sequence})
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	_, err = queue.Lookup(t.Context(), nil)
	require.NoError(t, err)
}

func TestDropTakesReadyRecordFromDelivery(t *testing.T) {
	config := v2Config(t, Synchronized)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 4, 4
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 8)
	for range 2 {
		releaseHeld(t, queue, receiveOne(t, queue).Token)
	}
	held := receiveOne(t, queue)
	_, err := queue.Drop(t.Context(), held.ID)
	assert.ErrorIs(t, err, ErrConflict)

	// Records 0 and 1 are released, 2 is held, 3 to 5 are loaded, and 6 and 7 wait for a claim.
	dropSequence(t, queue, 7)
	dropSequence(t, queue, 0)
	assert.NotZero(t, queue.Snapshot().BacklogSince, "6 waits")
	dropSequence(t, queue, 4)
	assert.Zero(t, queue.Snapshot().BacklogSince, "6 is loaded, and 1 does not count")
	for _, next := range []uint64{3, 5, 6, 1} {
		_, err = queue.AckBatch(t.Context(), []Token{held.Token})
		require.NoError(t, err)
		held = receiveOne(t, queue)
		require.Equal(t, next, held.ID.Sequence)
	}
}

func TestDropFreesDeliveryMemoryAndEndsDrain(t *testing.T) {
	config := v2Config(t, Synchronized)
	largest, err := deliveryCharge(config.Policy.MaxPayload, config.Policy.MaxCodec)
	require.NoError(t, err)
	config.Runtime.Delivery.Retained = largest
	queue, _ := openTestQueue(t, config)
	codec, payload := make([]byte, config.Policy.MaxCodec), make([]byte, config.Policy.MaxPayload)
	_, err = queue.SubmitBatch(t.Context(), []Entry{
		{}, {ID: ID{Sequence: 1}, Codec: string(codec), Payload: payload},
	})
	require.NoError(t, err)

	dropSequence(t, queue, 0)
	assert.Equal(t, largest, queue.Snapshot().Delivery.Retained, "the large record loaded")
	dropSequence(t, queue, 1)
	queue.StopAdmission()
	_, err = queue.Receive(t.Context(), 1)
	assert.ErrorIs(t, err, ErrDrained)
}

func TestDropResetsOnlyTheRetrySide(t *testing.T) {
	for side, want := range map[deliverySide]deliverySide{mainSide: mainSide, retrySide: noSide} {
		scan := deliveryScan{
			main: scanPosition{order: encodeUint64(5)}, released: 1, side: side,
		}
		dropped := encodeUint64(4)
		scan.removeReady(dropped[:])
		assert.Zero(t, scan.released)
		assert.Equal(t, want, scan.side, "a large record may wait on the main side")
	}
}

func TestConcurrentDropAndReceiveHaveOneWinner(t *testing.T) {
	config := v2Config(t, ProcessCrash)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 8, 1
	queue, _ := openTestQueue(t, config)
	const records = 400
	submitSequences(t, queue, records)
	queue.StopAdmission()

	var ends atomic.Int32
	var workers sync.WaitGroup
	for first := range 4 {
		workers.Go(func() {
			for sequence := first; sequence < records; sequence += 4 {
				if _, err := queue.Drop(t.Context(), ID{Sequence: uint64(sequence)}); err != nil {
					assert.ErrorIs(t, err, ErrConflict)
					continue
				}
				ends.Add(1)
			}
		})
		workers.Go(func() {
			received, err := queue.Receive(t.Context(), 1)
			for ; err == nil; received, err = queue.Receive(t.Context(), 1) {
				if rand.IntN(3) == 0 {
					assert.NoError(t, errorOf(queue.Release(t.Context(), received[0].Token)))
					continue
				}
				_, err := queue.AckBatch(t.Context(), []Token{received[0].Token})
				assert.NoError(t, err)
				ends.Add(1)
			}
			assert.ErrorIs(t, err, ErrDrained)
		})
	}
	workers.Wait()

	assert.Equal(t, int32(records), ends.Load(), "each record is dropped or acknowledged once")
	assert.Equal(t, StoreCounts{Receipts: records, Producers: 1}, queue.Snapshot().Store.Counts)
}
