//go:build linux || darwin

package durable

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func errorOf[T any](_ T, err error) error { return err }

func TestErrorsNameTheirCause(t *testing.T) {
	config := largeConfig(t, Synchronized)
	config.Policy.MaxPayload, config.Policy.MaxPendingPayload = 8, 8
	config.Policy.MaxPendingItems, config.Policy.MaxReceipts = 3, 4
	config.Policy.MaxProducers = 1
	config.Runtime.Batches.SubmitItems, config.Runtime.Batches.AckItems = 2, 2
	config.Runtime.Batches.LookupItems = 2
	closed, directory := openTestQueue(t, config)
	require.NoError(t, closed.Close(t.Context()))
	resized := resizeRequest(t, directory)
	resized.Next.DatabaseLimit = pageSize

	// Record 0 is acknowledged, 1 is dropped, and 2 is held, so one more receipt fits.
	queue, _ := openTestQueue(t, config)
	submitSequences(t, queue, 3)
	_, err := queue.AckBatch(t.Context(), []Token{receiveOne(t, queue).Token})
	require.NoError(t, err)
	dropSequence(t, queue, 1)
	held := receiveOne(t, queue)

	submit := func(entries ...Entry) error {
		return errorOf(queue.SubmitBatch(t.Context(), entries))
	}
	reopen := func(change func(*Config)) error {
		changed := config
		change(&changed)
		return errorOf(Open(t.Context(), directory, changed))
	}
	five, six := ID{Sequence: 5}, ID{Sequence: 6}
	otherLimits := resizeRequest(t, directory)
	otherLimits.Expected.MaxCodec++
	otherLimits.Next.MaxCodec += 2
	other, unknownTable := openTestQueue(t, config)
	require.NoError(t, other.Close(t.Context()))
	editStore(t, unknownTable, "CREATE TABLE extra(value DEFAULT 'secret')")
	for _, test := range []struct {
		err, want error
		text      string
	}{
		{submit(Entry{ID: held.ID, Payload: []byte("secret")}), ErrConflict,
			strings.Repeat("0", 32) + "/2"},
		{submit(Entry{ID: five}, Entry{ID: six}), ErrCapacity,
			"MaxReceipts of 4, which a shorter Config.ReceiptRetention frees"},
		{submit(Entry{ID: ID{Producer: [16]byte{1}}}), ErrCapacity, "MaxProducers of 1"},
		{submit(Entry{Payload: make([]byte, 9)}), ErrInvalidInput, "MaxPayload of 8"},
		{submit(Entry{ID: five}, Entry{ID: five}), ErrInvalidInput, "0/5"},
		{submit(make([]Entry, 3)...), ErrInvalidInput, "SubmitItems of 2"},
		{errorOf(queue.AckBatch(t.Context(), make([]Token, 3))), ErrInvalidInput, "AckItems of 2"},
		{errorOf(queue.Lookup(t.Context(), make([]ID, 3))), ErrInvalidInput, "LookupItems of 2"},
		{errorOf(queue.Drop(t.Context(), held.ID)), ErrConflict, "held"},
		{errorOf(queue.Drop(t.Context(), five)), ErrNotFound, "0/5"},
		{errorOf(queue.RetryNow(t.Context(), ID{Sequence: 1})), ErrConflict, "dropped"},
		{errorOf(queue.RetireThrough(t.Context(), [16]byte{}, 9)), ErrConflict, "0/9"},
		{reopen(func(config *Config) { config.Policy.MaxReceipts = 5 }), ErrConfigMismatch,
			"MaxReceipts (stored 4, given 5)"},
		{reopen(func(config *Config) { config.Durability = ProcessCrash }), ErrConfigMismatch,
			"given process-crash"},
		{errorOf(Resize(t.Context(), directory, resized)), ErrCapacity, "DatabaseLimit of 4096"},
		{errorOf(Resize(t.Context(), directory, otherLimits)), ErrConfigMismatch, "MaxCodec (stored"},
		{errorOf(Open(t.Context(), unknownTable, config)), ErrUnsupported, `index "extra"`},
	} {
		t.Run(test.text, func(t *testing.T) {
			require.ErrorIs(t, test.err, test.want)
			assert.Contains(t, test.err.Error(), test.text)
			assert.NotContains(t, test.err.Error(), "secret")
		})
	}
}
