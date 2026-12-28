package main

import (
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/examples/internal/inventory"
)

const sourceNamespace = "workq-transactional-demo-v1"

func sourceEntries() []durable.Entry {
	// The IDs and payloads are fixed, so a restart submits the same records again.
	producer := [16]byte{
		'w', 'o', 'r', 'k', 'q', '-', 't', 'x', '-', 'd', 'e', 'm', 'o', '-', 'v', '1',
	}
	return []durable.Entry{
		{
			ID:      durable.ID{Producer: producer, Sequence: 1},
			Codec:   inventory.Codec,
			Payload: []byte(`{"item":"widget","delta":3}`),
		},
		{
			ID:      durable.ID{Producer: producer, Sequence: 2},
			Codec:   inventory.Codec,
			Payload: []byte(`{"item":"widget","delta":-1}`),
		},
		{
			ID:      durable.ID{Producer: producer, Sequence: 3},
			Codec:   inventory.Codec,
			Payload: []byte(`{"item":"widget","delta":2}`),
		},
	}
}

// effectRequest derives the key from the ID of the record, so every attempt sends the same request.
func effectRequest(delivery durable.Delivery) inventory.Request {
	return inventory.Request{
		Key: inventory.Key{
			Namespace: sourceNamespace,
			Producer:  delivery.ID.Producer,
			Sequence:  delivery.ID.Sequence,
			Effect:    "inventory.adjust",
		},
		Codec:   delivery.Codec,
		Payload: delivery.Payload,
	}
}

func sourceIDs() []durable.ID {
	entries := sourceEntries()
	ids := make([]durable.ID, len(entries))
	for index, entry := range entries {
		ids[index] = entry.ID
	}
	return ids
}

func exampleConfig() durable.Config {
	return durable.Config{
		// Every limit has a default, so set only those that you need to change.
		Policy: durable.Policy{
			MaxPayload:        1024,
			MaxCodec:          64,
			MaxPendingItems:   16,
			MaxPendingPayload: 16384,
			MaxReceipts:       64,
			MaxProducers:      4,
			DatabaseLimit:     64 << 20,
		},
		Durability: durable.Synchronized,
		Retry:      durable.RetryConfig{Policy: steadyRetry{}},
	}
}

// steadyRetry makes a failed record due again after one second, so the next run of the command does
// not wait long for it. The default delay grows to hours.
type steadyRetry struct{}

func (steadyRetry) RetryDelay(durable.FailedAttempt) time.Duration { return time.Second }
