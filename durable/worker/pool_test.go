package worker

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
)

// TestCancelBeforeTheHandler gives the pool a canceled delivery, which Run gets only
// if the Cancel comes at the right moment.
func TestCancelBeforeTheHandler(t *testing.T) {
	for name, pass := range map[string]func(*pool, durable.Delivery) error{
		"worker": func(p *pool, delivery durable.Delivery) error {
			p.process(t.Context(), delivery)
			return nil
		},
		"receiver after a stop": func(p *pool, delivery durable.Delivery) error {
			return p.release(t.Context(), []durable.Delivery{delivery})
		},
	} {
		t.Run(name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := durable.Open(t.Context(), directory, durable.Config{})
			require.NoError(t, err)
			_, err = queue.SubmitBatch(t.Context(), []durable.Entry{{}})
			require.NoError(t, err)
			deliveries, err := queue.Receive(t.Context(), 1)
			require.NoError(t, err)
			_, err = queue.Cancel(t.Context(), durable.ID{})
			require.NoError(t, err)

			var failures []Failure
			canceled := &pool{queue: queue, config: Config{
				Handler: func(context.Context, durable.Delivery) error {
					assert.Fail(t, "the handler was called")
					return nil
				},
				OnFailure: func(_ context.Context, failure Failure) {
					failures = append(failures, failure)
				},
			}}
			require.NoError(t, pass(canceled, deliveries[0]))
			require.Len(t, failures, 1)
			assert.ErrorIs(t, failures[0].Err, ErrCanceled)
			assert.True(t, failures[0].Dropped)
			assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.Canceled)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}
