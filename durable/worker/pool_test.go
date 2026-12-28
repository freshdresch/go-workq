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
	for name, pass := range map[string]func(*testing.T, *pool, []durable.Delivery) error{
		"worker": func(t *testing.T, p *pool, deliveries []durable.Delivery) error {
			p.process(t.Context(), deliveries[0])
			return p.release(t.Context(), deliveries[1:])
		},
		"receiver after a stop": func(t *testing.T, p *pool, deliveries []durable.Delivery) error {
			previous := p.config.OnFailure
			p.config.OnFailure = func(ctx context.Context, failure Failure) {
				assert.Zero(t, p.queue.Snapshot().Delivery.Held, "it can be slow, so all are released")
				previous(ctx, failure)
			}
			return p.release(t.Context(), deliveries)
		},
	} {
		t.Run(name, func(t *testing.T) {
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := durable.Open(t.Context(), directory, durable.Config{})
			require.NoError(t, err)
			_, err = queue.SubmitBatch(t.Context(), []durable.Entry{{}, {ID: durable.ID{Sequence: 1}}})
			require.NoError(t, err)
			var deliveries []durable.Delivery
			for range 2 {
				received, err := queue.Receive(t.Context(), 1)
				require.NoError(t, err)
				deliveries = append(deliveries, received...)
			}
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
				OnAttempt: func(context.Context, Attempt) {
					assert.Fail(t, "OnAttempt was called without a call of the handler")
				},
			}}
			require.NoError(t, pass(t, canceled, deliveries))
			require.Len(t, failures, 1)
			assert.ErrorIs(t, failures[0].Err, ErrCanceled)
			assert.True(t, failures[0].Canceled)
			assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.Canceled)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

// canceledWhileRead is a context whose record is canceled right after the first call of Err.
type canceledWhileRead struct {
	context.Context
	cancel context.CancelCauseFunc
}

func (c canceledWhileRead) Err() error {
	defer c.cancel(ErrCanceled)
	return c.Context.Err()
}

func TestACancelAtTheEndOfAHandlerIsNoStop(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	assert.False(t, interruptedByStop(canceledWhileRead{ctx, cancel}))
}
