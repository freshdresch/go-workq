package jobs

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable/worker"
)

type numbered int

func (numbered) Kind() string { return "numbered" }

func TestDefaultsAndLargestSequence(t *testing.T) {
	t.Parallel()
	queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "queue"), Config{
		OnFailure: func(context.Context, worker.Failure) {},
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close()) })
	Handle(queue, func(context.Context, Job[numbered]) error { return nil })
	assert.Equal(t, 20*time.Second, queue.worker.StopTimeout)
	queue.ids.last.Store(math.MaxUint64 - 1)
	for _, want := range []uint64{math.MaxUint64, 0, 1} {
		submission, err := queue.Submit(t.Context(), numbered(1))
		require.NoError(t, err)
		// Stored IDs depend on both producers, so a change would break keys and add producers.
		producer := fmt.Sprintf("%x", submission.ID.Producer)
		assert.Equal(t, "d48f8045759965f8940812da294a8489", producer)
		assert.Equal(t, want, submission.ID.Sequence)
	}
	want := "ad8d7dd80e38255c61862bec5671b447/2129082619986830629"
	assert.Equal(t, want, KeyID("numbered", "order-123").String())
	assert.NotEqual(t, KeyID("a", "bc"), KeyID("ab", "c"))
}
