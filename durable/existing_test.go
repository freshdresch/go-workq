//go:build linux || darwin

package durable

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRepeatedEntriesAreNamedWithTheirState(t *testing.T) {
	for name, want := range map[string]StatusKind{
		"ready": StatusPending, "claimed": StatusPending, "scheduled": StatusPending,
		"dead": StatusDead, "acknowledged": StatusAcknowledged, "dropped": StatusDropped,
		"expired": StatusExpired,
	} {
		t.Run(name, func(t *testing.T) {
			config := retryConfig(t, 0, time.Hour)
			config.Runtime.SQLite.CheckpointInterval = 5 * time.Millisecond
			if name == "expired" {
				config.Retry.DeadRetention = time.Millisecond
			}
			queue, _ := openTestQueue(t, config)
			first, err := queue.SubmitBatch(t.Context(), []Entry{{}})
			require.NoError(t, err)
			assert.Equal(t, SubmitResult{Decision: Applied}, first)
			arrangeRecord(t, queue, name)

			waiting := Entry{ID: ID{Sequence: 3}, Codec: "same", SkipIfWaiting: true}
			equal := waiting
			equal.ID.Sequence = 4
			batch := []Entry{waiting, {}, {ID: ID{Sequence: 5}}, equal}
			result, err := queue.SubmitBatch(t.Context(), batch)
			require.NoError(t, err)
			assert.Equal(t, SubmitResult{
				Decision: Applied,
				Existing: []ExistingEntry{{Status: want}},
				Skipped:  []SkippedEntry{{ID: equal.ID, WaitingID: waiting.ID}},
			}, result)

			conflicting := Entry{ID: ID{Sequence: 5}, Payload: []byte("other")}
			result, err = queue.SubmitBatch(t.Context(), []Entry{{}, conflicting})
			assert.Equal(t, SubmitResult{Decision: NotApplied}, result)
			var about *RecordError
			require.ErrorAs(t, err, &about)
			assert.Equal(t, conflicting.ID, about.ID)
			assert.ErrorIs(t, about, ErrConflict)
		})
	}
}
