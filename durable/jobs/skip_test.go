package jobs_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/worker"
)

// TestSkipIfWaitingWithFreeWorkers has the numbers of the guide. The clock of the bubble makes them
// exact.
func TestSkipIfWaitingWithFreeWorkers(t *testing.T) {
	for name, test := range map[string]struct {
		options jobs.Options
		starts  int
		running int
		apart   time.Duration
	}{
		"alone":      {jobs.Options{}, 300, 5, 100 * time.Millisecond},
		"serial key": {jobs.Options{SerialKey: "report"}, 68, 1, 450 * time.Millisecond},
		"limit":      {jobs.Options{LimitName: "report"}, 4, 1, 10 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queue, err := jobs.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), jobs.Config{
					OnFailure: func(context.Context, worker.Failure) {},
					Store: durable.Config{Durability: durable.ProcessCrash, Limits: []durable.Limit{
						{Name: "report", Starts: 1, Per: 10 * time.Second, Burst: 1},
					}},
				})
				require.NoError(t, err)
				var mu sync.Mutex
				var starts []time.Time
				running, most := 0, 0
				jobs.Handle(queue, func(context.Context, jobs.Job[note]) error {
					mu.Lock()
					starts = append(starts, time.Now())
					running++
					most = max(most, running)
					mu.Unlock()
					time.Sleep(450 * time.Millisecond)
					mu.Lock()
					running--
					mu.Unlock()
					return nil
				})
				finished := make(chan error, 1)
				go func() { finished <- queue.Run(t.Context()) }()

				test.options.SkipIfWaiting = true
				var last time.Time
				for range 300 {
					last = time.Now()
					_, err := queue.SubmitWith(t.Context(), note{}, test.options)
					require.NoError(t, err)
					time.Sleep(100 * time.Millisecond)
				}
				time.Sleep(time.Minute)
				require.NoError(t, queue.Close())
				require.NoError(t, <-finished)

				assert.InDelta(t, test.starts, len(starts), 1)
				assert.Equal(t, test.running, most)
				assert.False(t, starts[len(starts)-1].Before(last), "the last change is lost")
				for index := range len(starts) - 1 {
					apart := starts[index+1].Sub(starts[index])
					assert.GreaterOrEqual(t, apart, test.apart)
				}
				t.Logf("%d starts, at most %d at once", len(starts), most)
			})
		})
	}
}
