package jobs_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/worker"
)

var errRefused = errors.New("refused")

func TestMain(m *testing.M) {
	code := m.Run()
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	if bytes.Contains(stacks, []byte("go-workq/durable.(")) ||
		bytes.Contains(stacks, []byte("worker.(*pool)")) ||
		bytes.Contains(stacks, []byte("jobs.(*runStorer)")) {
		fmt.Fprintf(os.Stderr, "a goroutine outlived its queue:\n%s\n", stacks)
		code = 1
	}
	os.Exit(code)
}

type note struct {
	Text string `json:"text"`
}

func (note) Kind() string { return "note" }

type retryAtOnce struct{}

func (retryAtOnce) RetryDelay(durable.FailedAttempt) time.Duration { return 0 }

func openIn(t *testing.T, directory string, config jobs.Config) *jobs.Queue {
	t.Helper()
	if config.OnFailure == nil {
		config.OnFailure = func(context.Context, worker.Failure) {}
	}
	config.Store.Durability = durable.ProcessCrash
	queue, err := jobs.Open(t.Context(), directory, config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close() })
	return queue
}

func open(t *testing.T, config jobs.Config) *jobs.Queue {
	t.Helper()
	return openIn(t, filepath.Join(t.TempDir(), "queue"), config)
}

// collect registers a function that records the jobs, for use after drain.
func collect(queue *jobs.Queue) *sync.Map {
	var ran sync.Map
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[note]) error {
		if _, again := ran.LoadOrStore(job.ID, job); again {
			return jobs.Final(errors.New("ran twice"))
		}
		return nil
	})
	return &ran
}

func drain(t *testing.T, queue *jobs.Queue) {
	t.Helper()
	queue.Durable().StopAdmission()
	require.NoError(t, queue.Run(t.Context()))
}

func size(ran *sync.Map) int {
	count := 0
	ran.Range(func(any, any) bool { count++; return true })
	return count
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	require.Eventually(t, condition, time.Minute, time.Millisecond)
}

func TestCloseDuringRunAndSubmit(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	queue := openIn(t, directory, jobs.Config{StopTimeout: time.Millisecond})
	running := make(chan struct{}, 16)
	jobs.Handle(queue, func(ctx context.Context, _ jobs.Job[note]) error {
		running <- struct{}{}
		<-ctx.Done()
		return context.Cause(ctx)
	})
	finished := make(chan error, 1)
	go func() { finished <- queue.Run(t.Context()) }()
	var submitters, closers sync.WaitGroup
	var stored atomic.Int64
	for range 4 {
		submitters.Go(func() {
			for {
				submission, err := queue.Submit(t.Context(), note{})
				if err != nil {
					assert.ErrorIs(t, err, durable.ErrStopped)
					assert.Equal(t, durable.NotApplied, submission.Decision)
					return
				}
				stored.Add(1)
			}
		})
	}
	<-running
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	assert.ErrorIs(t, queue.Run(canceled), jobs.ErrRunning)
	for range 2 {
		closers.Go(func() { assert.NoError(t, queue.Close()) })
	}
	closers.Wait()
	submitters.Wait()
	require.NoError(t, <-finished)
	assert.NoError(t, queue.Close())
	assert.ErrorIs(t, queue.Run(t.Context()), durable.ErrStopped)

	inspection, err := durable.Inspect(t.Context(), directory, nil)
	require.NoError(t, err)
	assert.Equal(t, durable.Count(stored.Load()), inspection.Store.Counts.PendingItems)
	assert.Zero(t, inspection.Store.Retries, "an interrupted attempt does not count")
}

func TestCloseWithoutRunAndAfterCanceledOne(t *testing.T) {
	t.Parallel()
	assert.NoError(t, open(t, jobs.Config{}).Close())
	queue := open(t, jobs.Config{})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for range 2 {
		require.NoError(t, queue.Run(canceled), "one after the other is allowed")
	}
	assert.NoError(t, queue.Close())
}

func TestOpenRefusesUnsuitableConfigAndStores(t *testing.T) {
	t.Parallel()
	valid := jobs.Config{OnFailure: jobs.LogFailures(slog.New(slog.DiscardHandler))}
	valid.Store.Durability = durable.ProcessCrash
	noFailures, noWorkers, manyWorkers, noDeliveries := valid, valid, valid, valid
	one, forever := valid, valid
	noFailures.OnFailure = nil
	noWorkers.Workers, manyWorkers.Workers = -1, math.MaxInt
	noDeliveries.Store.Deliveries = -1
	one.Store.Policy.MaxProducers = 1
	forever.Store.ReceiptRetention = -1
	directory := filepath.Join(t.TempDir(), "queue")
	for _, config := range []jobs.Config{
		noFailures, noWorkers, manyWorkers, noDeliveries, one, forever,
	} {
		_, err := jobs.Open(t.Context(), directory, config)
		assert.ErrorIs(t, err, durable.ErrInvalidInput)
		assert.NoDirExists(t, directory)
	}

	for _, tc := range []struct {
		want   error
		config durable.Config
	}{
		{durable.ErrInvalidInput, durable.Config{ReceiptRetention: -1}},
		{durable.ErrInvalidInput, durable.Config{Policy: durable.Policy{MaxProducers: 1}}},
	} {
		directory := filepath.Join(t.TempDir(), "queue")
		tc.config.Durability = durable.ProcessCrash
		store, err := durable.Open(t.Context(), directory, tc.config)
		require.NoError(t, err)
		require.NoError(t, store.Close(t.Context()))
		_, err = jobs.Open(t.Context(), directory, valid)
		assert.ErrorIs(t, err, tc.want)
	}

	for _, options := range []jobs.Options{{}, {Key: "key"}} {
		directory := filepath.Join(t.TempDir(), "queue")
		queue := openIn(t, directory, jobs.Config{})
		collect(queue)
		submission, err := queue.SubmitWith(t.Context(), note{}, options)
		require.NoError(t, err)
		_, err = queue.Durable().RetireThrough(t.Context(), submission.ID.Producer, 0)
		require.NoError(t, err)
		require.NoError(t, queue.Close())
		_, err = jobs.Open(t.Context(), directory, valid)
		assert.ErrorIs(t, err, durable.ErrRetired)
	}
}

func TestOpenNamesTheWorkersThatNeedRoom(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := jobs.Config{OnFailure: jobs.LogFailures(slog.New(slog.DiscardHandler))}
	config.Store.Policy.MaxPayload = 32 << 20
	for _, workers := range []int{0, 5000, math.MaxInt} {
		config.Workers = workers
		_, err := jobs.Open(t.Context(), directory, config)
		require.ErrorIs(t, err, durable.ErrInvalidInput)
		assert.ErrorContains(t, err, fmt.Sprintf("room for %d workers: ", cmp.Or(workers, 16)))
	}

	config.Workers, config.Store.Deliveries = 1, 5000
	_, err := jobs.Open(t.Context(), directory, config)
	require.ErrorIs(t, err, durable.ErrInvalidInput)
	assert.NotContains(t, err.Error(), "workers", "the caller chose the deliveries")

	config = jobs.Config{OnFailure: config.OnFailure}
	config.Store.Policy.DatabaseLimit = 1
	_, err = jobs.Open(t.Context(), directory, config)
	require.ErrorIs(t, err, durable.ErrInvalidInput)
	assert.NotContains(t, err.Error(), "workers", "another mistake")
}

func TestDefaultWorkersAndTimeouts(t *testing.T) {
	t.Parallel()
	const workers = 16
	largest := note{strings.Repeat("x", 64<<10-len(`{"text":""}`))}
	for _, timeout := range []time.Duration{0, -1} {
		queue := open(t, jobs.Config{Timeout: timeout, StopTimeout: -1})
		var arrived sync.WaitGroup
		arrived.Add(workers)
		jobs.Handle(queue, func(ctx context.Context, _ jobs.Job[note]) error {
			arrived.Done()
			arrived.Wait()
			deadline, limited := ctx.Deadline()
			assert.Equal(t, timeout == 0, limited)
			if limited {
				assert.WithinDuration(t, time.Now().Add(time.Minute), deadline, 30*time.Second)
			}
			return nil
		})
		for range workers {
			_, err := queue.Submit(t.Context(), largest)
			require.NoError(t, err)
		}
		drain(t, queue)
	}
}

func TestAllWorkersAreBusy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		workers    int
		maxPayload durable.Bytes
	}{{0, 2 << 20}, {100, 64 << 10}, {300, 1 << 10}} {
		t.Run(fmt.Sprint(tc.workers), func(t *testing.T) {
			t.Parallel()
			config := jobs.Config{Workers: tc.workers}
			config.Store.Policy.MaxPayload = tc.maxPayload
			queue := open(t, config)
			workers := cmp.Or(tc.workers, 16)
			var busy atomic.Int32
			release := make(chan struct{})
			jobs.Handle(queue, func(context.Context, jobs.Job[note]) error {
				busy.Add(1)
				<-release
				return nil
			})
			largest := note{strings.Repeat("x", int(tc.maxPayload)-len(`{"text":""}`))}
			for range workers + 1 {
				_, err := queue.Submit(t.Context(), largest)
				require.NoError(t, err)
			}
			queue.Durable().StopAdmission()
			finished := make(chan error, 1)
			go func() { finished <- queue.Run(t.Context()) }()
			assert.Eventually(t, func() bool { return int(busy.Load()) == workers },
				20*time.Second, time.Millisecond)
			close(release)
			require.NoError(t, <-finished)
		})
	}

	config := jobs.Config{OnFailure: func(context.Context, worker.Failure) {}}
	config.Store.Policy.MaxPayload = 16 << 20
	_, err := jobs.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	assert.ErrorIs(t, err, durable.ErrInvalidInput)
}

func TestLogFailures(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	config := jobs.Config{
		Workers: 1, StopTimeout: time.Nanosecond,
		OnFailure: jobs.LogFailures(slog.New(slog.NewTextHandler(&output, nil))),
	}
	config.Store.Retry.Policy = retryAtOnce{}
	queue := open(t, config)
	ctx, cancel := context.WithCancel(t.Context())
	jobs.Handle(queue, func(ctx context.Context, job jobs.Job[note]) error {
		switch job.Args.Text {
		case "final":
			return jobs.Final(errRefused)
		case "snooze":
			return jobs.Snooze(time.Hour)
		case "panic":
			panic(jobs.Final(errRefused))
		case "cancel":
			_, err := queue.Durable().Cancel(ctx, job.ID)
			assert.NoError(t, err)
			return errRefused
		}
		if job.Attempt == 2 {
			cancel()
			<-ctx.Done()
		}
		return errRefused
	})
	ids := make(map[string]durable.ID)
	for _, text := range []string{"final", "snooze", "panic", "cancel", "retry"} {
		options := jobs.Options{MaxAttempts: 2}
		if text == "panic" {
			options.MaxAttempts = 1
		}
		submission, err := queue.SubmitWith(t.Context(), note{text}, options)
		require.NoError(t, err)
		ids[text] = submission.ID
	}
	require.NoError(t, queue.Run(ctx))
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	require.Len(t, lines, 5)
	for index, want := range []string{
		fmt.Sprintf("kind=note id=%s attempt=1 err=refused dead=true", ids["final"]),
		fmt.Sprintf("kind=note id=%s attempt=1 err=\"panic: refused\" stack=", ids["panic"]),
		fmt.Sprintf("canceled\" kind=note id=%s attempt=1 err=refused", ids["cancel"]),
		fmt.Sprintf("kind=note id=%s attempt=1 err=refused retry_at=", ids["retry"]),
		fmt.Sprintf("a stop\" kind=note id=%s attempt=2 err=refused", ids["retry"]),
	} {
		assert.Contains(t, lines[index], want)
	}
	assert.Panics(t, func() { jobs.LogFailures(nil) })
}
