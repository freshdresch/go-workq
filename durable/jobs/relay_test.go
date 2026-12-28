package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
	"github.com/freshdresch/go-workq/durable/worker"
)

func TestOutboxJobWithWrappedDispatch(t *testing.T) {
	t.Parallel()
	queue := open(t, jobs.Config{})
	ran := collect(queue)
	kind, payload, err := jobs.Encode(&note{"from a row"})
	require.NoError(t, err)
	id := durable.ID{Producer: durable.ProducerID("orders"), Sequence: 7}
	planned := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	// The relay of durable/outbox submits its rows like this.
	_, err = queue.Durable().SubmitBatch(t.Context(), []durable.Entry{
		{ID: id, Codec: kind, Payload: payload, RunAt: planned.UTC()},
	})
	require.NoError(t, err)

	wrapped := 0
	queue.Durable().StopAdmission()
	require.NoError(t, worker.Run(t.Context(), queue.Durable(), worker.Config{
		Workers: 1,
		Handler: func(ctx context.Context, delivery durable.Delivery) error {
			wrapped++
			return queue.Dispatch(ctx, delivery)
		},
	}))
	assert.Equal(t, 1, wrapped)
	job, _ := ran.Load(id)
	want := jobs.Job[note]{
		ID: id, Attempt: 1, MaxAttempts: 25, ScheduledAt: planned, Args: note{"from a row"},
	}
	assert.Equal(t, want, job)
}

// openForRows opens a queue with the durability that a relay needs, and one kind with options.
func openForRows(t *testing.T, options jobs.KindOptions) *jobs.Queue {
	t.Helper()
	config := jobs.Config{OnFailure: jobs.LogFailures(slog.New(slog.DiscardHandler))}
	config.Store.Limits = []durable.Limit{{Name: "api", Starts: 1}, {Name: "free", Unlimited: true}}
	queue, err := jobs.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close()) })
	jobs.HandleWith(queue, func(context.Context, jobs.Job[note]) error { return nil }, options)
	handleNothing[list](queue)()
	return queue
}

// table is a source in memory. It calls empty once all rows are settled.
type table struct {
	rows    []durable.Entry
	settled []uint64
	empty   func()
	// fails is the error of the first read.
	fails error
}

func (s *table) Unsettled(_ context.Context, limit int) ([]durable.Entry, error) {
	if err := s.fails; err != nil {
		s.fails = nil
		return nil, err
	}
	return s.rows[:min(limit, len(s.rows))], nil
}

func (s *table) Settle(_ context.Context, results []outbox.Result) error {
	for _, result := range results {
		s.settled = append(s.settled, result.ID.Sequence)
	}
	s.rows = s.rows[len(results):]
	if len(s.rows) == 0 {
		s.empty()
	}
	return nil
}

func row(sequence uint64, kind string) durable.Entry {
	return durable.Entry{ID: durable.ID{Sequence: sequence}, Codec: kind, Payload: []byte("{}")}
}

func TestRelayOutboxHoldsBackUnknownKinds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openForRows(t, jobs.KindOptions{LimitName: "api"})
		all := []durable.Entry{
			row(1, "note"), row(2, "newer"), row(3, "note"), row(4, "newer"), row(5, "note"),
		}
		all[1].LimitName, all[4].LimitName = "free", "missing"
		all[3].Payload = make([]byte, 64<<10+1)
		source := &table{rows: slices.Clone(all), empty: t.FailNow}
		wake := make(chan struct{}, 1)
		wake <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		started := time.Now()
		var reports []string
		// The relay waits for each report, so the steps need no other synchronization.
		report := func(_ context.Context, problem outbox.Problem) {
			switch len(reports) {
			case 0:
				assert.Equal(t, []uint64{1}, source.settled)
				assert.Equal(t, all[1:], source.rows, "the rows of the caller stay unchanged")
			case 1:
				source.rows = slices.Clone(all) // The application makes row 1 unsettled again.
			case 2:
				assert.Equal(t, []uint64{1, 1}, source.settled)
				_, err := queue.Durable().SubmitBatch(t.Context(), all[1:2])
				assert.NoError(t, err)
			case 4:
				assert.Equal(t, []uint64{1, 1, 2, 3, 4}, source.settled, "the queue has the job of row 2")
				cancel()
			}
			var reason error
			for _, known := range []error{
				jobs.ErrUnknownKind, durable.ErrUnknownLimit, durable.ErrInvalidInput,
			} {
				if errors.Is(problem.Err, known) {
					reason = known
				}
			}
			at := time.Since(started)
			reports = append(reports, fmt.Sprint(at, problem.Kind, problem.ID.Sequence, reason))
		}
		config := outbox.Config{Source: source, OnProblem: report, BatchItems: 5, Wake: wake}
		require.NoError(t, queue.RelayOutbox(ctx, config))
		assert.Equal(t, []string{
			"0s no room 2 unknown kind of job", "1s no room 2 unknown kind of job",
			"2s no room 2 unknown kind of job", "3s refused 4 invalid input",
			"3s no room 5 unknown limit",
		}, reports)
	})
}

func TestCloseStopsAllRelays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openForRows(t, jobs.KindOptions{})
		reported, returned := make(chan error, 1), false
		config := outbox.Config{OnProblem: func(_ context.Context, problem outbox.Problem) {
			assert.Equal(t, outbox.ProblemReading, problem.Kind)
			reported <- problem.Err
			synctest.Wait() // Close waits for this report.
			returned = true
		}}
		assert.ErrorIs(t, queue.RelayOutbox(t.Context(), config), durable.ErrInvalidInput)
		finished, settled := make(chan error, 2), make(chan struct{})
		relay := func(source *table) {
			relayed := config
			relayed.Source = source
			go func() { finished <- queue.RelayOutbox(t.Context(), relayed) }()
		}
		relay(&table{rows: []durable.Entry{row(2, "note")}, empty: func() { close(settled) }})
		<-settled // Otherwise, Close could come before this relay.
		relay(&table{rows: []durable.Entry{row(1, "note")}, empty: func() {}, fails: errRefused})
		assert.ErrorIs(t, <-reported, errRefused)
		assert.Panics(t, handleNothing[custom](queue))
		assert.NoError(t, queue.Close())
		assert.True(t, returned)
		assert.NoError(t, errors.Join(<-finished, <-finished))
		assert.ErrorIs(t, queue.RelayOutbox(t.Context(), config), durable.ErrStopped)
	})
}

func TestRelayReadsAgainAfterAnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openForRows(t, jobs.KindOptions{})
		ctx, cancel := context.WithCancel(t.Context())
		source := &table{rows: []durable.Entry{row(1, "note")}, empty: cancel, fails: errRefused}
		var problems []outbox.Problem
		report := func(_ context.Context, problem outbox.Problem) {
			problems = append(problems, problem)
		}
		require.NoError(t, queue.RelayOutbox(ctx, outbox.Config{Source: source, OnProblem: report}))
		assert.Equal(t, []outbox.Problem{{Kind: outbox.ProblemReading, Err: errRefused}}, problems)
		assert.Equal(t, []uint64{1}, source.settled)
	})
}
