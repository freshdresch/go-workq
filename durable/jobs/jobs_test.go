package jobs_test

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
	"github.com/freshdresch/go-workq/durable/worker"
)

var errRefused = errors.New("refused")

func TestMain(m *testing.M) {
	code := m.Run()
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	if bytes.Contains(stacks, []byte("go-workq/durable.(")) ||
		bytes.Contains(stacks, []byte("worker.(*pool)")) {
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

// cancelAtEveryMoment submits once without a time limit, and then with ever longer ones, at least
// 50 times, until a call ends before its limit.
func cancelAtEveryMoment(t *testing.T, submit func(ctx context.Context, moment int)) {
	t.Helper()
	submit(t.Context(), -1)
	for moment := 0; ; moment++ {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(moment)*20*time.Microsecond)
		submit(ctx, moment)
		ended := ctx.Err() != nil
		cancel()
		if !ended && moment >= 50 {
			return
		}
	}
}

func TestCancelAtEveryMoment(t *testing.T) {
	t.Parallel()
	due := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	for _, tc := range []struct {
		options jobs.Options
		want    durable.Record
	}{
		{jobs.Options{}, durable.Record{MaxAttempts: 25}},
		{jobs.Options{Key: "key"}, durable.Record{MaxAttempts: 25}},
		{jobs.Options{MaxAttempts: 3}, durable.Record{MaxAttempts: 3}},
		{jobs.Options{Priority: 1}, durable.Record{MaxAttempts: 25, Priority: 1}},
		{jobs.Options{RunAt: due}, durable.Record{MaxAttempts: 25, DueAt: due}},
		{jobs.Options{SerialKey: "a"}, durable.Record{MaxAttempts: 25, Blocking: true}},
		{jobs.Options{SerialKey: "a", LeaveKeyWhenDead: true},
			durable.Record{MaxAttempts: 25, Blocking: true, LeaveKeyWhenDead: true}},
		{jobs.Options{LimitName: "api"}, durable.Record{MaxAttempts: 25, LimitName: "api"}},
		{jobs.Options{SkipIfWaiting: true}, durable.Record{MaxAttempts: 25}},
	} {
		t.Run(fmt.Sprintf("%+v", tc.options), func(t *testing.T) {
			t.Parallel()
			limits := []durable.Limit{{Name: "api", MaxRunning: 1}}
			queue := open(t, jobs.Config{Store: durable.Config{Limits: limits}})
			ran := collect(queue)
			var stored []jobs.Submission
			cancelAtEveryMoment(t, func(ctx context.Context, moment int) {
				options := tc.options
				if options.Key != "" {
					options.Key += fmt.Sprint(moment)
				}
				submission, err := queue.SubmitWith(ctx, note{"text"}, options)
				if moment == 0 {
					assert.Error(t, err, "the context had ended before the call")
				}
				if err != nil {
					assert.ErrorIs(t, err, context.DeadlineExceeded)
					assert.Equal(t, 1, strings.Count(err.Error(), "deadline"))
					assert.Equal(t, durable.NotApplied, submission.Decision)
					_, err = queue.Durable().LookupRecord(t.Context(), submission.ID)
					assert.ErrorIs(t, err, durable.ErrNotFound)
					return
				}
				assert.Equal(t, durable.Applied, submission.Decision)
				if submission.Skipped != nil {
					assert.Equal(t, stored[0].ID, submission.Skipped.WaitingID)
					assert.True(t, options.SkipIfWaiting)
					return
				}
				assert.Equal(t, submission.ID, submission.Entry.ID)
				stored = append(stored, submission)
			})
			require.NotEmpty(t, stored)
			record, err := queue.Durable().LookupRecord(t.Context(), stored[0].ID)
			require.NoError(t, err)
			assert.True(t, record.DueAt.Equal(tc.want.DueAt))
			assert.Equal(t, tc.want, durable.Record{
				MaxAttempts: record.MaxAttempts, Priority: record.Priority, Blocking: record.Blocking,
				DueAt: tc.want.DueAt, LimitName: record.LimitName,
				LeaveKeyWhenDead: record.LeaveKeyWhenDead,
			})
			if tc.want.DueAt.IsZero() {
				drain(t, queue)
				assert.Equal(t, len(stored), size(ran))
				assert.Zero(t, queue.Durable().Snapshot().Store.Counts.PendingItems)
			}
		})
	}
}

func TestCanceledSubmissionsRunOnce(t *testing.T) {
	t.Parallel()
	config := jobs.Config{}
	config.Store.ReceiptRetention = time.Millisecond
	var err error
	config.Store.Runtime, err = durable.DefaultRuntime(config.Store.Policy)
	require.NoError(t, err)
	config.Store.Runtime.SQLite.CheckpointInterval = time.Millisecond
	queue := open(t, config)
	ran := make(chan string, 1<<16)
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[note]) error {
		ran <- job.Args.Text
		return nil
	})
	finished := make(chan error, 1)
	go func() { finished <- queue.Run(t.Context()) }()
	var stored []string
	for round := range 5 {
		cancelAtEveryMoment(t, func(ctx context.Context, moment int) {
			text := fmt.Sprint(round, "/", moment)
			submission, err := queue.SubmitWith(ctx, note{text}, jobs.Options{Key: text})
			assert.NotEqual(t, durable.Unknown, submission.Decision)
			if err == nil {
				stored = append(stored, text)
			}
		})
	}
	queue.Durable().StopAdmission()
	require.NoError(t, <-finished)
	close(ran)
	var texts []string
	for text := range ran {
		texts = append(texts, text)
	}
	assert.ElementsMatch(t, stored, texts)
}

// TestCancelWhileStoreIsBlocked ends the context of a submission that cannot have an answer yet.
func TestCancelWhileStoreIsBlocked(t *testing.T) {
	t.Parallel()
	errCause := errors.New("client left")
	for name, tc := range map[string]struct {
		commands, items durable.Count
		want            error
		decision        durable.Decision
	}{
		"answer":     {2, 2, nil, durable.Applied},
		"full pool":  {1, 2, nil, durable.Applied},
		"refusal":    {2, 1, durable.ErrCapacity, durable.NotApplied},
		"time limit": {2, 2, context.DeadlineExceeded, durable.Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			var config jobs.Config
			var err error
			config.Store.Policy.MaxPendingItems = tc.items
			config.Store.Runtime, err = durable.DefaultRuntime(config.Store.Policy)
			require.NoError(t, err)
			config.Store.Runtime.SQLite.BusyTimeout = time.Minute
			config.Store.Runtime.Ordinary.Commands = tc.commands
			queue := openIn(t, directory, config)
			ran := collect(queue)
			other, err := sql.Open("sqlite3", filepath.Join(directory, "queue.sqlite3"))
			require.NoError(t, err)
			defer func() { assert.NoError(t, other.Close()) }()
			other.SetMaxOpenConns(1)
			_, err = other.ExecContext(t.Context(), "BEGIN IMMEDIATE")
			require.NoError(t, err)

			blocker, finished := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := queue.Submit(t.Context(), note{})
				blocker <- err
			}()
			eventually(t, func() bool { return queue.Durable().Snapshot().CurrentGroup.Commands == 1 })
			ctx, cancel := context.WithCancelCause(t.Context())
			var submission jobs.Submission
			go func() {
				var err error
				submission, err = queue.Submit(ctx, note{})
				finished <- err
			}()
			eventually(t, func() bool {
				ordinary := queue.Durable().Snapshot().Ordinary
				return uint64(ordinary.Commands)+ordinary.Waiters == 2
			})
			cancel(errCause)
			if tc.decision == durable.Unknown {
				eventually(t, func() bool { return len(finished) == 1 })
			}
			_, err = other.ExecContext(t.Context(), "ROLLBACK")
			require.NoError(t, err)
			err = <-finished
			require.NoError(t, <-blocker, "a context that lives has no time limit")
			assert.Equal(t, tc.decision, submission.Decision)
			if tc.want == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tc.want)
				assert.ErrorIs(t, err, errCause)
			}

			if tc.decision == durable.Unknown {
				entries := []durable.Entry{submission.Entry}
				_, err = queue.Durable().SubmitBatch(t.Context(), entries)
				require.NoError(t, err)
			}
			drain(t, queue)
			_, found := ran.Load(submission.ID)
			assert.Equal(t, tc.decision != durable.NotApplied, found)
			assert.Zero(t, queue.Durable().Snapshot().Store.Retries.Dead, "no job ran twice")
		})
	}
}

func TestSessionsUseDifferentIDs(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	var ids []durable.ID
	for range 2 {
		queue := openIn(t, directory, jobs.Config{})
		ran := collect(queue)
		submission, err := queue.Submit(t.Context(), note{"same"})
		require.NoError(t, err)
		ids = append(ids, submission.ID)
		drain(t, queue)
		assert.Equal(t, 1, size(ran), "the job of each session runs")
		require.NoError(t, queue.Close())
	}
	assert.NotEqual(t, ids[0], ids[1])
}

type embedding struct{ note }

type copied struct{}

func (copied) Kind() string { return "note" }

type nameless struct{}

func (nameless) Kind() string { return "" }

type list []int

func (list) Kind() string { return "list" }

// custom encodes itself only through a pointer.
type custom struct{ err, panics error }

func (custom) Kind() string { return "custom" }

func (c *custom) MarshalJSON() ([]byte, error) {
	if c.panics != nil {
		panic(c.panics)
	}
	return []byte(`{}`), c.err
}

func TestSubmitRefusesBadArgs(t *testing.T) {
	t.Parallel()
	queue := open(t, jobs.Config{})
	ran := collect(queue)
	jobs.Handle(queue, func(context.Context, jobs.Job[list]) error { return nil })
	jobs.Handle(queue, func(context.Context, jobs.Job[custom]) error { return nil })
	for name, tc := range map[string]struct {
		args jobs.Args
		want error
	}{
		"nil":           {nil, durable.ErrInvalidInput},
		"nil pointer":   {(*note)(nil), durable.ErrInvalidInput},
		"null":          {list(nil), durable.ErrInvalidInput},
		"unknown":       {long{}, jobs.ErrUnknownKind},
		"empty kind":    {nameless{}, durable.ErrInvalidInput},
		"embedded kind": {embedding{}, durable.ErrInvalidInput},
		"copied kind":   {&copied{}, durable.ErrInvalidInput},
		"bad encoding":  {custom{err: errRefused}, errRefused},
		"too large":     {note{strings.Repeat("x", 64<<10)}, durable.ErrInvalidInput},
	} {
		submission, err := queue.Submit(t.Context(), tc.args)
		assert.ErrorIs(t, err, tc.want, name)
		assert.Equal(t, durable.NotApplied, submission.Decision, name)
		batch, err := queue.SubmitBatch(t.Context(), []jobs.Request{{Args: note{}}, {Args: tc.args}})
		assert.ErrorIs(t, err, tc.want, name)
		require.Len(t, batch, 2)
		assert.Equal(t, durable.NotApplied, batch[0].Decision, name)
	}
	assert.PanicsWithValue(t, errRefused, func() {
		_, _ = queue.Submit(t.Context(), custom{panics: errRefused})
	})

	batch, err := queue.SubmitBatch(t.Context(), []jobs.Request{
		{Args: &note{"a"}, Options: jobs.Options{SkipIfWaiting: true}}, {Args: note{"b"}},
		{Args: note{"a"}, Options: jobs.Options{SkipIfWaiting: true}},
	})
	require.NoError(t, err)
	assert.Nil(t, batch[1].Skipped)
	require.NotNil(t, batch[2].Skipped)
	assert.Equal(t, batch[0].ID, batch[2].Skipped.WaitingID)
	drain(t, queue)
	assert.Equal(t, 2, size(ran))
	first, _ := ran.Load(batch[0].ID)
	want := jobs.Job[note]{ID: batch[0].ID, Attempt: 1, MaxAttempts: 25, Args: note{"a"}}
	assert.Equal(t, want, first)
}

type hidden struct{ secret int }

func (h hidden) Kind() string { return fmt.Sprint("hidden", h.secret > 0) }

type missing struct{ *WelcomeEmail }

type base struct{ Text string }

type Base struct{ Text string }

type hiddenPointer struct {
	*base
	Text string
}

func (hiddenPointer) Kind() string { return "hidden pointer" }

type tagged struct {
	Text string `json:"-"`
}

func (tagged) Kind() string { return "tagged" }

type embedsPointer struct{ *Base }

func (embedsPointer) Kind() string { return "embeds pointer" }

type embedsOptional struct {
	base `json:"base,omitzero"`
}

func (embedsOptional) Kind() string { return "embeds optional" }

// partly holds a value that encodes itself, but not while it is zero.
type partly struct{ Inner brittle }

func (partly) Kind() string { return "partly" }

type blank struct{ _ int }

func (blank) Kind() string { return "blank" }

type optional struct {
	Text   string `json:"text,omitempty"`
	secret int
}

func (o optional) Kind() string { return fmt.Sprint("optional", o.secret) }

// brittle encodes itself, but not its zero value.
type brittle struct{ inner *note }

func (brittle) Kind() string { return "brittle" }

func (b brittle) MarshalText() ([]byte, error) { return []byte(b.inner.Text), nil }

type long struct{}

func (long) Kind() string { return strings.Repeat("k", 65) }

func handleNothing[T jobs.Args](queue *jobs.Queue) func() {
	return func() { jobs.Handle(queue, func(context.Context, jobs.Job[T]) error { return nil }) }
}

func TestHandlePanicsForMistakes(t *testing.T) {
	t.Parallel()
	queue, ran, closed := open(t, jobs.Config{}), open(t, jobs.Config{}), open(t, jobs.Config{})
	collect(queue)
	drain(t, ran)
	require.NoError(t, closed.Close())
	handleWith := func(options jobs.KindOptions) func() {
		nothing := func(context.Context, jobs.Job[list]) error { return nil }
		return func() { jobs.HandleWith(queue, nothing, options) }
	}
	for text, handle := range map[string]func(){
		"is empty":                       handleNothing[nameless](queue),
		"MaxCodec of 64":                 handleNothing[long](queue),
		"already has a function":         handleNothing[copied](queue),
		"the pointer *jobs_test":         handleNothing[*list](queue),
		"all fields of jobs_test.hidden": handleNothing[hidden](queue),
		"all fields of jobs_test.tagged": handleNothing[tagged](queue),
		"pointer to an unexported":       handleNothing[hiddenPointer](queue),
		"embedded nil pointer":           handleNothing[missing](queue),
		"with the interface":             handleNothing[jobs.Args](queue),
		"a nil function":                 func() { jobs.Handle[list](queue, nil) },
		`"list" with limit "m"`:          handleWith(jobs.KindOptions{LimitName: "m"}),
		`"list" with unknown Pr`:         handleWith(jobs.KindOptions{Priority: 2}),
		"unknown Priority(-2)":           handleWith(jobs.KindOptions{Priority: -2}),
		"after Run":                      handleNothing[list](ran),
		"after Close":                    handleNothing[list](closed),
	} {
		func() {
			defer func() { assert.Contains(t, fmt.Sprint(recover()), text) }()
			handle()
		}()
	}
	for _, handle := range []func(){
		handleNothing[blank](queue), handleNothing[optional](queue), handleNothing[brittle](queue),
		handleNothing[embedsPointer](queue), handleNothing[embedsOptional](queue),
		handleNothing[partly](queue),
	} {
		assert.NotPanics(t, handle)
	}
}

func TestBadDeliveriesFailAndStay(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	errs := make(map[uint64]error)
	queue := open(t, jobs.Config{
		Workers: 1,
		OnFailure: func(_ context.Context, failure worker.Failure) {
			assert.False(t, failure.Result.Dead)
			errs[failure.Delivery.ID.Sequence] = failure.Err
			if len(errs) == 3 {
				cancel()
			}
		},
	})
	ran := collect(queue)
	_, err := queue.Durable().SubmitBatch(t.Context(), []durable.Entry{
		{ID: durable.ID{Sequence: 1}, Codec: "newer", Payload: []byte("{}")},
		{ID: durable.ID{Sequence: 2}, Codec: "note", Payload: []byte("{")},
		{ID: durable.ID{Sequence: 3}, Codec: "note", Payload: []byte(" null\n")},
	})
	require.NoError(t, err)
	require.NoError(t, queue.Run(ctx))
	assert.ErrorIs(t, errs[1], jobs.ErrUnknownKind)
	var syntax *json.SyntaxError
	assert.ErrorAs(t, errs[2], &syntax)
	assert.ErrorContains(t, errs[3], "null")
	assert.Zero(t, size(ran))
}

func TestKeysMakeSubmissionsRepeatable(t *testing.T) {
	t.Parallel()
	config := jobs.Config{}
	config.Store.Retry.Policy = retryAtOnce{}
	queue := open(t, config)
	var children atomic.Int32
	jobs.Handle(queue, func(context.Context, jobs.Job[list]) error {
		children.Add(1)
		return nil
	})
	jobs.Handle(queue, func(ctx context.Context, job jobs.Job[note]) error {
		for _, options := range []jobs.Options{{Key: job.ID.String() + "/child"}, {}} {
			if _, err := queue.SubmitWith(ctx, list{1}, options); err != nil {
				return err
			}
		}
		if job.Attempt < 3 {
			return errRefused
		}
		queue.Durable().StopAdmission()
		return nil
	})
	key := jobs.Options{Key: "order-123"}
	first, err := queue.SubmitWith(t.Context(), note{"a"}, key)
	require.NoError(t, err)
	again, err := queue.SubmitWith(t.Context(), note{"a"}, key)
	require.NoError(t, err)
	assert.Equal(t, durable.StatusPending, again.Existing.Status)
	assert.Nil(t, first.Existing)
	again.Existing = nil
	assert.Equal(t, first, again)
	batch, err := queue.SubmitBatch(t.Context(), []jobs.Request{{Args: list{}}, {note{"a"}, key}})
	require.NoError(t, err)
	assert.Nil(t, batch[0].Existing)
	assert.Equal(t, first.ID, batch[1].Existing.ID)
	other, err := queue.SubmitWith(t.Context(), note{"b"}, key)
	assert.ErrorIs(t, err, durable.ErrConflict)
	assert.ErrorContains(t, err, `job of kind "note" with key "order-123"`)
	assert.Equal(t, durable.NotApplied, other.Decision)
	_, err = queue.SubmitBatch(t.Context(), []jobs.Request{{Args: list{}}, {note{"b"}, key}})
	assert.ErrorContains(t, err, `job 1 of kind "note" with key "order-123"`)
	require.NoError(t, queue.Run(t.Context()))
	assert.Equal(t, int32(1+1+3), children.Load(), "one in the batch, one with a key, and one "+
		"for each attempt without")

	assert.Equal(t, first.ID, jobs.KeyID("note", "order-123"))
	statuses, err := queue.Durable().Lookup(t.Context(), []durable.ID{jobs.KeyID("note", "order-123")})
	require.NoError(t, err)
	assert.Equal(t, durable.StatusAcknowledged, statuses[0].Kind)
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
	noFailures, noWorkers, v1, v3, one, forever := valid, valid, valid, valid, valid, valid
	noFailures.OnFailure = nil
	noWorkers.Workers = -1
	v1.Store.Policy.Format, v3.Store.Policy.Format = durable.FormatV1, "sqlite-wal-v3"
	one.Store.Policy.MaxProducers = 1
	forever.Store.ReceiptRetention = -1
	directory := filepath.Join(t.TempDir(), "queue")
	for _, config := range []jobs.Config{noFailures, noWorkers, v1, v3, one, forever} {
		_, err := jobs.Open(t.Context(), directory, config)
		assert.True(t, errors.Is(err, durable.ErrInvalidInput) || errors.Is(err, durable.ErrUnsupported))
		assert.NoDirExists(t, directory)
	}

	for _, tc := range []struct {
		want   error
		config durable.Config
	}{
		{durable.ErrInvalidInput, durable.Config{ReceiptRetention: -1}},
		{durable.ErrInvalidInput, durable.Config{Policy: durable.Policy{MaxProducers: 1}}},
		{durable.ErrConfigMismatch, durable.Config{Policy: durable.Policy{
			Format: durable.FormatV1, MaxPayload: 1, MaxPendingItems: 1, MaxPendingPayload: 1,
			MaxReceipts: 1, MaxProducers: 1, DatabaseLimit: 1 << 20,
		}}},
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

func TestOutboxJobWithWrappedDispatch(t *testing.T) {
	t.Parallel()
	queue := open(t, jobs.Config{})
	ran := collect(queue)
	kind, payload, err := jobs.Encode(&note{"from a row"})
	require.NoError(t, err)
	id := durable.ID{Producer: durable.ProducerID("orders"), Sequence: 7}
	// The relay of durable/outbox submits its rows like this.
	_, err = queue.Durable().SubmitBatch(t.Context(), []durable.Entry{
		{ID: id, Codec: kind, Payload: payload},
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
	want := jobs.Job[note]{ID: id, Attempt: 1, MaxAttempts: 25, Args: note{"from a row"}}
	assert.Equal(t, want, job)
}

// openForRows opens a queue with the durability that a relay needs, and one kind with choices.
func openForRows(t *testing.T, choices jobs.KindOptions) *jobs.Queue {
	t.Helper()
	config := jobs.Config{OnFailure: jobs.LogFailures(slog.New(slog.DiscardHandler))}
	config.Store.Limits = []durable.Limit{{Name: "api", Starts: 1}, {Name: "free", Unlimited: true}}
	queue, err := jobs.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close()) })
	jobs.HandleWith(queue, func(context.Context, jobs.Job[note]) error { return nil }, choices)
	handleNothing[list](queue)()
	return queue
}

// table is a source in memory. It calls empty once all rows are settled.
type table struct {
	rows    []durable.Entry
	settled []uint64
	empty   func()
}

func (s *table) Unsettled(_ context.Context, limit int) ([]durable.Entry, error) {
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

func TestChoicesOfKinds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ kind, own jobs.KindOptions }{
		{jobs.KindOptions{MaxAttempts: 3}, jobs.KindOptions{MaxAttempts: 4}},
		{jobs.KindOptions{Priority: 1}, jobs.KindOptions{Priority: -1}},
		{jobs.KindOptions{LimitName: "api"}, jobs.KindOptions{LimitName: "free"}},
		{jobs.KindOptions{LeaveKeyWhenDead: true}, jobs.KindOptions{LeaveKeyWhenDead: true}},
		{jobs.KindOptions{}, jobs.KindOptions{LeaveKeyWhenDead: true}},
	} {
		t.Run(fmt.Sprintf("%+v", tc.kind), func(t *testing.T) {
			t.Parallel()
			queue := openForRows(t, tc.kind)
			keyed := jobs.Options{SerialKey: "key"}
			own := keyed
			own.MaxAttempts, own.Priority = tc.own.MaxAttempts, tc.own.Priority
			own.LimitName, own.LeaveKeyWhenDead = tc.own.LimitName, tc.own.LeaveKeyWhenDead
			submissions, err := queue.SubmitBatch(t.Context(), []jobs.Request{
				{Args: note{}, Options: keyed},
				{Args: note{}, Options: own},
				{Args: list{}, Options: keyed},
			})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			second := submissions[1].Entry
			second.ID = durable.ID{Sequence: 1}
			rows := []durable.Entry{row(0, "note"), second, row(2, "list")}
			rows[0].SerialKey, rows[2].SerialKey = "key", "key"
			report := func(_ context.Context, problem outbox.Problem) {
				assert.NoError(t, problem.Err)
				cancel()
			}
			config := outbox.Config{Source: &table{rows: rows, empty: cancel}, OnProblem: report}
			require.NoError(t, queue.RelayOutbox(ctx, config))

			for index, want := range []jobs.KindOptions{tc.kind, tc.own, {}} {
				want.MaxAttempts = cmp.Or(want.MaxAttempts, 25)
				for _, id := range []durable.ID{submissions[index].ID, row(uint64(index), "").ID} {
					record, err := queue.Durable().LookupRecord(t.Context(), id)
					require.NoError(t, err)
					assert.Equal(t, want, jobs.KindOptions{
						MaxAttempts: record.MaxAttempts, Priority: record.Priority,
						LimitName: record.LimitName, LeaveKeyWhenDead: record.LeaveKeyWhenDead,
					}, "job %d", index)
				}
			}
		})
	}
}

func TestKindRefusesALimitThatOnlyTheStoreHas(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := jobs.Config{OnFailure: jobs.LogFailures(slog.New(slog.DiscardHandler))}
	config.Store.Limits = []durable.Limit{{Name: "old", Starts: 1}}
	queue, err := jobs.Open(t.Context(), directory, config)
	require.NoError(t, err)
	handleNothing[note](queue)()
	_, err = queue.SubmitWith(t.Context(), note{}, jobs.Options{LimitName: "old"})
	require.NoError(t, errors.Join(err, queue.Close()))

	config.Store.Limits = nil
	queue, err = jobs.Open(t.Context(), directory, config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close()) })
	require.Len(t, queue.Durable().Limits(), 1)
	assert.Panics(t, func() {
		nothing := func(context.Context, jobs.Job[note]) error { return nil }
		jobs.HandleWith(queue, nothing, jobs.KindOptions{LimitName: "old"})
	})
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
		wake, last := make(chan struct{}, 1), make(chan struct{})
		wake <- struct{}{}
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
				assert.Panics(t, handleNothing[custom](queue))
				close(last)
				synctest.Wait() // Close waits for this report.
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
		config := outbox.Config{OnProblem: report, BatchItems: 5, Wake: wake}
		assert.ErrorIs(t, queue.RelayOutbox(t.Context(), config), durable.ErrInvalidInput)
		finished := make(chan error, 2)
		for _, each := range []*table{source, {}} {
			relayed := config
			relayed.Source = each
			go func() { finished <- queue.RelayOutbox(t.Context(), relayed) }()
		}
		<-last
		assert.NoError(t, queue.Close())
		assert.Equal(t, []string{
			"0s no room 2 unknown kind of job", "1s no room 2 unknown kind of job",
			"2s no room 2 unknown kind of job", "3s refused 4 invalid input",
			"3s no room 5 unknown limit",
		}, reports)
		assert.NoError(t, errors.Join(<-finished, <-finished))
		assert.ErrorIs(t, queue.RelayOutbox(t.Context(), config), durable.ErrStopped)
	})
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
		}
		if job.Attempt == 2 {
			cancel()
			<-ctx.Done()
		}
		return errRefused
	})
	ids := make(map[string]durable.ID)
	for _, text := range []string{"final", "snooze", "panic", "retry"} {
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
	require.Len(t, lines, 4)
	for index, want := range []string{
		fmt.Sprintf("kind=note id=%s attempt=1 err=refused dead=true", ids["final"]),
		fmt.Sprintf("kind=note id=%s attempt=1 err=\"panic: refused\" stack=", ids["panic"]),
		fmt.Sprintf("kind=note id=%s attempt=1 err=refused retry_at=", ids["retry"]),
		fmt.Sprintf("a stop\" kind=note id=%s attempt=2 err=refused", ids["retry"]),
	} {
		assert.Contains(t, lines[index], want)
	}
	assert.Panics(t, func() { jobs.LogFailures(nil) })
}
