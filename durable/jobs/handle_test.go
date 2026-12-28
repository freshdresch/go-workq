package jobs_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/outbox"
	"github.com/freshdresch/go-workq/durable/worker"
)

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

type memo struct {
	Text string `json:"text"`
}

func (memo) Kind() string { return "memo" }

func TestOnAttemptGetsEachRegisteredKind(t *testing.T) {
	t.Parallel()
	attempts := map[string]worker.Outcome{}
	queue := open(t, jobs.Config{
		Workers: 1,
		OnAttempt: func(_ context.Context, attempt worker.Attempt) {
			attempts[attempt.Delivery.Codec] = attempt.Outcome
		},
	})
	assert.Empty(t, queue.Kinds())
	jobs.Handle(queue, func(context.Context, jobs.Job[note]) error { return nil })
	jobs.Handle(queue, func(context.Context, jobs.Job[memo]) error { return jobs.Final(errRefused) })
	assert.Equal(t, []string{"memo", "note"}, queue.Kinds())
	for _, args := range []jobs.Args{note{}, memo{}} {
		_, err := queue.Submit(t.Context(), args)
		require.NoError(t, err)
	}
	drain(t, queue)
	assert.Equal(t, map[string]worker.Outcome{
		"note": worker.OutcomeAcknowledged, "memo": worker.OutcomeDead,
	}, attempts)
}

func TestOptionsOfKinds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ kind, own jobs.KindOptions }{
		{jobs.KindOptions{MaxAttempts: 3}, jobs.KindOptions{MaxAttempts: 4}},
		{jobs.KindOptions{Priority: 1}, jobs.KindOptions{Priority: -1}},
		{jobs.KindOptions{LimitName: "api"}, jobs.KindOptions{LimitName: "free"}},
		{jobs.KindOptions{FreeSerialKeyWhenDead: true}, jobs.KindOptions{FreeSerialKeyWhenDead: true}},
		{jobs.KindOptions{}, jobs.KindOptions{FreeSerialKeyWhenDead: true}},
	} {
		t.Run(fmt.Sprintf("%+v", tc.kind), func(t *testing.T) {
			t.Parallel()
			queue := openForRows(t, tc.kind)
			keyed := jobs.Options{SerialKey: "key"}
			own := keyed
			own.MaxAttempts, own.Priority = tc.own.MaxAttempts, tc.own.Priority
			own.LimitName, own.FreeSerialKeyWhenDead = tc.own.LimitName, tc.own.FreeSerialKeyWhenDead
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
						LimitName: record.LimitName, FreeSerialKeyWhenDead: record.FreeSerialKeyWhenDead,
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
