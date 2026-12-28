package jobs_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
)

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
		{jobs.Options{SerialKey: "a", FreeSerialKeyWhenDead: true},
			durable.Record{MaxAttempts: 25, Blocking: true, FreeSerialKeyWhenDead: true}},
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
				FreeSerialKeyWhenDead: record.FreeSerialKeyWhenDead,
			})
			if tc.want.DueAt.IsZero() {
				drain(t, queue)
				assert.Equal(t, len(stored), size(ran))
				assert.Zero(t, queue.Durable().Snapshot().Store.Counts.PendingItems)
			}
		})
	}
}

func TestScheduledAtIsTheRunAtOfAJob(t *testing.T) {
	t.Parallel()
	queue := open(t, jobs.Config{})
	ran := collect(queue)
	planned := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	want := map[durable.ID]time.Time{}
	for _, options := range []jobs.Options{{}, {RunAt: planned.UTC()}} {
		submission, err := queue.SubmitWith(t.Context(), note{"text"}, options)
		require.NoError(t, err)
		want[submission.ID] = options.RunAt
	}

	drain(t, queue)
	for id, at := range want {
		job, _ := ran.Load(id)
		scheduledAt := job.(jobs.Job[note]).ScheduledAt
		assert.True(t, at.Equal(scheduledAt), "%v, but %v", scheduledAt, at)
		assert.True(t, at.IsZero() || scheduledAt.Location() == time.Local)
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
