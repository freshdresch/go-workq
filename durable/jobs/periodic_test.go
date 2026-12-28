package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/worker"
)

// program is a store that a test opens again and again. The clock of a synctest bubble starts at a
// midnight, and lines has what happened, each with the minutes since then.
type program struct {
	t         *testing.T
	directory string
	began     time.Time
	config    jobs.Config
	// events has room for all that a test causes, so that no callback waits.
	events chan string
}

func newProgram(t *testing.T) *program {
	p := &program{
		t: t, directory: filepath.Join(t.TempDir(), "queue"), began: time.Now(),
		events: make(chan string, 1000),
	}
	p.config = jobs.Config{OnScheduleProblem: func(_ context.Context, problem jobs.ScheduleProblem) {
		reason := problem.Err
		for _, known := range []error{jobs.ErrSkippedRun, jobs.ErrStaleRun, durable.ErrCapacity} {
			if errors.Is(problem.Err, known) {
				reason = known
			}
		}
		if problem.Name != "" && !problem.ScheduledAt.IsZero() {
			assert.Equal(t, jobs.PeriodicID(problem.Name, problem.ScheduledAt), problem.ID)
		}
		p.note("%q of %q at %v: %v", problem.Name, problem.Kind, p.minute(problem.ScheduledAt), reason)
	}}
	p.config.Store.Retry.Policy = retryEachMinute{}
	return p
}

type retryEachMinute struct{}

func (retryEachMinute) RetryDelay(durable.FailedAttempt) time.Duration { return time.Minute }

func (p *program) minute(at time.Time) float64 { return at.Sub(p.began).Minutes() }

func (p *program) note(format string, values ...any) {
	p.events <- fmt.Sprintf("%v: ", p.minute(time.Now())) + fmt.Sprintf(format, values...)
}

// seen returns the events in order. A run and a report of the schedule at the same moment come from
// two goroutines in no fixed order, so it puts the report first.
func (p *program) seen() []string {
	synctest.Wait()
	var lines []string
	for range len(p.events) {
		line := <-p.events
		position := len(lines)
		for isReport(line) && position > 0 && isRunAtSameMoment(lines[position-1], line) {
			position--
		}
		lines = slices.Insert(lines, position, line)
	}
	return lines
}

func isReport(line string) bool { return strings.Contains(line, `: "`) }

func isRunAtSameMoment(earlier, line string) bool {
	moment, _, _ := strings.Cut(line, ": ")
	return strings.HasPrefix(earlier, moment+": ") && !isReport(earlier)
}

// start opens the store and runs it with what setup registers. The result stops it.
func (p *program) start(setup func(queue *jobs.Queue)) (*jobs.Queue, func()) {
	p.t.Helper()
	queue := openIn(p.t, p.directory, p.config)
	setup(queue)
	finished := make(chan error, 1)
	go func() { finished <- queue.Run(context.Background()) }()
	return queue, func() {
		assert.NoError(p.t, queue.Close())
		assert.NoError(p.t, <-finished)
	}
}

// notes registers a kind that notes each run and takes the time that its text says.
func (p *program) notes(queue *jobs.Queue) {
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[note]) error {
		p.note("run %v %s", p.minute(job.ScheduledAt), job.Args.Text)
		if length, err := time.ParseDuration(job.Args.Text); err == nil {
			time.Sleep(length)
		}
		if strings.HasPrefix(job.Args.Text, "fail") {
			return errRefused
		}
		if job.Args.Text == "snooze" {
			return jobs.Snooze(time.Minute)
		}
		return nil
	})
}

func (p *program) each(interval time.Duration, args jobs.Args, latestOnly bool) func(*jobs.Queue) {
	return func(queue *jobs.Queue) {
		p.notes(queue)
		queue.Schedule(jobs.Periodic{
			Name: "report", Times: jobs.Every(interval), Args: args, LatestOnly: latestOnly,
		})
	}
}

func TestScheduleAcrossRestartsAndCrashes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		var want []string
		for session := range 20 {
			queue, stop := p.start(p.each(time.Minute, note{"x"}, false))
			time.Sleep(time.Duration(session)*7*time.Second + time.Millisecond)
			if session%2 == 0 {
				stop()
				continue
			}
			synctest.Wait()
			queue.Durable().Abort(nil)
			assert.ErrorIs(t, queue.Close(), durable.ErrStopped)
		}
		for minute := 1; minute <= int(p.minute(time.Now())); minute++ {
			want = append(want, fmt.Sprintf("%d: run %d x", minute, minute))
		}
		assert.Equal(t, want, p.seen())
	})
}

func TestScheduleAfterADowntime(t *testing.T) {
	for name, tc := range map[string]struct {
		stop, start int // In minutes.
		want        []string
	}{
		"no time":        {10, 50, []string{"60: run 60 x", "120: run 120 x"}},
		"one time":       {10, 70, []string{"70: run 60 x", "120: run 120 x"}},
		"many times":     {10, 310, []string{"310: run 60 x", "360: run 360 x"}},
		"while one near": {40, 310, []string{"310: run 60 x", "310: run 120 x"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				p.config.Workers = 1
				_, stop := p.start(p.each(time.Hour, note{"x"}, false))
				time.Sleep(time.Duration(tc.stop) * time.Minute)
				stop()
				assert.Empty(t, p.seen(), "the first start runs nothing")
				time.Sleep(time.Duration(tc.start-tc.stop) * time.Minute)
				_, stop = p.start(p.each(time.Hour, note{"x"}, false))
				time.Sleep(2 * time.Hour)
				stop()
				assert.Equal(t, tc.want, p.seen()[:2])
			})
		})
	}
}

func TestStoredRunsFollowTheNewRelease(t *testing.T) {
	other := func(p *program, periodic jobs.Periodic) func(*jobs.Queue) {
		return func(queue *jobs.Queue) {
			p.notes(queue)
			jobs.Handle(queue, func(_ context.Context, job jobs.Job[list]) error {
				p.note("list %v %v", p.minute(job.ScheduledAt), job.Args)
				return nil
			})
			queue.Schedule(periodic)
		}
	}
	for name, tc := range map[string]struct {
		next jobs.Periodic
		// The old release stored the run of minute 60 and stopped at minute 10.
		start time.Duration
		want  []string
	}{
		"args": {jobs.Periodic{Name: "report", Times: jobs.Every(time.Hour), Args: note{"new"}},
			20 * time.Minute, []string{"60: run 60 new"}},
		"kind": {jobs.Periodic{Name: "report", Times: jobs.Every(time.Hour), Args: list{1}},
			20 * time.Minute, []string{"60: list 60 [1]"}},
		"times": {jobs.Periodic{Name: "report", Times: jobs.Every(40 * time.Minute), Args: note{"new"}},
			20 * time.Minute, []string{"40: run 40 new", `60: "report" of "note" at 60: stale run`}},
		"times of a late run": {
			jobs.Periodic{Name: "report", Times: jobs.Every(40 * time.Minute), Args: note{"new"}},
			70 * time.Minute, []string{"70: run 60 new"}},
		"name": {jobs.Periodic{Name: "renamed", Times: jobs.Every(time.Hour), Args: list{1}},
			70 * time.Minute, []string{`70: "" of "note" at 60: stale run`}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				_, stop := p.start(p.each(time.Hour, note{"old"}, false))
				time.Sleep(10 * time.Minute)
				stop()
				time.Sleep(tc.start - 10*time.Minute)
				_, stop = p.start(other(p, tc.next))
				time.Sleep(max(61*time.Minute-tc.start, time.Minute))
				stop()
				assert.Equal(t, tc.want, p.seen())
			})
		})
	}

	t.Run("no schedule and no callback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			p := newProgram(t)
			_, stop := p.start(p.each(time.Hour, note{"old"}, false))
			time.Sleep(time.Minute)
			stop()
			p.config.OnScheduleProblem = nil
			p.config.OnFailure = func(_ context.Context, failure worker.Failure) {
				p.note("failure %v", failure.Err)
			}
			queue, stop := p.start(func(*jobs.Queue) {})
			time.Sleep(time.Hour)
			synctest.Wait()
			assert.Zero(t, queue.Durable().Snapshot().Store.Counts.PendingItems)
			stop()
			assert.Empty(t, p.seen())
		})
	})
}

func TestARetryRunsAlthoughTheTimesChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		_, stop := p.start(p.each(time.Hour, note{"fail"}, false))
		time.Sleep(time.Hour + time.Second)
		stop()
		_, stop = p.start(p.each(7*time.Hour, note{"new"}, false))
		time.Sleep(time.Minute)
		stop()
		assert.Equal(t, []string{"60: run 60 fail", "61: run 60 new"}, p.seen())
	})
}

func TestSkippedTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		p.config.Workers = 1
		queue, stop := p.start(p.each(time.Minute, note{"x"}, false))
		_, err := queue.Submit(t.Context(), note{"5m30s"})
		require.NoError(t, err)
		time.Sleep(6*time.Minute + time.Second)
		stop()
		lines := p.seen()
		assert.Contains(t, lines[0], "5m30s")
		assert.Equal(t, `3: "report" of "note" at 3: skipped run`, lines[1])
		// Time 4 can be reported too, because run 2 is also late.
		runs := slices.DeleteFunc(lines[2:], func(line string) bool {
			return line == `5.5: "report" of "note" at 4: skipped run`
		})
		assert.Equal(t, []string{"5.5: run 1 x", "5.5: run 2 x", "6: run 6 x"}, runs)
	})
}

func TestATimeRightAfterASkippedOneRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		p.config.Workers = 1
		queue, stop := p.start(p.each(time.Second, note{"x"}, false))
		_, err := queue.Submit(t.Context(), note{"3.5s"})
		require.NoError(t, err)
		time.Sleep(4*time.Second + time.Millisecond)
		stop()

		lines := strings.Join(p.seen(), "\n") + "\n"
		third := p.minute(p.began.Add(3 * time.Second))
		fourth := p.minute(p.began.Add(4 * time.Second))
		assert.Contains(t, lines, fmt.Sprintf(" at %v: skipped run\n", third))
		assert.Contains(t, lines, fmt.Sprintf(": run %v x\n", fourth))
	})
}

func TestADroppedRunDoesNotStopItsSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		p.config.Store.Limits = []durable.Limit{{Name: "one", MaxRunning: 1}}
		queue, stop := p.start(func(queue *jobs.Queue) {
			jobs.HandleWith(queue, func(_ context.Context, job jobs.Job[note]) error {
				p.note("run %v", p.minute(job.ScheduledAt))
				time.Sleep(10 * time.Hour)
				return nil
			}, jobs.KindOptions{LimitName: "one"})
			queue.Schedule(jobs.Periodic{Name: "report", Times: jobs.Every(time.Hour), Args: note{}})
		})
		time.Sleep(3*time.Hour + time.Minute)
		_, err := queue.Durable().Drop(t.Context(), jobs.PeriodicID("report", p.began.Add(2*time.Hour)))
		require.NoError(t, err)
		_, err = queue.Durable().Drop(t.Context(), jobs.PeriodicID("report", p.began.Add(3*time.Hour)))
		require.NoError(t, err)
		time.Sleep(8 * time.Hour)
		stop()
		assert.Equal(t, []string{
			"60: run 60", `360: "report" of "note" at 360: skipped run`,
			`660: "report" of "note" at 420: skipped run`, "660: run 240",
		}, p.seen()[:4])
	})
}

func TestAFullQueueDelaysARun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		p.config.Store.Policy.MaxPendingItems = 1
		queue := openIn(t, p.directory, p.config)
		p.each(time.Second, note{"x"}, false)(queue)
		_, err := queue.Submit(t.Context(), note{"2.5s"})
		require.NoError(t, err)
		finished := make(chan error, 1)
		go func() { finished <- queue.Run(t.Context()) }()
		time.Sleep(3100 * time.Millisecond)
		require.NoError(t, queue.Close())
		require.NoError(t, <-finished)
		var problems, runs int
		for _, line := range p.seen() {
			if strings.Contains(line, `"report" of "note" at `) {
				assert.Contains(t, line, "capacity")
				problems++
			}
			if strings.HasSuffix(line, " x") {
				runs++
				assert.Equal(t, fmt.Sprintf("0.05: run %v x", time.Second.Minutes()), line, "it runs late")
			}
		}
		// The late run can still fill the queue when the next one is stored.
		assert.GreaterOrEqual(t, problems, 2, "after 0 and 1 seconds")
		assert.Equal(t, 1, runs)
	})
}

func TestLatestOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		_, stop := p.start(p.each(time.Minute, note{"90s"}, true))
		time.Sleep(4*time.Minute + time.Second)
		stop()
		assert.Equal(t, []string{
			"1: run 1 90s", `2: "report" of "note" at 2: skipped run`,
			"3: run 3 90s", `4: "report" of "note" at 4: skipped run`,
		}, p.seen())
	})
}

func TestOldFailuresWithAndWithoutLatestOnly(t *testing.T) {
	for latestOnly, want := range map[bool][]string{
		true:  {"1.5: run 1.5 fail", "2.5: run 1.5 fail", "3: run 3 fail", "4: run 3 fail"},
		false: {"1.5: run 1.5 fail", "2.5: run 1.5 fail", "3: run 3 fail", "3.5: run 1.5 fail"},
	} {
		t.Run(fmt.Sprint(latestOnly), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				_, stop := p.start(p.each(90*time.Second, note{"fail"}, latestOnly))
				time.Sleep(4*time.Minute + time.Second)
				stop()
				assert.Equal(t, want, p.seen()[:4])
			})
		})
	}
}

func TestARunThatStartsEarlyHoldsUpNoOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		setup := p.each(4*time.Minute, note{"fail"}, true)
		queue, stop := p.start(setup)
		time.Sleep(2*time.Minute + 30*time.Second)
		early := jobs.PeriodicID("report", p.began.Add(8*time.Minute))
		_, err := queue.Durable().RetryNow(t.Context(), early)
		require.NoError(t, err)
		time.Sleep(30 * time.Second)
		stop()
		_, stop = p.start(setup)
		time.Sleep(time.Minute + time.Second)
		stop()
		want := []string{"2.5: run 8 fail", "3.5: run 8 fail", "4: run 4 fail"}
		assert.Equal(t, want, p.seen())
	})
}

func TestStopsWhileRunsAreStored(t *testing.T) {
	t.Parallel()
	for name, stop := range map[string]func(queue *jobs.Queue, cancel func()){
		"close":          func(queue *jobs.Queue, _ func()) { assert.NoError(t, queue.Close()) },
		"cancel":         func(_ *jobs.Queue, cancel func()) { cancel() },
		"stop admission": func(queue *jobs.Queue, _ func()) { queue.Durable().StopAdmission() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for round := range 10 {
				problems := func(_ context.Context, problem jobs.ScheduleProblem) {
					// A slow machine can skip times.
					assert.ErrorIs(t, problem.Err, jobs.ErrSkippedRun)
				}
				queue := open(t, jobs.Config{OnScheduleProblem: problems})
				handleNothing[note](queue)()
				for index := range 20 {
					queue.Schedule(jobs.Periodic{
						Name: fmt.Sprint(index), Times: jobs.Every(time.Second), Args: note{},
					})
				}
				ctx, cancel := context.WithCancel(t.Context())
				finished := make(chan error, 1)
				go func() { finished <- queue.Run(ctx) }()
				time.Sleep(time.Duration(round) * time.Millisecond)
				stop(queue, cancel)
				if name == "close" && round == 0 {
					// Close can come before Run.
					if err := <-finished; err != nil {
						assert.ErrorIs(t, err, durable.ErrStopped)
					}
				} else {
					assert.NoError(t, <-finished)
				}
				cancel()
				assert.NoError(t, queue.Close())
			}
		})
	}
}

func TestDispatchWithoutRunIsReportedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		queue := openIn(t, p.directory, p.config)
		p.each(time.Hour, note{"x"}, false)(queue)
		for range 2 {
			delivery := durable.Delivery{Codec: "note", Payload: []byte("{}")}
			require.NoError(t, queue.Dispatch(t.Context(), delivery))
		}
		lines := p.seen()
		require.Len(t, lines, 3)
		assert.Contains(t, lines[0], "without Queue.Run")
	})
}

func TestADispatchedRunHasTheTimeOfItsID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		queue := openIn(t, p.directory, p.config)
		p.each(time.Hour, note{"x"}, false)(queue)
		id := jobs.PeriodicID("report", p.began.Add(2*time.Hour))
		for _, runAt := range []time.Time{{}, p.began} {
			delivery := durable.Delivery{ID: id, Attempt: 1, RunAt: runAt}
			require.NoError(t, queue.Dispatch(t.Context(), delivery))
		}
		assert.Equal(t, []string{"0: run 120 x", "0: run 120 x"}, p.seen()[1:])
	})
}

func TestPeriodicIDs(t *testing.T) {
	t.Parallel()
	queue := open(t, jobs.Config{
		OnScheduleProblem: func(context.Context, jobs.ScheduleProblem) {},
	})
	handleNothing[note](queue)()
	queue.Schedule(jobs.Periodic{Name: "report", Times: jobs.Every(time.Hour), Args: note{}})
	at := time.Unix(1_800_000_000, 0)
	id := jobs.PeriodicID("report", at.Add(time.Millisecond).UTC())
	// Stored IDs depend on this value, so a change would repeat runs.
	assert.Equal(t, "71d070a145a38200105096c9e65f3760/9538221050149065216", id.String())
	name, found, ok := queue.PeriodicRun(id)
	assert.True(t, ok)
	assert.Equal(t, "report", name)
	assert.Equal(t, at, found)
	// 32 bits of seconds would end in 2106.
	for _, late := range []time.Time{time.Unix(1<<32+1, 0), time.Unix(1<<33-1, 0)} {
		name, found, ok = queue.PeriodicRun(jobs.PeriodicID("report", late))
		assert.True(t, ok)
		assert.Equal(t, "report", name)
		assert.Equal(t, late, found)
	}
	for _, other := range []durable.ID{jobs.PeriodicID("other", at), jobs.KeyID("note", "report")} {
		_, _, ok = queue.PeriodicRun(other)
		assert.False(t, ok)
	}
}

// These two names have the same first 31 bits in SHA-256.
const (
	firstOfSameHash  = "report-14219"
	secondOfSameHash = "report-55428"
)

type changing struct{}

func (changing) Next(after time.Time) time.Time { return after.Add(time.Minute) }

func TestSchedulePanicsForMistakes(t *testing.T) {
	t.Parallel()
	config := jobs.Config{OnScheduleProblem: func(context.Context, jobs.ScheduleProblem) {}}
	queue, silent, ran := open(t, config), open(t, jobs.Config{}), open(t, config)
	for _, each := range []*jobs.Queue{queue, silent, ran} {
		handleNothing[note](each)()
	}
	valid := jobs.Periodic{Name: "a", Times: jobs.Every(time.Hour), Args: note{}}
	queue.Schedule(valid)
	drain(t, ran)
	first, second := valid, valid
	first.Name, second.Name = firstOfSameHash, secondOfSameHash
	queue.Schedule(first)
	for _, name := range []string{"report-25421", "report-26912"} { // Only 29 bits are the same.
		similar := valid
		similar.Name = name
		queue.Schedule(similar)
	}

	large := strings.Repeat("x", 1<<16)
	with := func(change func(*jobs.Periodic)) jobs.Periodic {
		changed := valid
		changed.Name = "b"
		change(&changed)
		return changed
	}
	for text, tc := range map[string]struct {
		queue    *jobs.Queue
		periodic jobs.Periodic
	}{
		"empty name":           {queue, jobs.Periodic{}},
		"exists already":       {queue, valid},
		"same hash":            {queue, second},
		"OnScheduleProblem":    {silent, valid},
		"after Run":            {ran, valid},
		"unknown kind":         {queue, with(func(p *jobs.Periodic) { p.Args = list{} })},
		"registered for":       {queue, with(func(p *jobs.Periodic) { p.Args = copied{} })},
		"nil args":             {queue, with(func(p *jobs.Periodic) { p.Args = nil })},
		"MaxPayload":           {queue, with(func(p *jobs.Periodic) { p.Args = note{large} })},
		"without Times":        {queue, with(func(p *jobs.Periodic) { p.Times = nil })},
		"fraction of a second": {queue, with(func(p *jobs.Periodic) { p.Times = changing{} })},
	} {
		func() {
			defer func() { assert.Contains(t, fmt.Sprint(recover()), text) }()
			tc.queue.Schedule(tc.periodic)
		}()
	}
}

func TestRunRefusesAStoreThatDoesNotFitSchedules(t *testing.T) {
	t.Parallel()
	config := jobs.Config{OnScheduleProblem: func(context.Context, jobs.ScheduleProblem) {}}
	producers, receipts := config, config
	producers.Store.Policy.MaxProducers = 2
	receipts.Store.ReceiptRetention = time.Hour - time.Millisecond
	for _, tc := range []struct {
		config jobs.Config
		want   error
	}{
		{producers, durable.ErrInvalidInput}, {receipts, durable.ErrInvalidInput},
		{config, durable.ErrRetired},
	} {
		queue := open(t, tc.config)
		handleNothing[note](queue)()
		queue.Schedule(jobs.Periodic{Name: "a", Times: jobs.Every(time.Hour), Args: note{}})
		if errors.Is(tc.want, durable.ErrRetired) {
			producer := jobs.PeriodicID("a", time.Now()).Producer
			_, err := queue.Durable().RetireThrough(t.Context(), producer, 0)
			require.NoError(t, err)
		}
		added := jobs.Periodic{Name: "b", Times: jobs.Every(time.Hour), Args: note{}}
		assert.ErrorIs(t, queue.SetSchedule(t.Context(), added), tc.want)
		assert.ErrorIs(t, queue.Run(t.Context()), tc.want)
	}
}
