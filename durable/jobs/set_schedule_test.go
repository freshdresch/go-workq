package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
	"github.com/freshdresch/go-workq/durable/worker"
)

// rule is a new object at each use, like a schedule of a cron library.
type rule struct {
	next func(after time.Time) time.Time
}

func (r *rule) Next(after time.Time) time.Time { return r.next(after) }

func (p *program) dates(minutes ...float64) jobs.Times {
	return &rule{func(after time.Time) time.Time {
		for _, minute := range minutes {
			if at := p.began.Add(p.duration(minute)); at.After(after) {
				return at
			}
		}
		return time.Time{}
	}}
}

func (p *program) set(queue *jobs.Queue, times jobs.Times, args jobs.Args) {
	p.t.Helper()
	periodic := jobs.Periodic{Name: "report", Times: times, Args: args}
	require.NoError(p.t, queue.SetSchedule(p.t.Context(), periodic))
}

// seenRuns leaves out the lines about ordinary jobs and whole schedules, which have no time.
func (p *program) seenRuns() []string {
	withoutTime := fmt.Sprint(p.minute(time.Time{}))
	return slices.DeleteFunc(p.seen(), func(line string) bool {
		return strings.Contains(line, withoutTime)
	})
}

func (p *program) duration(minutes float64) time.Duration {
	return time.Duration(minutes * float64(time.Minute))
}

func (p *program) sleepUntil(minute float64) {
	time.Sleep(time.Until(p.began.Add(p.duration(minute))))
}

const minutesPerDay = 24 * 60

// weekdays has 23:59 of each day from Monday to Friday.
func weekdays() jobs.Times {
	daily := jobs.Daily(23, 59, time.UTC)
	return &rule{func(after time.Time) time.Time {
		next := daily.Next(after)
		for next.UTC().Weekday() == time.Saturday || next.UTC().Weekday() == time.Sunday {
			next = daily.Next(next)
		}
		return next
	}}
}

func handleLists(p *program, queue *jobs.Queue) {
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[list]) error {
		p.note("list %v %v", p.minute(job.ScheduledAt), job.Args)
		return nil
	})
}

func TestSetScheduleWhileTheQueueRuns(t *testing.T) {
	const workers = 2
	hourly := jobs.Every(time.Hour)
	for name, tc := range map[string]struct {
		// start and end are in minutes. The queue has no schedule at the start.
		start float64
		end   float64
		steps func(p *program, queue *jobs.Queue)
		want  []string
	}{
		"new": {0, 121, func(p *program, queue *jobs.Queue) {
			p.sleepUntil(30)
			p.set(queue, hourly, note{"x"})
		}, []string{"60: run 60 x", "120: run 120 x"}},
		"other times": {0, 121, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"x"})
			p.sleepUntil(10)
			p.set(queue, jobs.Every(40*time.Minute), note{"x"})
		}, []string{
			"40: run 40 x", `60: "report" of "note" at 60: stale run`, "80: run 80 x", "120: run 120 x",
		}},
		"other times and back": {0, 61, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"x"})
			p.sleepUntil(10)
			p.set(queue, jobs.Every(40*time.Minute), note{"x"})
			p.sleepUntil(20)
			p.set(queue, hourly, note{"x"})
		}, []string{`40: "report" of "note" at 40: stale run`, "60: run 60 x"}},
		"args and kind of a stored run and of a retry": {0, 121, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"x"})
			p.sleepUntil(10)
			p.set(queue, hourly, note{"fail"})
			p.sleepUntil(60.5)
			p.set(queue, hourly, list{1})
		}, []string{"60: run 60 fail", "61: list 60 [1]", "120: list 120 [1]"}},
		// The clock starts on a Saturday, so Sunday's run is at minute 2879.
		"daily to weekdays on a Monday": {1.5 * minutesPerDay, 2882, func(
			p *program,
			queue *jobs.Queue,
		) {
			p.set(queue, jobs.Daily(23, 59, time.UTC), note{"snooze"})
			p.sleepUntil(2880.5)
			p.set(queue, weekdays(), note{"new"})
		}, []string{"2879: run 2879 snooze", "2880: run 2879 snooze", "2881: run 2879 new"}},
		// The next Sunday's run is at minute 12959.
		"weekdays to daily and back": {2.5 * minutesPerDay, 12962, func(
			p *program,
			queue *jobs.Queue,
		) {
			p.set(queue, weekdays(), note{"x"})
			p.set(queue, jobs.Daily(23, 59, time.UTC), note{"x"})
			p.sleepUntil(12958)
			p.seen()
			p.set(queue, jobs.Daily(23, 59, time.UTC), note{"fail"})
			p.sleepUntil(12960.5)
			p.set(queue, weekdays(), note{"new"})
		}, []string{"12959: run 12959 fail", "12960: run 12959 fail", "12961: run 12959 new"}},
		"removed before a retry": {0, 62, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"fail"})
			p.sleepUntil(60.5)
			queue.RemoveSchedule("report")
		}, []string{"60: run 60 fail", `61: "report" of "note" at 60: stale run`}},
		"a list of dates that loses one": {0, 242, func(p *program, queue *jobs.Queue) {
			p.set(queue, p.dates(60, 120, 180), note{"x"})
			p.sleepUntil(70)
			p.set(queue, p.dates(120, 180, 240, 300, 360), note{"fail"})
			p.sleepUntil(120.5)
			p.set(queue, p.dates(120, 180, 240, 300, 360), note{"x"})
			p.sleepUntil(190)
			p.set(queue, p.dates(240, 300, 360), note{"snooze"})
			p.sleepUntil(240.5)
			p.set(queue, p.dates(300, 360), note{"x"})
		}, []string{
			"60: run 60 x", "120: run 120 fail", "121: run 120 x", "180: run 180 x",
			"240: run 240 snooze", `241: "report" of "note" at 240: stale run`,
		}},
		"removed and set again": {0, 121, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"x"})
			p.sleepUntil(10)
			assert.True(p.t, queue.RemoveSchedule("report"))
			assert.False(p.t, queue.RemoveSchedule("report"))
			name, _, ok := queue.PeriodicRun(jobs.PeriodicID("report", time.Now()))
			assert.Equal(p.t, "report", name)
			assert.True(p.t, ok)
			p.sleepUntil(70)
			p.set(queue, hourly, note{"x"})
		}, []string{`60: "report" of "note" at 60: stale run`, "120: run 120 x"}},
		"LatestOnly after a removal": {0, 2.1, func(p *program, queue *jobs.Queue) {
			periodic := jobs.Periodic{Name: "report", Times: jobs.Every(time.Minute), Args: note{"90s"}}
			require.NoError(p.t, queue.SetSchedule(p.t.Context(), periodic))
			p.sleepUntil(1.5)
			queue.RemoveSchedule("report")
			periodic.LatestOnly = true
			require.NoError(p.t, queue.SetSchedule(p.t.Context(), periodic))
		}, []string{"1: run 1 90s", `2: "report" of "note" at 2: skipped run`}},
		"LatestOnly after the latest run has ended": {0, 4, func(p *program, queue *jobs.Queue) {
			periodic := jobs.Periodic{
				Name: "report", Times: jobs.Every(90 * time.Second), Args: note{"fail"}, LatestOnly: true,
			}
			require.NoError(p.t, queue.SetSchedule(p.t.Context(), periodic))
			p.sleepUntil(3.2)
			periodic.Times = hourly
			require.NoError(p.t, queue.SetSchedule(p.t.Context(), periodic))
		}, []string{"1.5: run 1.5 fail", "2.5: run 1.5 fail", "3: run 3 fail"}},
		"a denser rule while a run is overdue": {0, 101.5, func(p *program, queue *jobs.Queue) {
			p.set(queue, hourly, note{"x"})
			p.sleepUntil(59)
			for range workers {
				_, err := queue.Submit(p.t.Context(), note{"41m"})
				require.NoError(p.t, err)
			}
			p.sleepUntil(80)
			p.set(queue, jobs.Every(time.Minute), note{"x"})
		}, []string{
			`81: "report" of "note" at 81: skipped run`,
			"100: run 60 x", "101: run 101 x",
		}},
		"a time that passes while a callback blocks": {0, 4, func(p *program, queue *jobs.Queue) {
			// The callback about a rule without times takes two minutes.
			broken := jobs.Periodic{Name: "broken", Times: p.dates(), Args: note{}}
			require.NoError(p.t, queue.SetSchedule(p.t.Context(), broken))
			p.sleepUntil(0.9)
			p.set(queue, p.dates(1, 60), note{"x"})
		}, []string{"2: run 1 x"}},
		"other times while a callback about the old ones blocks": {0, 4, func(
			p *program,
			queue *jobs.Queue,
		) {
			p.set(queue, p.dates(), note{"x"})
			p.sleepUntil(0.9)
			p.set(queue, p.dates(1.5, 60), note{"x"})
		}, []string{fmt.Sprintf("%v: run 1.5 x", 2+time.Second.Minutes())}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				p.config.Workers = workers
				report := p.config.OnScheduleProblem
				p.config.OnScheduleProblem = func(ctx context.Context, problem jobs.ScheduleProblem) {
					report(ctx, problem)
					if problem.ScheduledAt.IsZero() {
						time.Sleep(2 * time.Minute)
					}
				}
				p.sleepUntil(tc.start)
				queue, stop := p.start(func(queue *jobs.Queue) {
					p.notes(queue)
					handleLists(p, queue)
				})
				tc.steps(p, queue)
				p.sleepUntil(tc.end)
				stop()
				assert.Equal(t, tc.want, p.seenRuns())
			})
		})
	}
}

func TestSettingTheSameScheduleAgainAndAgainChangesNothing(t *testing.T) {
	const (
		oldInterval = 10 * time.Second
		newInterval = 7 * time.Second
		changeAt    = 24 * time.Second
		busyUntil   = 45 * time.Second
		end         = 70 * time.Second
		// runTime keeps two waiting runs from starting at the same moment, in no fixed order.
		runTime = "100ms"
	)
	for name, tc := range map[string]struct {
		busy  bool
		delay time.Duration
	}{
		"free workers": {}, "busy workers": {busy: true}, "slow rule": {delay: time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			program := func(pauseOfLoop time.Duration) (lines []string) {
				synctest.Test(t, func(t *testing.T) {
					p := newProgram(t)
					p.config.Workers = 1
					queue, stop := p.start(p.notes)
					if tc.busy {
						_, err := queue.Submit(t.Context(), note{busyUntil.String()})
						require.NoError(t, err)
					}

					setUntil := func(interval, until time.Duration) {
						for time.Since(p.began) < until {
							p.set(queue, &rule{func(after time.Time) time.Time {
								time.Sleep(tc.delay)
								return jobs.Every(interval).Next(after)
							}}, note{runTime})
							time.Sleep(min(pauseOfLoop, until-time.Since(p.began)))
						}
					}
					setUntil(oldInterval, changeAt)
					setUntil(newInterval, end)
					stop()
					for _, line := range p.seenRuns() {
						_, event, _ := strings.Cut(line, ": ") // A slow rule moves the moments.
						lines = append(lines, event)
					}
				})
				return lines
			}
			once := program(end)
			assert.NotEmpty(t, once)
			assert.Equal(t, once, program(5*time.Millisecond))
		})
	}
}

func TestARunWaitsWhileItsRuleFails(t *testing.T) {
	for name, tc := range map[string]struct {
		times jobs.Times
		want  string
	}{
		"stale":     {jobs.Every(3 * time.Hour), `61: "report" of "note" at 60: stale run`},
		"not stale": {jobs.Every(time.Hour), "61: run 60 new"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				queue, stop := p.start(p.notes)
				p.set(queue, jobs.Every(time.Hour), note{"old"})
				p.sleepUntil(10)
				p.set(queue, &rule{func(after time.Time) time.Time {
					isAskedAboutTheRun := after.Equal(p.began.Add(time.Hour - time.Second))
					if isAskedAboutTheRun && p.minute(time.Now()) >= 60 && p.minute(time.Now()) < 60.5 {
						panic("broken")
					}
					return tc.times.Next(after)
				}}, note{"new"})
				p.sleepUntil(62)
				stop()

				lines := p.seen()
				require.Len(t, lines, 2)
				assert.Contains(t, lines[0], `60: "report" of "note" at 60: `)
				assert.Contains(t, lines[0], "panic: broken")
				assert.Equal(t, tc.want, lines[1])
			})
		})
	}
}

func TestAStartDuringACallbackThatChangesTheTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callbackEnds = 4200 * time.Millisecond
		p := newProgram(t)
		p.config.Workers = 1
		everySecond := jobs.Every(time.Second)
		withoutTheFourth := &rule{func(after time.Time) time.Time {
			next := everySecond.Next(after)
			if next.Equal(p.began.Add(4 * time.Second)) {
				next = everySecond.Next(next)
			}
			return next
		}}

		var changed *jobs.Queue
		p.config.OnScheduleProblem = func(ctx context.Context, _ jobs.ScheduleProblem) {
			next := jobs.Periodic{Name: "report", Times: everySecond, Args: note{"new"}}
			assert.NoError(t, changed.SetSchedule(ctx, next))
			time.Sleep(time.Until(p.began.Add(callbackEnds)))
		}
		queue, stop := p.start(p.notes)
		changed = queue
		_, err := queue.Submit(t.Context(), note{"3.5s"})
		require.NoError(t, err)
		p.set(queue, withoutTheFourth, note{"old"})
		time.Sleep(5*time.Second + time.Millisecond)
		stop()

		fifth := p.minute(p.began.Add(5 * time.Second))
		assert.Contains(t, p.seen(), fmt.Sprintf("%v: run %v new", fifth, fifth))
	})
}

func TestAChangeWhileDispatchAsksTheRule(t *testing.T) {
	remove := func(_ *program, queue *jobs.Queue) { queue.RemoveSchedule("report") }
	change := func(p *program, queue *jobs.Queue) {
		p.set(queue, jobs.Every(5*time.Hour), note{"new"})
	}
	stale := `at 60: stale run`
	for name, tc := range map[string]struct {
		asked jobs.Times
		act   func(p *program, queue *jobs.Queue)
		want  string
	}{
		"removal":                  {jobs.Every(time.Hour), remove, stale},
		"other times":              {jobs.Every(time.Hour), change, "run 60 new"},
		"other times when stale":   {jobs.Every(3 * time.Hour), change, "run 60 new"},
		"no change of a stale run": {jobs.Every(3 * time.Hour), func(*program, *jobs.Queue) {}, stale},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				queue, stop := p.start(p.notes)
				p.set(queue, jobs.Every(time.Hour), note{"x"})
				p.sleepUntil(10)
				p.set(queue, &rule{func(after time.Time) time.Time {
					if p.minute(time.Now()) >= 60 && after.Equal(p.began.Add(time.Hour-time.Second)) {
						time.Sleep(30 * time.Second)
					}
					return tc.asked.Next(after)
				}}, note{"x"})
				p.sleepUntil(60.25)
				tc.act(p, queue)
				p.sleepUntil(62)
				stop()
				lines := p.seen()
				require.Len(t, lines, 1)
				assert.Contains(t, lines[0], tc.want)
			})
		})
	}
}

// TestASetThatLosesTheRace changes the schedule while another set asks its old rule.
func TestASetThatLosesTheRace(t *testing.T) {
	const (
		freeAt = 30
		// runTime keeps two waiting runs from starting at the same moment.
		runTime = "100ms"
	)
	everyMinute := jobs.Every(time.Minute)
	for name, tc := range map[string]struct {
		times jobs.Times
		act   func(p *program, queue *jobs.Queue)
		want  []string
	}{
		"to another set": {jobs.Every(time.Hour), func(p *program, queue *jobs.Queue) {
			p.set(queue, p.dates(21), note{"other"})
		}, []string{"30: run 21 100ms"}},
		"to a removal": {everyMinute, func(_ *program, queue *jobs.Queue) {
			queue.RemoveSchedule("report")
		}, []string{
			`26: "report" of "note" at 26: skipped run`,
			`30: "report" of "note" at 27: skipped run`, "30: run 20 100ms",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newProgram(t)
				p.config.Workers = 1
				queue, stop := p.start(p.notes)
				_, err := queue.Submit(t.Context(), note{fmt.Sprintf("%dm", freeAt)})
				require.NoError(t, err)

				var slow atomic.Bool
				p.sleepUntil(19)
				p.set(queue, &rule{func(after time.Time) time.Time {
					if slow.CompareAndSwap(true, false) {
						p.sleepUntil(25.5)
					}
					return tc.times.Next(after)
				}}, note{runTime})
				p.sleepUntil(20.1)
				slow.Store(true)
				var losing sync.WaitGroup
				losing.Go(func() { p.set(queue, tc.times, note{runTime}) })
				synctest.Wait()
				tc.act(p, queue)
				losing.Wait()
				p.sleepUntil(freeAt + 0.5)
				stop()
				assert.Equal(t, tc.want, p.seenRuns()[:len(tc.want)])
			})
		})
	}
}

func TestASetWhileARunIsBeingStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		var err error
		p.config.Store.Runtime, err = durable.DefaultRuntime(durable.Policy{})
		require.NoError(t, err)
		// Each submission waits this long for others.
		p.config.Store.Runtime.Group.MaxDelay = 2 * time.Second
		queue, stop := p.start(p.notes)
		p.set(queue, p.dates(3, 13), note{"x"}) // Time 13 is near at once.
		time.Sleep(time.Second)
		p.set(queue, p.dates(5), note{"x"})
		p.sleepUntil(14)
		stop()
		lines := p.seenRuns()
		require.Len(t, lines, 2, "only the run that was being stored has an old time")
		assert.Contains(t, lines[0], "at 3: stale run")
		assert.Contains(t, lines[1], "run 5 x")
	})
}

func TestACallbackThatSetsABrokenScheduleAgainCannotSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		var queue *jobs.Queue
		report := p.config.OnScheduleProblem
		p.config.OnScheduleProblem = func(ctx context.Context, problem jobs.ScheduleProblem) {
			report(ctx, problem)
			queue.RemoveSchedule("report")
			p.set(queue, p.dates(), note{})
		}
		_, stop := p.start(func(opened *jobs.Queue) {
			queue = opened
			p.notes(queue)
			p.set(queue, p.dates(), note{})
		})
		time.Sleep(10500 * time.Millisecond)
		assert.Len(t, p.seen(), 11, "one at the start, and one for each second")
		stop()
	})
}

func TestRemoveScheduleWhileARuleHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		queue, stop := p.start(p.notes)
		p.set(queue, jobs.Every(time.Hour), note{"x"})
		resume := make(chan struct{})
		hanging := &rule{func(after time.Time) time.Time {
			if p.minute(time.Now()) >= 1 {
				<-resume
			}
			return jobs.Every(time.Hour).Next(after)
		}}
		other := jobs.Periodic{Name: "hanging", Times: hanging, Args: note{}}
		require.NoError(t, queue.SetSchedule(t.Context(), other))
		p.sleepUntil(2)
		assert.Equal(t, []string{"hanging", "report"}, queue.Schedules())
		assert.True(t, queue.RemoveSchedule("report"))
		assert.True(t, queue.RemoveSchedule("hanging"))
		assert.Empty(t, queue.Schedules())
		close(resume)
		stop()
		assert.False(t, queue.RemoveSchedule("report"), "it also works after Close")
	})
}

func TestManyChangesWhileRunsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			firstMinute = 60
			// changes leaves more overdue runs than one Lookup takes.
			changes  = 300
			allDue   = firstMinute + changes
			freeAt   = allDue + 100
			denseRun = 1
		)
		p := newProgram(t)
		p.config.Workers = 1
		queue, stop := p.start(p.notes)
		_, err := queue.Submit(t.Context(), note{fmt.Sprintf("%dm", freeAt)})
		require.NoError(t, err)
		for change := range changes {
			p.set(queue, p.dates(float64(firstMinute+change)), note{"old"})
			synctest.Wait()
		}
		p.sleepUntil(allDue)
		p.set(queue, jobs.Every(time.Minute), note{"dense"})
		oldest := jobs.PeriodicID("report", p.began.Add(firstMinute*time.Minute))
		_, err = queue.Durable().Drop(t.Context(), oldest)
		require.NoError(t, err)

		p.sleepUntil(freeAt - 0.5)
		pending := queue.Durable().Snapshot().Store.Counts.PendingItems
		assert.EqualValues(t, 1+changes-1, pending, "the running job and the old runs that wait")
		p.sleepUntil(freeAt + denseRun + 0.5)
		stop()
		lines := p.seenRuns()
		assert.Equal(t, fmt.Sprintf("%d: run %d dense", freeAt+denseRun, freeAt+denseRun),
			lines[len(lines)-1])
		for _, line := range lines[:len(lines)-1] {
			assert.Regexp(t, "skipped run|run .* dense", line)
		}
	})
}

func TestAOneTimeScheduleAcrossARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		var queue *jobs.Queue
		report := p.config.OnScheduleProblem
		p.config.OnScheduleProblem = func(ctx context.Context, problem jobs.ScheduleProblem) {
			report(ctx, problem)
			p.set(queue, p.dates(60), note{"x"})
		}
		setBeforeRun := func(opened *jobs.Queue) {
			queue = opened
			p.notes(queue)
			p.set(queue, p.dates(60), note{"x"})
		}
		_, stop := p.start(setBeforeRun)
		p.sleepUntil(10)
		stop()
		p.sleepUntil(100)
		_, stop = p.start(setBeforeRun)
		for range 100 {
			time.Sleep(time.Second)
			p.set(queue, p.dates(60), note{"x"})
		}
		stop()
		lines := p.seen()
		require.Len(t, lines, 2)
		slices.Sort(lines)
		assert.Contains(t, lines[0], "the schedule has no time")
		assert.Equal(t, "100: run 60 x", lines[1])
	})
}

func TestASetBetweenTwoCallsOfRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newProgram(t)
		queue := openIn(t, p.directory, p.config)
		p.notes(queue)
		runUntil := func(minute float64) {
			ctx, cancel := context.WithDeadline(t.Context(), p.began.Add(p.duration(minute)))
			defer cancel()
			assert.NoError(t, queue.Run(ctx))
		}
		p.set(queue, jobs.Every(time.Hour), note{"x"})
		runUntil(10)
		p.set(queue, jobs.Every(40*time.Minute), note{"x"})
		p.sleepUntil(20)
		runUntil(61)
		require.NoError(t, queue.Close())
		assert.Equal(t, []string{
			"40: run 40 x", `60: "report" of "note" at 60: stale run`,
		}, p.seen())
	})
}

type unencodable struct {
	Channel chan int `json:"channel"`
}

func (unencodable) Kind() string { return "unencodable" }

func TestSetScheduleErrorsChangeNothing(t *testing.T) {
	t.Parallel()
	config := jobs.Config{OnScheduleProblem: func(context.Context, jobs.ScheduleProblem) {}}
	queue := open(t, config)
	silent := open(t, jobs.Config{})
	for _, each := range []*jobs.Queue{queue, silent} {
		handleNothing[note](each)()
		handleNothing[unencodable](each)()
	}
	hourly := jobs.Every(time.Hour)
	valid := jobs.Periodic{Name: "a", Times: hourly, Args: note{}}
	require.NoError(t, queue.SetSchedule(t.Context(), valid))
	removed := jobs.Periodic{Name: firstOfSameHash, Times: hourly, Args: note{}}
	refused := removed
	refused.Name = secondOfSameHash
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, queue.SetSchedule(canceled, refused), context.Canceled)
	_, _, known := queue.PeriodicRun(jobs.PeriodicID(refused.Name, time.Now()))
	assert.False(t, known, "a refused name does not keep its hash")
	require.NoError(t, queue.SetSchedule(t.Context(), removed))
	queue.RemoveSchedule(firstOfSameHash)

	for name, tc := range map[string]struct {
		queue    *jobs.Queue
		ctx      context.Context
		periodic jobs.Periodic
		want     error
	}{
		"empty name": {queue, t.Context(), jobs.Periodic{Times: hourly, Args: note{}},
			durable.ErrInvalidInput},
		"hash of a removed name": {queue, t.Context(),
			jobs.Periodic{Name: secondOfSameHash, Times: hourly, Args: note{}}, durable.ErrInvalidInput},
		"no rule": {queue, t.Context(), jobs.Periodic{Name: "a", Args: note{}},
			durable.ErrInvalidInput},
		"broken rule": {queue, t.Context(), jobs.Periodic{Name: "a", Times: changing{}, Args: note{}},
			durable.ErrInvalidInput},
		"args": {queue, t.Context(), jobs.Periodic{Name: "a", Times: hourly, Args: unencodable{}},
			durable.ErrInvalidInput},
		"no callback": {silent, t.Context(), valid, durable.ErrInvalidInput},
		"nil context": {queue, nil, valid, durable.ErrInvalidInput},
		"unknown kind": {queue, t.Context(), jobs.Periodic{Name: "a", Times: hourly, Args: list{}},
			jobs.ErrUnknownKind},
		"canceled": {queue, canceled, valid, context.Canceled},
	} {
		err := tc.queue.SetSchedule(tc.ctx, tc.periodic)
		assert.ErrorIs(t, err, tc.want, name)
		var encoding *json.UnsupportedTypeError
		assert.Equal(t, name == "args", errors.As(err, &encoding), name)
		if name == "unknown kind" {
			assert.NotErrorIs(t, err, durable.ErrInvalidInput)
		}
	}
	assert.Equal(t, []string{"a"}, queue.Schedules())
	assert.Empty(t, silent.Schedules())
	queue.Durable().StopAdmission()
	assert.ErrorIs(t, queue.SetSchedule(t.Context(), valid), durable.ErrStopped)
}

func TestConcurrentChangesOfSchedules(t *testing.T) {
	t.Parallel()
	var queue *jobs.Queue
	changeAll := func(ctx context.Context) {
		for index := range 3 {
			periodic := jobs.Periodic{
				Name: fmt.Sprint(index), Times: jobs.Every(time.Duration(1+index) * time.Second), Args: note{},
			}
			if err := queue.SetSchedule(ctx, periodic); err != nil {
				stopped := errors.Is(err, durable.ErrStopped) || ctx.Err() != nil
				assert.True(t, stopped, "%v", err)
			}
		}
		queue.RemoveSchedule("1")
		queue.Schedules()
	}
	queue = open(t, jobs.Config{
		OnFailure:         func(ctx context.Context, _ worker.Failure) { changeAll(ctx) },
		OnScheduleProblem: func(ctx context.Context, _ jobs.ScheduleProblem) { changeAll(ctx) },
	})
	var attempts sync.Map
	jobs.Handle(queue, func(ctx context.Context, job jobs.Job[note]) error {
		changeAll(ctx)
		if _, again := attempts.LoadOrStore(job.ID, true); !again {
			return errRefused
		}
		return nil
	})

	finished := make(chan error, 1)
	go func() { finished <- queue.Run(t.Context()) }()
	var changers sync.WaitGroup
	for range 3 {
		changers.Go(func() {
			for range 100 {
				changeAll(t.Context())
			}
		})
	}
	eventually(t, func() bool { return size(&attempts) >= 2 })
	assert.NoError(t, queue.Close())
	assert.NoError(t, <-finished)
	changers.Wait()
}
