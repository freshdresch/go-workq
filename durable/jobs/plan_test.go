package jobs

import (
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// world is a queue in memory around one plan. A run is in stored from its submission, and in
// started once its function was called.
type world struct {
	t       *testing.T
	times   Times
	plan    plan
	now     time.Time
	stored  map[int64]bool
	started map[int64]bool
	// mine has the runs that this session stored.
	mine map[int64]bool
	full bool
	busy bool
	// ruleStart is when the present rule started.
	ruleStart time.Time
	// changes counts the sets of this session that can leave runs behind.
	changes int
}

func newWorld(t *testing.T, times Times) *world {
	w := &world{
		t: t, times: times, now: time.Unix(1_800_000_000, 0),
		stored: make(map[int64]bool), started: make(map[int64]bool),
	}
	w.restart()
	return w
}

func (w *world) restart() {
	w.plan = plan{}
	w.mine = make(map[int64]bool)
	w.changes = 0
	w.ruleStart = w.now
	w.plan.restartWith(w.times, w.now)
}

func (w *world) change(times Times) {
	w.times = times
	w.ruleStart = w.now
	w.changes++
	w.plan.restartWith(times, w.now)
}

// setSame gives the plan a rule with the same next two times. The clock can come close
// to the second one, and the plan can store the third one, before it gets the rule, which lacks the
// third one.
func (w *world) setSame(late bool) {
	old := w.times
	second := old.Next(old.Next(w.now))
	third := old.Next(second)

	if late {
		w.now = second.Add(-time.Second)
		w.work()
		w.look(never)
		w.changes++ // The third time stays behind, like a run of a change.
	}

	w.times = rule(func(after time.Time) time.Time {
		next := old.Next(after)
		if next.Equal(third) {
			return old.Next(next)
		}
		return next
	})
	w.plan.replaceRule(w.times, w.now)
}

// overdue has the runs of this session that hold up the schedule.
func (w *world) overdue() []int64 {
	var overdue []int64
	for second := range w.mine {
		if !w.started[second] && second <= w.now.Unix() {
			overdue = append(overdue, second)
		}
	}
	return overdue
}

// work starts what is due, in any order.
func (w *world) work() {
	if w.busy {
		return
	}
	for second := range w.stored {
		if !w.started[second] && second <= w.now.Unix() {
			w.start(time.Unix(second, 0))
		}
	}
}

func (w *world) start(at time.Time) {
	w.started[at.Unix()] = true
	w.plan.removeWaiting(at)
}

// look does what the storing goroutine does, with a crash after some of the steps.
func (w *world) look(crash func() bool) (wait time.Duration, problems []decision) {
	oldest := w.plan.oldestOverdue(w.now)
	for oldest != nil && w.started[oldest.at.Unix()] { // It was dropped.
		w.plan.removeWaiting(oldest.at)
		oldest = w.plan.oldestOverdue(w.now)
	}
	if w.ruleStart.After(w.now) {
		w.ruleStart = w.now
	}
	for range mostSteps {
		next := w.plan.nextDecision(w.now)
		if errors.Is(next.problem, ErrSkippedRun) {
			require.True(w.t, next.at.After(w.ruleStart), "a time before the change")
			second := next.at.Unix()
			waits := w.mine[second] && !w.started[second]
			require.False(w.t, waits, "%v is not skipped", next.at)
		}
		if next.problem != nil {
			return firstPause, append(problems, next)
		}
		if next.storeAt.IsZero() {
			return next.wait, problems
		}
		require.Empty(w.t, w.overdue(), "no run is stored while one is overdue")
		second := next.storeAt.Unix()
		if w.full && !w.stored[second] {
			w.plan.addFailure(next.storeAt, w.now)
			return firstPause, problems
		}
		isNew := !w.stored[second]
		w.stored[second] = true
		if isNew {
			w.mine[second] = true
		}
		if crash() {
			w.restart()
			return 0, problems
		}
		w.plan.addStored(next.storeAt, isNew, w.now)
	}
	w.t.Fatal("the plan does not come to rest")
	return 0, nil
}

func never() bool { return false }

// TestPlanInARandomWorld checks that a schedule works after any past, and that it runs no time
// twice on the way, because a time starts only once and only after its submission.
func TestPlanInARandomWorld(t *testing.T) {
	t.Parallel()
	irregular := []time.Duration{0, time.Second, time.Minute, 3 * time.Hour, 5 * time.Hour}
	rules := map[string]Times{
		"second": Every(time.Second), "minute": Every(time.Minute), "three hours": Every(3 * time.Hour),
		"irregular": rule(func(after time.Time) time.Time {
			day := time.Unix(after.Unix()-after.Unix()%86400, 0)
			for _, offset := range irregular {
				if next := day.Add(offset); next.After(after) {
					return next
				}
			}
			return day.Add(24 * time.Hour)
		}),
	}
	steps := []time.Duration{time.Second, time.Minute, time.Hour, 24 * time.Hour, 365 * 24 * time.Hour}
	names := slices.Sorted(maps.Keys(rules))
	for name, times := range rules {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for seed := range uint64(100) {
				random := rand.New(rand.NewPCG(seed, 0))
				world := newWorld(t, times)
				crash := func() bool { return random.IntN(20) == 0 }
				jump := func() time.Duration {
					return time.Duration(random.Int64N(int64(steps[random.IntN(len(steps))])))
				}
				movedBack := false
				for range 200 {
					switch random.IntN(15) {
					case 0:
						world.restart()
					case 1:
						world.full = !world.full
					case 2:
						world.busy = !world.busy
					case 3:
						world.now = world.now.Add(jump())
					case 4:
						if random.IntN(5) == 0 {
							movedBack = true
							world.now = world.now.Add(-jump())
						}
					case 5:
						for second := range world.stored {
							if !world.started[second] { // An operator drops the run.
								world.started[second] = true
								break
							}
						}
					case 6:
						world.setSame(random.IntN(2) == 0)
					case 7:
						world.change(rules[names[random.IntN(len(names))]])
					case 8: // A removal, after which the plan does not look until the next set.
						world.now = world.now.Add(jump())
						world.work()
						world.change(world.times)
					default:
						wait, problems := world.look(crash)
						for _, problem := range problems {
							require.ErrorIs(t, problem.problem, ErrSkippedRun, "seed %d", seed)
						}
						world.now = world.now.Add(wait)
					}
					if random.IntN(2) == 0 {
						world.work()
					}
					if !movedBack {
						most := 2 * (1 + world.changes)
						require.LessOrEqual(t, len(world.plan.waiting), most, "seed %d", seed)
					}
				}
				checkCalmWorld(t, world, seed)
			}
		})
	}
}

// checkCalmWorld lets the time pass without trouble and expects each time to run when it comes.
func checkCalmWorld(t *testing.T, world *world, seed uint64) {
	t.Helper()
	world.full, world.busy = false, false
	settled := world.now.Add(2 * longestPause)
	for world.now.Before(settled) {
		world.work()
		wait, _ := world.look(never)
		world.now = world.now.Add(wait)
	}
	next := world.times.Next(world.now)
	for range 5 {
		for world.now.Before(next) {
			world.work()
			wait, problems := world.look(never)
			require.Empty(t, problems, "seed %d", seed)
			require.True(t, world.stored[next.Unix()], "seed %d: %v is not stored", seed, next)
			require.Positive(t, wait)
			world.now = world.now.Add(wait)
		}
		require.Equal(t, next, world.now, "seed %d: it looks when a time comes", seed)
		next = world.times.Next(next)
	}
}

func TestPlanStoresTheSecondTimeWhenTheFirstIsNear(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ interval, near time.Duration }{
		{24 * time.Hour, time.Hour}, {time.Hour, 30 * time.Minute}, {time.Second, time.Second / 2},
	} {
		world := newWorld(t, Every(tc.interval))
		world.now = world.times.Next(world.now)
		world.restart()
		second := world.now.Add(2 * tc.interval)
		for !world.stored[second.Unix()] {
			wait, _ := world.look(never)
			if !world.stored[second.Unix()] {
				world.now = world.now.Add(wait)
			}
		}
		assert.Equal(t, tc.near, second.Add(-tc.interval).Sub(world.now), "%v", tc.interval)
	}
}

func TestPlanTriesAFailedTimeAgain(t *testing.T) {
	t.Parallel()
	world := newWorld(t, Every(time.Hour))
	began := world.now // A full hour.
	world.full = true
	first := began.Add(time.Hour)
	var tries []time.Duration
	for world.now.Before(first.Add(3 * time.Hour)) {
		if next := world.plan.nextDecision(world.now); !next.storeAt.IsZero() {
			assert.Equal(t, first, next.storeAt, "no other time comes in between")
			tries = append(tries, world.now.Sub(began))
		}
		wait, _ := world.look(never)
		world.now = world.now.Add(wait)
	}
	assert.Equal(t, []time.Duration{0, 1e9, 3e9, 7e9, 15e9, 31e9, 63e9, 123e9, 183e9}, tries[:9])

	world.full = false
	world.now = world.now.Add(longestPause)
	world.look(never)
	assert.Equal(t, map[int64]bool{first.Unix(): true}, world.stored, "the late run blocks others")

	world = newWorld(t, Every(time.Hour))
	world.full = true
	world.look(never)
	world.full = false
	world.now = began.Add(-24 * time.Hour)
	world.look(never)
	assert.False(t, world.stored[first.Unix()])
	assert.True(t, world.stored[began.Add(-23*time.Hour).Unix()])

	world = newWorld(t, Every(time.Hour))
	world.now = began.Add(30 * time.Minute)
	world.full = true
	world.look(never)
	world.full = false
	world.now = began.Add(time.Minute)
	world.look(never)
	assert.True(t, world.stored[first.Unix()], "a small step back does not make the pause longer")
}

func TestPlanReportsEachSkippedTimeOnce(t *testing.T) {
	t.Parallel()
	world := newWorld(t, Every(time.Minute))
	began := world.now
	world.busy = true
	var skipped []time.Duration
	run := func(until time.Duration) {
		for world.now.Before(began.Add(until)) {
			wait, problems := world.look(never)
			for _, problem := range problems {
				assert.ErrorIs(t, problem.problem, ErrSkippedRun)
				skipped = append(skipped, problem.at.Sub(began))
			}
			world.now = world.now.Add(wait)
		}
	}
	run(10 * time.Minute)
	assert.Len(t, world.stored, 2)
	assert.Equal(t, []time.Duration{3 * time.Minute}, skipped, "the run of minute 1 is overdue")

	world.start(began.Add(time.Minute))
	run(20 * time.Minute)
	assert.Equal(t, []time.Duration{3 * time.Minute, 4 * time.Minute}, skipped)
	assert.Len(t, world.stored, 2)
	world.start(began.Add(2 * time.Minute))
	world.look(never)
	assert.True(t, world.stored[began.Add(21*time.Minute).Unix()])
}

func TestPlanWithRulesThatMisbehave(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		next     rule
		problems int
	}{
		"zero":           {func(time.Time) time.Time { return time.Time{} }, 1},
		"fraction":       {func(after time.Time) time.Time { return after.Add(1.5e9) }, 60},
		"same":           {func(after time.Time) time.Time { return after }, 60},
		"earlier":        {func(after time.Time) time.Time { return after.Add(-time.Hour) }, 60},
		"too far":        {func(time.Time) time.Time { return time.Unix(maxSeconds+1, 0) }, 60},
		"panic":          {func(time.Time) time.Time { panic("broken") }, 60},
		"moment of call": {func(after time.Time) time.Time { return after.Add(time.Hour) }, 60},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			world := newWorld(t, tc.next)
			end := world.now.Add(time.Hour)
			looks, reported := 0, 0
			for world.now.Before(end) {
				wait, problems := world.look(never)
				looks++
				reported += len(problems)
				world.now = world.now.Add(wait)
			}
			assert.InDelta(t, tc.problems, reported, 6)
			assert.Less(t, looks, 900)
			assert.LessOrEqual(t, len(world.stored), 61)
		})
	}
	everyFromNow := rule(func(after time.Time) time.Time {
		return after.Truncate(time.Second).Add(time.Hour)
	})
	assert.ErrorContains(t, checkRule(everyFromNow, time.Now()), "not fixed", "like @every 1h of cron")
	tooFar := rule(func(time.Time) time.Time { return time.Unix(maxSeconds+1, 0) })
	assert.ErrorContains(t, checkRule(tooFar, time.Now()), "from 1970 to 2241")
}
