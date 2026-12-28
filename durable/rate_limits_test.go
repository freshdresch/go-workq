//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const year = 365 * day

func limitedConfig(t *testing.T, limits ...Limit) Config {
	t.Helper()
	config := claimsConfig(t, 256)
	config.Limits = limits
	return config
}

func limitedEntry(sequence uint64, limit string) Entry {
	return Entry{ID: ID{Sequence: sequence}, LimitName: limit}
}

// startTimes collects when Receive chose the records of a limit.
type startTimes struct {
	mu    sync.Mutex
	times []time.Time
}

func (s *startTimes) add(queue *Queue, deliveries []Delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()
	queue.mu.Lock()
	defer queue.mu.Unlock()
	for _, delivery := range deliveries {
		index := queue.claimLocked(delivery.ID)
		s.times = append(s.times, queue.claims[index].heldSince)
	}
}

func checkBound(t *testing.T, limit Limit, times []time.Time) {
	t.Helper()
	settings, err := limit.settings()
	require.NoError(t, err)
	// Slow commits return the records in another order.
	slices.SortFunc(times, time.Time.Compare)
	for first := range times {
		for last := first; last < len(times); last++ {
			allowed := int64(settings.Burst) + int64(times[last].Sub(times[first])/settings.interval)
			require.LessOrEqual(t, int64(last-first+1), allowed, "starts %d to %d", first, last)
		}
	}
}

func TestLimitSettings(t *testing.T) {
	for _, test := range []struct {
		limit         Limit
		interval, per time.Duration
		burst         Count
	}{
		{Limit{Starts: 19}, 52_631_579, time.Second, 2},
		{Limit{Starts: 1000}, time.Millisecond, time.Second, 100},
		{Limit{Starts: 1000, Per: time.Minute, Burst: 7}, 60 * time.Millisecond, time.Minute, 7},
		{Limit{Starts: 1, Per: day}, day, day, 1},
		{Limit{Starts: 5}, 200 * time.Millisecond, time.Second, 1},
		{Limit{Starts: 6}, 166_666_667, time.Second, 2},
		{Limit{Starts: 1000, Per: 1}, 1, 1, math.MaxUint32},
	} {
		test.limit.Name = "api"
		settings, err := test.limit.settings()
		require.NoError(t, err)
		want := limitSettings{Limit: test.limit, interval: test.interval}
		want.Per, want.Burst = test.per, test.burst
		assert.Equal(t, want, settings)
	}
	valid := Limit{Name: "api", Starts: 1}
	many := make([]Limit, maxLimits+1)
	for index := range many {
		many[index] = Limit{Name: fmt.Sprint(index), MaxRunning: 1}
	}
	for name, limits := range map[string][]Limit{
		"empty name":              {{Starts: 1}},
		"long name":               {{Name: strings.Repeat("x", 65), Starts: 1}},
		"repeated name":           {valid, valid},
		"too many":                many,
		"no number":               {{Name: "api"}},
		"Burst without Starts":    {{Name: "api", Burst: 1, MaxRunning: 1}},
		"Per without Starts":      {{Name: "api", Per: 1, MaxRunning: 1}},
		"negative Per":            {{Name: "api", Starts: 1, Per: -1}},
		"Unlimited with a number": {{Name: "api", MaxRunning: 1, Unlimited: true}},
		"overflow":                {{Name: "api", Starts: 1, Per: year, Burst: 65}},
	} {
		queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "queue"), limitedConfig(t, limits...))
		assert.ErrorIs(t, err, ErrInvalidInput, name)
		assert.Nil(t, queue)
	}
	_, err := resolveLimits([]Limit{{Name: "api", Starts: 1, Per: 70 * year}})
	require.ErrorIs(t, err, ErrInvalidInput)
	assert.Contains(t, err.Error(),
		"Burst 1 with Starts 1 and Per 613200h0m0s takes more than 64 years")
}

// runLimited processes records without a pause and returns when those of the limit started. Every
// commit takes that long on top. resolve ends each attempt.
func runLimited(
	t *testing.T,
	queue *Queue,
	workers int,
	length, commit time.Duration,
	resolve func(Delivery) error,
) *startTimes {
	t.Helper()
	if commit > 0 {
		hookQueueCommits(t, queue, func() { time.Sleep(commit) })
	}
	starts := &startTimes{}
	ctx, cancel := context.WithTimeout(t.Context(), length)
	defer cancel()
	var running sync.WaitGroup
	for range workers {
		running.Go(func() {
			for {
				deliveries, err := queue.Receive(ctx, 1+rand.IntN(4))
				if ctx.Err() != nil && err != nil {
					return
				}
				if !assert.NoError(t, err) {
					return
				}
				starts.add(queue, deliveries)
				for _, delivery := range deliveries {
					assert.NoError(t, resolve(delivery))
				}
			}
		})
	}
	running.Wait()
	return starts
}

func TestDefaultBurstOfASlowRateStartsNoTwoAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, limitedConfig(t, Limit{Name: "api", Starts: 2}))
		submitMany(t, queue, 0, 20, limitedEntry(0, "api"))
		starts := runLimited(t, queue, 4, 1200*time.Millisecond, 0, func(delivery Delivery) error {
			return errorOf(queue.AckBatch(t.Context(), []Token{delivery.Token}))
		})
		require.Len(t, starts.times, 3, "starts at 0, 0.5, and 1 seconds")
		for index, start := range starts.times[1:] {
			assert.GreaterOrEqual(t, start.Sub(starts.times[index]), 500*time.Millisecond)
		}
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestRateIsReachedAndNeverExceeded(t *testing.T) {
	for _, rate := range []Count{1, 2, 5, 10, 19, 100, 1000} {
		for _, hard := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/hard=%t", rate, hard), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					limit := Limit{Name: "api", Starts: rate, Per: time.Second}
					config := limitedConfig(t, limit)
					length := max(1500*time.Second/time.Duration(rate), 2*time.Second)
					commit, workers := time.Duration(0), 32
					if hard {
						length = max(300*time.Second/time.Duration(rate), 2*time.Second)
						commit, workers = 15*time.Millisecond, 600
						config.Durability = Synchronized
						config.Runtime.Group.MaxDelay = 200 * time.Millisecond
						// Each record then takes a claim for two such waits.
						config.Runtime.Delivery.Items = 2048
						config.Runtime.Delivery.Retained = 16 << 20
						config.Runtime.Progress = CommandBudget{Commands: 1024, Retained: 8 << 20}
						config.Runtime.Group.Commands = 1024
						config.Runtime.Group.Operations = 4096
					}
					queue := openInBubble(t, config)
					total := uint64(length.Seconds()*float64(rate)*1.1) + 200
					submitMany(t, queue, 0, total, limitedEntry(0, "api"))
					var submitters sync.WaitGroup
					if hard {
						ctx, cancel := context.WithTimeout(t.Context(), length)
						defer cancel()
						for producer := range 32 {
							submitters.Go(func() {
								for sequence := uint64(0); ctx.Err() == nil; sequence++ {
									id := ID{Producer: [16]byte{byte(producer + 1)}, Sequence: sequence}
									entry := Entry{ID: id, RunAt: time.Now().Add(day)}
									_, _ = queue.SubmitBatch(ctx, []Entry{entry})
								}
							})
						}
					}
					starts := runLimited(t, queue, workers, length, commit, func(delivery Delivery) error {
						return errorOf(queue.AckBatch(t.Context(), []Token{delivery.Token}))
					})
					submitters.Wait()
					checkBound(t, limit, starts.times)
					settings, err := limit.settings()
					require.NoError(t, err)
					reached := float64(len(starts.times)-int(settings.Burst)) / length.Seconds()
					t.Logf("%.1f%% of %d a second", 100*reached/float64(rate), rate)
					possible := float64(rate)
					if settings.Burst == 1 {
						// Nothing makes up for a start that waits for a commit.
						possible = 1 / (limit.Per/time.Duration(rate) + commit).Seconds()
					}
					assert.GreaterOrEqual(t, reached, 0.95*possible-1/length.Seconds())
					require.NoError(t, queue.Close(t.Context()))
				})
			})
		}
	}
}

func TestLimitKeepsBothBoundsWhateverEndsAnAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := Limit{Name: "api", Starts: 50, Burst: 4, MaxRunning: 3}
		config := limitedConfig(t, limit)
		config.Runtime.Delivery.Items = 8
		config.Runtime.Delivery.ReceiveItems = 8
		config.Retry.Policy = retryAfter(20 * time.Millisecond)
		queue := openInBubble(t, config)
		for sequence := range uint64(120) {
			entry := limitedEntry(sequence, "api")
			entry.Priority = lane(sequence % 3).priority()
			submitEntries(t, queue, entry)
		}
		running, most := 0, 0
		var mu sync.Mutex
		change := func(by int) {
			mu.Lock()
			defer mu.Unlock()
			running += by
			most = max(most, running)
		}
		starts := runLimited(t, queue, 6, 20*time.Second, 0, func(delivery Delivery) error {
			change(1)
			time.Sleep(rand.N(60 * time.Millisecond))
			change(-1)
			switch rand.IntN(6) {
			case 0:
				return errorOf(queue.Release(t.Context(), delivery.Token))
			case 1:
				request := SnoozeRequest{Token: delivery.Token, Delay: time.Millisecond}
				return errorOf(queue.Snooze(t.Context(), request))
			case 2:
				return errorOf(queue.Fail(t.Context(), FailRequest{Token: delivery.Token, Err: errWork}))
			case 3:
				_, err := queue.RetryNow(t.Context(), ID{Sequence: rand.Uint64N(120)})
				if err != nil {
					assert.ErrorIs(t, err, ErrConflict)
				}
			}
			return errorOf(queue.AckBatch(t.Context(), []Token{delivery.Token}))
		})
		checkBound(t, limit, starts.times)
		assert.Equal(t, int(limit.MaxRunning), most)
		assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems, "every record ends")
		require.NoError(t, queue.Close(t.Context()))
	})
}

// One worker is always busy with urgent records that have no limit.
func TestLimitSharesItsStartsAndStopsNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := limitedConfig(t, Limit{Name: "a", Starts: 10}, Limit{Name: "b", MaxRunning: 1})
		config.Policy.MaxPendingItems = 16_384
		config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 8, 8
		queue := openInBubble(t, config)
		submit := func(first, count uint64, limit string, priority Priority) {
			entry := limitedEntry(0, limit)
			entry.Priority = priority
			submitMany(t, queue, first, count, entry)
		}
		submit(40_000, 1000, "a", PriorityLow)
		submit(30_000, 1000, "a", PriorityHigh)
		submit(20_000, 1000, "b", PriorityLow)
		submit(0, 9000, "", PriorityHigh)
		received := map[uint64]int{}
		// The first record of each priority comes back until the end.
		ended, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		for {
			deliveries, err := queue.Receive(ended, 1)
			if err != nil {
				break
			}
			sequence := deliveries[0].ID.Sequence
			received[sequence/10_000]++
			time.Sleep(10 * time.Millisecond)
			if sequence%10_000 == 0 {
				releaseHeld(t, queue, deliveries[0].Token)
				received[sequence]++
				continue
			}
			ackOne(t, queue, deliveries[0])
		}
		limited := received[3] + received[4]
		assert.InDelta(t, limited/10, received[4], 3, "low ones get one start in ten")
		assert.Greater(t, limited, 150)
		assert.Greater(t, received[2], 50, "another limit with low records")
		assert.Greater(t, received[0], 4000)
		assert.InDelta(t, received[3]/10, received[30_000], 4, "a released one gets one load in ten")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestGroupsTakeTurnsForAScarceClaim(t *testing.T) {
	config := limitedConfig(t, Limit{Name: "a", Unlimited: true}, Limit{Name: "b", Unlimited: true})
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 1, 1
	queue, _ := openTestQueue(t, config)
	for index, limit := range []string{"", "a", "b"} {
		submitMany(t, queue, 1000*uint64(index), 30, limitedEntry(0, limit))
	}
	received := map[uint64]int{}
	for range 30 {
		delivery := receiveOne(t, queue)
		received[delivery.ID.Sequence/1000]++
		ackOne(t, queue, delivery)
	}
	assert.Equal(t, map[uint64]int{0: 10, 1: 10, 2: 10}, received)
}

// The low record of the limit has the turn of the lower lanes. Hundreds of low records without a
// limit are loaded before it, and they must not hold up the urgent ones of the limit.
func TestDueRecordDoesNotWaitInALongLine(t *testing.T) {
	queue, _ := openTestQueue(t, limitedConfig(t, Limit{Name: "api", MaxRunning: 1}))
	submit := func(sequence uint64, count int, limit string, priority Priority) {
		entries := make([]Entry, count)
		for index := range entries {
			entries[index] = limitedEntry(sequence+uint64(index), limit)
			entries[index].Priority = priority
		}
		submitEntries(t, queue, entries...)
	}
	submit(1000, 10, "api", PriorityHigh)
	held := receiveSequence(t, queue, 1000)
	submit(2000, 1, "api", PriorityLow)
	submit(0, 200, "", PriorityLow)
	settleLoads(t, queue)
	for sequence := uint64(1001); sequence < 1009; sequence++ {
		ackOne(t, queue, held)
		settleLoads(t, queue)
		held = receiveSequence(t, queue, sequence)
	}
	// After nine high records, Receive gives the other low ones their turn, but only one.
	for _, want := range []uint64{0, 2000, 1009} {
		ackOne(t, queue, held)
		settleLoads(t, queue)
		held = receiveSequence(t, queue, want)
	}
}

func TestUrgentRecordTakesThePlaceWithinItsLimit(t *testing.T) {
	for _, limits := range []int{1, 16} {
		synctest.Test(t, func(t *testing.T) {
			configured := make([]Limit, limits)
			for index := range configured {
				configured[index] = Limit{Name: fmt.Sprint(index), MaxRunning: 1}
			}
			queue := openInBubble(t, limitedConfig(t, configured...))
			for index := range uint64(limits) {
				low := limitedEntry(index, fmt.Sprint(index))
				low.Priority = PriorityLow
				submitEntries(t, queue, low)
			}
			settleLoads(t, queue)
			for index := range uint64(limits) {
				urgent := limitedEntry(100+index, fmt.Sprint(index))
				urgent.Priority = PriorityHigh
				submitEntries(t, queue, urgent)
			}
			settleLoads(t, queue)
			assert.Equal(t, Count(limits), queue.Snapshot().Delivery.Loaded)
			for index := range uint64(limits) {
				receiveSequence(t, queue, 100+index)
			}
			// With every place taken, Receive waits and holds no room for a start.
			ctx, cancel := context.WithCancel(t.Context())
			returned := make(chan error)
			go func() { returned <- errorOf(queue.Receive(ctx, 1)) }()
			synctest.Wait()
			assert.Equal(t, Count(1), queue.Snapshot().Delivery.Receivers)
			assert.Zero(t, queue.Snapshot().Progress.Commands)
			cancel()
			assert.ErrorIs(t, <-returned, context.Canceled)
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

func TestHungHoldersOfALimitStopOnlyIt(t *testing.T) {
	config := limitedConfig(t, Limit{Name: "api", MaxRunning: 2})
	config.Policy.MaxCodec = 0
	largest, err := deliveryCharge(config.Policy.MaxPayload, 0)
	require.NoError(t, err)
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 4, 4
	config.Runtime.Delivery.Retained = 3 * largest
	queue, _ := openTestQueue(t, config)
	submit := func(sequence uint64, limit string) {
		for each := range laneCount {
			entry := limitedEntry(sequence+uint64(each), limit)
			entry.Priority, entry.Payload = each.priority(), make([]byte, config.Policy.MaxPayload)
			submitEntries(t, queue, entry)
		}
	}
	for sequence := uint64(100); sequence < 160; sequence += 3 {
		submit(sequence, "api")
	}
	held, err := queue.Receive(t.Context(), 4)
	require.NoError(t, err)
	for len(held) < 2 {
		held = append(held, receiveOne(t, queue))
	}
	for sequence := uint64(0); sequence < 60; sequence += 3 {
		submit(sequence, "")
	}
	for range 60 {
		delivery := receiveOne(t, queue)
		require.Less(t, delivery.ID.Sequence, uint64(100))
		ackOne(t, queue, delivery)
	}
	ackOne(t, queue, held[0])
	assert.GreaterOrEqual(t, receiveOne(t, queue).ID.Sequence, uint64(100))
}

// reopen closes the queue and moves the stored rates, as if the clock had moved the other way.
func reopen(t *testing.T, queue *Queue, config Config, clock time.Duration) *Queue {
	t.Helper()
	directory := queue.opened.owner.path
	require.NoError(t, queue.Close(t.Context()))
	if clock != 0 {
		opened, err := startStore(t.Context(), directory, config)
		require.NoError(t, err)
		row := opened.limits[0]
		encoded := encodeUint64(uint64(max(row.nextFree-int64(clock), 0)))
		_, err = opened.storage.conn.ExecContext(t.Context(), updateLimitQuery, encoded[:], row.number)
		require.NoError(t, err)
		require.NoError(t, opened.close())
	}
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	return queue
}

func TestRateSurvivesRestarts(t *testing.T) {
	for name, test := range map[string]struct {
		clock  time.Duration
		starts int
	}{
		"no change": {0, 5}, "clock back": {-year, 4}, "clock forward": {year, 6},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := limitedConfig(t, Limit{Name: "api", Starts: 1, Per: day, Burst: 2})
				queue := openInBubble(t, config)
				submitMany(t, queue, 0, 20, limitedEntry(0, "api"))
				starts := 0
				for hour := range 3*24 + 1 {
					clock := time.Duration(0)
					if hour == 6 {
						clock = test.clock
					}
					session := config
					if hour == 30 {
						session.Limits = nil
					}
					queue = reopen(t, queue, session, clock)
					ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
					for {
						deliveries, err := queue.Receive(ctx, 1)
						if err != nil {
							break
						}
						starts++
						ackOne(t, queue, deliveries[0])
					}
					cancel()
				}
				assert.Equal(t, test.starts, starts)
				require.NoError(t, queue.Close(t.Context()))
			})
		})
	}
}

// TestLimitsHoldAcrossSessions runs random work in sessions that end in several ways, some of them
// without one of the limits, and then finishes everything.
func TestLimitsHoldAcrossSessions(t *testing.T) {
	// An even sequence has the first limit, and an odd one the second.
	limits := []Limit{{Name: "rate", Starts: 3, Per: time.Minute}, {Name: "running", MaxRunning: 2}}
	for range 12 {
		seed := rand.Uint64()
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				random := rand.New(rand.NewPCG(seed, 0))
				config := limitedConfig(t, limits...)
				config.Durability = ProcessCrash
				config.Retry = RetryConfig{Policy: retryAfter(time.Second), DeadRetention: -1}
				queue := openInBubble(t, config)
				directory, starts := queue.opened.owner.path, &startTimes{}
				const sessions = 5
				for session := range uint64(sessions) {
					for sequence := session * 20; sequence < (session+1)*20; sequence++ {
						entry := limitedEntry(sequence, limits[sequence%2].Name)
						entry.Priority = Priority(random.IntN(3) - 1)
						if random.IntN(3) == 0 {
							entry.SerialKey, entry.FreeSerialKeyWhenDead = "k", true
						}
						_, err := queue.SubmitBatch(t.Context(), []Entry{entry})
						require.True(t, err == nil || errors.Is(err, ErrUnknownLimit), "%v", err)
					}
					turns := 40
					if session == sessions-1 {
						turns = math.MaxInt
					}
					workLimited(t, queue, random, starts, turns)
					if session%2 == 0 {
						queue.Abort(nil)
					}
					// An abort is the terminal error.
					_ = queue.Close(t.Context())

					next := config
					if session < sessions-2 && random.IntN(2) == 0 {
						next.Limits = limits[random.IntN(2):][:1]
					}
					var err error
					pending := pendingOf(queue)
					queue, err = Open(t.Context(), directory, next)
					require.NoError(t, err)
					assert.Equal(t, pending, pendingOf(queue))
				}
				assert.Empty(t, pendingOf(queue))
				require.NoError(t, queue.Close(t.Context()))
				require.NotEmpty(t, starts.times)
				checkBound(t, limits[0], starts.times)
			})
		})
	}
}

// pendingOf returns the pending records of each limit that has some.
func pendingOf(queue *Queue) map[string]Count {
	pending := map[string]Count{}
	for _, limit := range queue.Limits() {
		if limit.Pending > 0 {
			pending[limit.Limit.Name] = limit.Pending
		}
	}
	return pending
}

// workLimited holds records and ends them at random until the turns are over or nothing is left.
func workLimited(
	t *testing.T,
	queue *Queue,
	random *rand.Rand,
	starts *startTimes,
	turns int,
) {
	t.Helper()
	var held []Delivery
	for range turns {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		deliveries, err := queue.Receive(ctx, 3)
		cancel()
		require.True(t, err == nil || errors.Is(err, context.DeadlineExceeded), "%v", err)
		if len(pendingOf(queue)) == 0 {
			return
		}
		held = append(held, deliveries...)
		for _, delivery := range deliveries {
			if delivery.ID.Sequence%2 == 0 {
				starts.add(queue, []Delivery{delivery})
			}
		}
		for _, limit := range queue.Limits() {
			require.True(t, limit.Configured || limit.Held == 0)
			require.True(t, limit.Limit.MaxRunning == 0 || limit.Held <= limit.Limit.MaxRunning)
		}
		for len(held) > 0 && random.IntN(4) > 0 {
			token := held[0].Token
			held = held[1:]
			switch random.IntN(6) {
			case 0:
				_, err = queue.Fail(t.Context(), FailRequest{Token: token, Err: errWork})
			case 1:
				_, err = queue.Snooze(t.Context(), SnoozeRequest{Token: token, Delay: time.Minute})
			case 2:
				_, err = queue.Release(t.Context(), token)
			default:
				_, err = queue.AckBatch(t.Context(), []Token{token})
			}
			require.NoError(t, err)
		}
	}
}

func TestRateSurvivesASessionWithoutItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := limitedConfig(t, Limit{Name: "api", Starts: 1, Per: day, Burst: 2})
		queue := openInBubble(t, config)
		submitMany(t, queue, 0, 2, limitedEntry(0, "api"))
		started := time.Now()
		for range 2 {
			ackOne(t, queue, receiveOne(t, queue))
		}
		without := config
		without.Limits = nil
		queue = reopen(t, queue, without, 0)
		assert.Equal(t, []LimitStats{{Limit: Limit{Name: "api"}}}, queue.Limits())
		queue = reopen(t, queue, config, 0)
		submitEntries(t, queue, limitedEntry(2, "api"))
		receiveSequence(t, queue, 2)
		assert.Equal(t, day, time.Since(started))
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestFullBurstNeedsNoTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, limitedConfig(t, Limit{Name: "api", Starts: 1}))
		next := func() time.Time {
			settleLoads(t, queue)
			synctest.Wait()
			queue.mu.Lock()
			defer queue.mu.Unlock()
			return queue.nextRoomLocked()
		}
		submitMany(t, queue, 0, 4, limitedEntry(0, "api"))
		assert.Zero(t, next(), "loaded records take the whole burst, so time gives no room")
		started := time.Now()
		receiveSequence(t, queue, 0)
		assert.Equal(t, started.Add(time.Second), next())
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestLimitsShowTheValuesThatApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openInBubble(t, limitedConfig(t, Limit{Name: "api", Starts: 2}))
		submitMany(t, queue, 0, 4, limitedEntry(0, "api"))
		started := time.Now()
		receiveSequence(t, queue, 0)
		time.Sleep(time.Minute)
		receiveSequence(t, queue, 1)
		stats := queue.Limits()[0]
		assert.Equal(t, Limit{Name: "api", Starts: 2, Per: time.Second, Burst: 1}, stats.Limit)
		assert.Equal(t, started.Round(0), stats.HeldSince)
		assert.Equal(t, []Count{2, 2}, []Count{stats.Held, stats.Ready})
		require.NoError(t, queue.Close(t.Context()))
	})
}

type slowReads struct{ count int }

func (r *slowReads) BeforeDeliveryRead() {
	r.count++
	time.Sleep(time.Millisecond)
}

func TestLoadingDoesNotOutlastTheDelayOfAGroup(t *testing.T) {
	for name, test := range map[string]struct {
		limited string
		reads   int
	}{
		"nothing for the limit": {"", 0}, "records of the limit": {"api", 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := limitedConfig(t, Limit{Name: "api", Starts: 1000})
				config.Runtime.Delivery.scanRows = 1
				config.Runtime.Group.MaxDelay = 5 * time.Millisecond / 2
				queue := groupFixture(t, config)
				var entries []Entry
				for sequence := range uint64(50) {
					entries = append(entries, limitedEntry(sequence, test.limited))
				}
				submission := submitCommand(entries...)
				submission.limits = queue.limitNumbers(entries)
				runGroup(t, queue, submission)
				reads := &slowReads{}
				queue.deliveryObserver, queue.deliveryDirty = reads, true

				first := submitCommand(Entry{ID: ID{Sequence: 50}})
				first.used, first.handed, first.sequence = true, true, 1
				started := time.Now()
				queue.mu.Lock()
				group := queue.collectGroupLocked(t.Context(), &queue.ordinary, first)
				queue.mu.Unlock()
				assert.Equal(t, 1, group.count)
				assert.Equal(t, test.reads, reads.count)
				longest := max(config.Runtime.Group.MaxDelay, time.Duration(test.reads)*time.Millisecond)
				assert.Equal(t, longest, time.Since(started))
			})
		})
	}
}

func TestRecordsOfAnUnknownLimitAreHeldBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := limitedConfig(
			t, Limit{Name: "old", Starts: 5, Burst: 2}, Limit{Name: "kept", MaxRunning: 1},
		)
		config.Retry.Policy = retryAfter(time.Minute)
		queue := openInBubble(t, config)
		for sequence := range uint64(3) {
			submitEntries(t, queue, limitedEntry(sequence, "old"))
		}
		failOne(t, queue, FailRequest{})
		flagged := flagged(3, "work")
		flagged.LimitName = "old"
		submitEntries(t, queue, flagged)
		receiveSequence(t, queue, 1) // The next Open settles this attempt.
		ready := time.Now()

		renamed := config
		renamed.Limits = []Limit{{Name: "new", Starts: 5}, {Name: "kept", MaxRunning: 1}}
		queue = reopen(t, queue, renamed, 0)
		assert.Equal(t, Count(2), queue.Limits()[2].Ready)
		err := errorOf(queue.SubmitBatch(t.Context(), []Entry{limitedEntry(9, "old")}))
		require.ErrorIs(t, err, ErrUnknownLimit)
		assert.Contains(t, err.Error(), `"old"`)
		assert.ErrorIs(t, errorOf(queue.SubmitBatch(
			t.Context(), []Entry{limitedEntry(9, "none")},
		)), ErrUnknownLimit)
		submitEntries(t, queue, limitedEntry(1, "old"), limitedEntry(2, "none"))
		flagged.ID.Sequence = 10
		result, err := queue.SubmitBatch(t.Context(), []Entry{flagged})
		require.NoError(t, err)
		assert.Equal(t, []SkippedEntry{{ID: flagged.ID, WaitingID: ID{Sequence: 3}}}, result.Skipped)

		submitEntries(t, queue, limitedEntry(20, "new"), Entry{ID: ID{Sequence: 21}})
		queue.StopAdmission()
		ackOne(t, queue, receiveOne(t, queue))
		ackOne(t, queue, receiveOne(t, queue))
		_, err = queue.Receive(t.Context(), 1)
		assert.ErrorIs(t, err, ErrDrained, "neither the ready ones nor the retry count")
		assert.Equal(t, ready, time.Now())
		time.Sleep(2 * time.Minute)
		_, err = queue.Receive(t.Context(), 1)
		assert.ErrorIs(t, err, ErrDrained)
		checkReason(t, queue, 1, ReasonLimited, "ready since 00:00 UTC, "+
			`but its limit "old" is not in the configuration of this session`)
		limits := queue.Limits()
		require.Len(t, limits, 3)
		old := LimitStats{Limit: Limit{Name: "old"}, Pending: 4, Ready: 4, BacklogSince: ready}
		assert.Equal(t, old, limits[2])
		assert.Zero(t, queue.Snapshot().BacklogSince)

		dropSequence(t, queue, 3)
		lifted := config
		lifted.Limits = []Limit{{Name: "old", Unlimited: true}}
		queue = reopen(t, queue, lifted, 0)
		started := time.Now()
		for range 3 {
			ackOne(t, queue, receiveOne(t, queue))
		}
		assert.Equal(t, started, time.Now())
		assert.Len(t, queue.Limits(), 1, "nothing uses the other names")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestStoreHoldsAtMost64Limits(t *testing.T) {
	config := limitedConfig(t)
	queue, directory := openTestQueue(t, config)
	require.NoError(t, queue.Close(t.Context()))
	for first := range 4 {
		config.Limits = nil
		for index := range maxLimits {
			name := fmt.Sprint(first*maxLimits + index)
			config.Limits = append(config.Limits, Limit{Name: name, MaxRunning: 1})
		}
		queue, err := Open(t.Context(), directory, config)
		require.NoError(t, err)
		for index, limit := range config.Limits {
			sequence := uint64(first*maxLimits + index)
			submitEntries(t, queue, limitedEntry(sequence, limit.Name))
		}
		require.NoError(t, queue.Close(t.Context()))
	}
	config.Limits[3].Name = "another"
	_, err := Open(t.Context(), directory, config)
	require.ErrorIs(t, err, ErrCapacity)
	assert.NotErrorIs(t, err, ErrStorage)
	config.Limits = config.Limits[:1]
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Len(t, queue.Limits(), maxStoredLimits)
	dropSequence(t, queue, 7)
	require.NoError(t, queue.Close(t.Context()))
	config.Limits = append(config.Limits, Limit{Name: "another", MaxRunning: 1})
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	submitEntries(t, queue, limitedEntry(100, "another"))
	receiveSequence(t, queue, 48)
	require.NoError(t, queue.Close(t.Context()))
}

func TestExplainLimitedRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := limitedConfig(t, Limit{Name: "rate", Starts: 1, Per: time.Minute, Burst: 1},
			Limit{Name: "running", MaxRunning: 1})
		queue := openInBubble(t, config)
		submitEntries(t, queue, limitedEntry(1, "rate"), limitedEntry(2, "rate"),
			limitedEntry(3, "running"), limitedEntry(4, "running"))
		settleLoads(t, queue)
		checkReason(t, queue, 1, ReasonLoaded,
			"ready since 00:00 UTC and loaded, "+
				"and waits for a Receive call, but none is waiting")
		checkReason(t, queue, 4, ReasonLimited, "ready since 00:00 UTC, "+
			`but loaded records of its limit "running" go first and wait for a Receive call, `+
			"but none is waiting")
		explanation, err := queue.Explain(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		assert.Equal(t, LimitCauseLoaded, explanation.LimitCause)
		assert.Zero(t, explanation.NextStart)
		explanation.Delivery.Receivers = 1
		assert.True(t, strings.HasSuffix(explanation.String(), "wait for a Receive call"))
		started := time.Now()
		receiveSequence(t, queue, 1)
		time.Sleep(5 * time.Second)
		held := receiveSequence(t, queue, 3)
		checkReason(t, queue, 3, ReasonHeld, "held by a caller since 00:00 UTC")
		checkReason(t, queue, 2, ReasonLimited,
			`ready since 00:00 UTC, but its limit "rate" allows the next start in 55s`)
		checkReason(t, queue, 4, ReasonLimited, "ready since 00:00 UTC, "+
			`but its limit "running" has no free place, and producer/3 is held by a caller since 00:00 UTC`)
		explanation, err = queue.Explain(t.Context(), ID{Sequence: 4})
		require.NoError(t, err)
		record, err := queue.LookupRecord(t.Context(), held.ID)
		require.NoError(t, err)
		assert.Equal(t, record, explanation.LongestHeld)
		assert.Equal(t, LimitCauseRunning, explanation.LimitCause)
		explanation, err = queue.Explain(t.Context(), ID{Sequence: 2})
		require.NoError(t, err)
		assert.True(t, started.Add(time.Minute).Equal(explanation.NextStart))
		assert.Equal(t, LimitCauseRate, explanation.LimitCause)

		time.Sleep(time.Second)
		limits := queue.Limits()
		assert.Zero(t, queue.Snapshot().BacklogSince)
		assert.Equal(t, []LimitStats{
			{Limit: config.Limits[0], Configured: true, Pending: 2, Ready: 1, Held: 1,
				NextStart: started.Add(time.Minute).Round(0),
				HeldSince: started.Round(0), BacklogSince: limits[0].BacklogSince},
			{Limit: config.Limits[1], Configured: true, Pending: 2, Ready: 1, Held: 1,
				HeldSince: started.Add(5 * time.Second).Round(0), BacklogSince: limits[1].BacklogSince},
		}, limits)
		assert.False(t, limits[0].BacklogSince.IsZero() || limits[1].BacklogSince.IsZero())
		queue.StopAdmission()
		receiveSequence(t, queue, 2)
		assert.Equal(t, time.Minute, time.Since(started), "a drain waits for the limit")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestReadyListMergesTheLimits(t *testing.T) {
	config := limitedConfig(t, Limit{Name: "a", MaxRunning: 1}, Limit{Name: "b", MaxRunning: 1})
	queue, directory := openTestQueue(t, config)
	var want []uint64
	for each := range laneCount {
		for index, limit := range []string{"b", "", "a", "a", "", "b"} {
			entry := limitedEntry(10*uint64(each)+uint64(index), limit)
			entry.Priority = each.priority()
			submitEntries(t, queue, entry)
			want = append(want, entry.ID.Sequence)
		}
	}
	require.NoError(t, queue.Close(t.Context()))
	config.Limits = config.Limits[:1]
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	for _, limit := range []int{1, 4, 0} {
		query := RecordQuery{List: ListReady, Limit: limit}
		records, _ := walkList(t, queue, query, func(int) {})
		assert.Equal(t, want, sequencesOf(records), "pages of %d", limit)
		assert.Equal(t, []string{"b", "", "a"},
			[]string{records[0].LimitName, records[1].LimitName, records[2].LimitName})
	}
	require.NoError(t, queue.Close(t.Context()))
}

func TestEqualWorkHasTheSameLimit(t *testing.T) {
	queue, _ := openTestQueue(t, limitedConfig(
		t, Limit{Name: "a", MaxRunning: 1}, Limit{Name: "b", MaxRunning: 1},
	))
	first := uint64(0)
	for _, key := range []string{"", "key"} {
		entry := func(offset uint64, limit string) Entry {
			equal := flagged(first+offset, "work"+key)
			equal.LimitName, equal.SerialKey = limit, key
			return equal
		}
		assert.Empty(t, submitFlagged(t, queue, entry(0, "a"), entry(1, "b"), entry(2, "")))
		if key == "" {
			assert.Equal(t, []SkippedEntry{skipped(3, 0), skipped(4, 1)},
				submitFlagged(t, queue, entry(3, "a"), entry(4, "b")))
		} else {
			assert.Empty(t, submitFlagged(t, queue, entry(3, "a")))
			assert.Equal(t, []SkippedEntry{skipped(first+4, first+3)},
				submitFlagged(t, queue, entry(4, "a")))
		}
		first += 10
	}
}

func TestValidationRefusesBrokenLimits(t *testing.T) {
	config := limitedConfig(t, Limit{Name: "a", Starts: 1}, Limit{Name: "b", MaxRunning: 1})
	queue, directory := openTestQueue(t, config)
	submitEntries(t, queue, limitedEntry(0, "a"), limitedEntry(1, "b"), Entry{ID: ID{Sequence: 2}})
	for range 2 {
		ackOne(t, queue, receiveOne(t, queue))
	}
	require.NoError(t, queue.Close(t.Context()))
	request := resizeRequest(t, directory)
	request.Next.MaxPendingItems--
	result, err := Resize(t.Context(), directory, request)
	require.NoError(t, err)
	require.Equal(t, Applied, result.Decision)
	config.Policy = request.Next
	files := readFiles(t, directory)
	for _, statement := range []string{
		"UPDATE receipts SET limit_number=3 WHERE state=0",
		"UPDATE receipts SET limit_number=x'01' WHERE state=0",
		"UPDATE receipts SET limit_number=1 WHERE state=1",
		"UPDATE limits SET number=65 WHERE number=1",
		"UPDATE limits SET name=x'' WHERE number=2",
		"UPDATE limits SET name='text' WHERE number=2",
		"UPDATE limits SET next_free=x'8000000000000000' WHERE number=2",
		"UPDATE limits SET next_free=x'01' WHERE number=2",
	} {
		t.Run(statement, func(t *testing.T) {
			damaged := t.TempDir()
			writeFiles(t, damaged, files)
			editStore(t, damaged, "PRAGMA ignore_check_constraints=ON; "+statement)
			_, err := Open(t.Context(), damaged, config)
			assert.ErrorIs(t, err, ErrStorage)
		})
	}
}

func TestLimitsOnAFullDatabase(t *testing.T) {
	config := limitedConfig(t, Limit{Name: strings.Repeat("a", maxLimitName), Starts: 1_000_000})
	config.Policy.DatabaseLimit = 1 << 20
	queue, directory := openTestQueue(t, config)
	entry := limitedEntry(0, config.Limits[0].Name)
	entry.Payload = make([]byte, 1000)
	for {
		err := errorOf(queue.SubmitBatch(t.Context(), []Entry{entry}))
		if err != nil {
			require.ErrorIs(t, err, ErrCapacity)
			break
		}
		entry.ID.Sequence++
	}
	require.NoError(t, queue.Close(t.Context()))
	for index := range maxLimits - 1 {
		name := strings.Repeat(string(rune('b'+index)), maxLimitName)
		config.Limits = append(config.Limits, Limit{Name: name, Starts: 1})
	}
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	for range entry.ID.Sequence {
		ackOne(t, queue, receiveOne(t, queue))
	}
	entry.LimitName = config.Limits[maxLimits-1].Name
	submitEntries(t, queue, entry)
	receiveSequence(t, queue, entry.ID.Sequence)
	require.NoError(t, queue.Close(t.Context()))
}
