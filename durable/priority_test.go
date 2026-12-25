//go:build linux || darwin

package durable

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// submitPriority submits count records whose sequences start at first.
func submitPriority(t *testing.T, queue *Queue, priority Priority, first uint64, count int) {
	t.Helper()
	entries := make([]Entry, count)
	for index := range entries {
		entries[index] = Entry{ID: ID{Sequence: first + uint64(index)}, Priority: priority}
	}
	submitEntries(t, queue, entries...)
	settleLoads(t, queue)
}

// settleLoads returns after the next loads, because the coordinator loads before each command.
func settleLoads(t *testing.T, queue *Queue) {
	t.Helper()
	_, err := queue.Lookup(t.Context(), nil)
	require.NoError(t, err)
}

func claimsConfig(t *testing.T, claims Count) Config {
	t.Helper()
	config := retryConfig(t, 0, 0)
	config.Durability = ProcessCrash
	config.Runtime.Delivery.Items = claims
	config.Runtime.Delivery.ReceiveItems = min(claims, config.Runtime.Delivery.ReceiveItems)
	return config
}

// priorityOfSequence is the priority of a record in tests that number their lanes by thousands.
func priorityOfSequence(sequence uint64) Priority { return lane(sequence / 1000).priority() }

func TestPrioritiesShareAFullLoad(t *testing.T) {
	for _, test := range []struct{ claims, scanRows Count }{{1, 1}, {2, 1}, {256, 256}} {
		t.Run(fmt.Sprint(test.claims), func(t *testing.T) {
			t.Parallel()
			config := claimsConfig(t, test.claims)
			config.Runtime.Delivery.ScanRows = test.scanRows
			queue, _ := openTestQueue(t, config)
			submitPriority(t, queue, PriorityHigh, 0, 256)
			submitPriority(t, queue, PriorityNormal, 1000, 40)
			submitPriority(t, queue, PriorityLow, 2000, 40)
			// Both are behind the cursors of their lanes, and still get a share.
			released := map[uint64]bool{0: true, 1000: true}
			received := map[Priority]int{}
			for range 200 {
				delivery := receiveOne(t, queue)
				sequence := delivery.ID.Sequence
				received[priorityOfSequence(sequence)]++
				if released[sequence] {
					delete(released, sequence)
					releaseHeld(t, queue, delivery.Token)
					continue
				}
				ackOne(t, queue, delivery)
			}
			assert.Equal(t, map[Priority]int{
				PriorityHigh: 180, PriorityNormal: 18, PriorityLow: 2,
			}, received)
			if test.claims == 256 {
				return // The released ones loaded again behind most of the others.
			}
			for _, sequence := range []uint64{0, 1000} {
				_, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
				assert.ErrorIs(t, err, ErrNotFound, "record %d finished after its release", sequence)
			}
		})
	}
}

func TestUrgentRecordTakesThePlaceOfLoadedOnes(t *testing.T) {
	for _, test := range []struct{ claims, held Count }{{2, 0}, {16, 0}, {16, 14}, {256, 100}} {
		t.Run(fmt.Sprint(test), func(t *testing.T) {
			t.Parallel()
			queue, _ := openTestQueue(t, claimsConfig(t, test.claims))
			submitPriority(t, queue, PriorityLow, 0, 256)
			for sequence := range uint64(test.held) {
				receiveSequence(t, queue, sequence)
			}
			require.Equal(t, test.claims, claimsOf(queue))
			submitPriority(t, queue, PriorityHigh, 1000, 1)
			submitPriority(t, queue, PriorityNormal, 2000, 1)
			urgent := receiveSequence(t, queue, 1000)
			assert.Equal(t, Count(1), urgent.Attempt)
			if test.claims-test.held > 2 {
				receiveSequence(t, queue, 2000)
			}
			// The unloaded records come back in their places, without a failed attempt.
			ackOne(t, queue, urgent)
			for sequence := uint64(test.held); sequence < 256; sequence++ {
				delivery := receiveOne(t, queue)
				if delivery.ID.Sequence == 2000 {
					delivery = receiveOne(t, queue)
				}
				require.Equal(t, sequence, delivery.ID.Sequence)
				require.Equal(t, Count(1), delivery.Attempt)
				ackOne(t, queue, delivery)
			}
		})
	}
}

func TestBurstOfUrgentRecordsDoesNotStall(t *testing.T) {
	for _, test := range []struct {
		claims, limit Count
		burst         int
	}{{40, 1, 30}, {40, 40, 30}, {11, 1, 10}} {
		t.Run(fmt.Sprint(test), func(t *testing.T) {
			t.Parallel()
			config := claimsConfig(t, test.claims)
			config.Runtime.Delivery.ReceiveItems = test.limit
			queue, _ := openTestQueue(t, config)
			submitPriority(t, queue, PriorityLow, 2000, 60)
			submitPriority(t, queue, PriorityHigh, 0, test.burst)
			urgent, low, wantLow := 0, 0, (test.burst-1)/9
			// No record ends, so only unloading makes room. In the last case, a Receive must allow it.
			for urgent < test.burst && low <= wantLow {
				deliveries, err := queue.Receive(t.Context(), int(test.limit))
				require.NoError(t, err)
				for _, delivery := range deliveries {
					if priorityOfSequence(delivery.ID.Sequence) == PriorityHigh {
						urgent++
					} else if urgent < test.burst {
						low++
					}
				}
			}
			assert.Equal(t, wantLow, low, "low ones before the last urgent one")
		})
	}
}

// openSmallMemory returns the largest payload too. Its charge fits halves/2 times.
func openSmallMemory(t *testing.T, claims Count, halves Bytes) (*Queue, []byte) {
	t.Helper()
	config := claimsConfig(t, claims)
	config.Policy.MaxCodec = 0
	largest, err := deliveryCharge(config.Policy.MaxPayload, 0)
	require.NoError(t, err)
	config.Runtime.Delivery.Retained = halves * largest / 2
	queue, _ := openTestQueue(t, config)
	return queue, make([]byte, config.Policy.MaxPayload)
}

// The turn of normal is due, but its large record waits for memory. A Receive then takes the low
// record that gave it a claim, so an urgent one must load in its place.
func TestReceiveWakesTheMostUrgentLane(t *testing.T) {
	queue, large := openSmallMemory(t, 15, 3)
	submitEntries(t, queue, Entry{ID: ID{Sequence: 2000}, Priority: PriorityLow, Payload: large})
	receiveSequence(t, queue, 2000)
	submitPriority(t, queue, PriorityNormal, 1000, 9)
	for sequence := range uint64(9) {
		ackOne(t, queue, receiveSequence(t, queue, 1000+sequence))
	}
	submitPriority(t, queue, PriorityLow, 2001, 2)
	submitPriority(t, queue, PriorityNormal, 1009, 3)
	submitPriority(t, queue, PriorityHigh, 0, 9)
	for sequence := range uint64(9) {
		receiveSequence(t, queue, sequence)
	}
	submitEntries(t, queue, Entry{ID: ID{Sequence: 1012}, Payload: large})
	submitPriority(t, queue, PriorityHigh, 9, 1)

	receiveSequence(t, queue, 2001)
	receiveSequence(t, queue, 9)
}

func TestLaneIsChosenAgainAfterAReceive(t *testing.T) {
	queue := groupFixture(t, claimsConfig(t, 5))
	entries := make([]Entry, 7)
	for index, priority := range []Priority{-1, -1, 0, 0, 0, 0, 1} {
		entries[index] = Entry{ID: ID{Sequence: uint64(index)}, Priority: priority}
	}
	runGroup(t, queue, submitCommand(entries[:5]...))
	require.NoError(t, queue.dispatch(t.Context()))
	runGroup(t, queue, submitCommand(entries[5:]...))
	queue.deliveryDirty = true
	queue.unlimited.loadTurns.highs = higherPerLower
	chosen, _ := queue.chooseLaneLocked(time.Now())
	require.Equal(t, normalLane, chosen.lane, "it can unload a low record")
	position, _, err := queue.nextDelivery(t.Context(), chosen)
	require.NoError(t, err)

	queue.receiveTurns.normals = higherPerLower
	queue.claims[queue.takeLoadedLocked()].acquired = true
	_, err = queue.loadDelivery(t.Context(), chosen, position)
	require.NoError(t, err)
	require.True(t, queue.deliveryDirty, "no later Receive may come")
	require.NoError(t, queue.dispatch(t.Context()))
	assert.Equal(t, 1, queue.loaded[highLane].count)
	assert.False(t, queue.deliveryDirty)
}

// Each lane has loaded records of ten bytes, and no memory is free.
func TestMakeRoomUnloadsOnlyWhatItMust(t *testing.T) {
	for name, test := range map[string]struct {
		loaded, left [laneCount]int
		charge       Bytes
		ok           bool
	}{
		"lowest lane first":         {[laneCount]int{0, 3, 3}, [laneCount]int{0, 3, 1}, 20, true},
		"then the next one":         {[laneCount]int{0, 3, 3}, [laneCount]int{0, 2, 1}, 21, true},
		"nothing if not enough":     {[laneCount]int{0, 3, 3}, [laneCount]int{0, 3, 3}, 41, false},
		"a tenth stays":             {[laneCount]int{8, 0, 2}, [laneCount]int{8, 0, 1}, 1, true},
		"a tenth stays, rounded up": {[laneCount]int{9, 0, 2}, [laneCount]int{9, 0, 2}, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			queue := &Queue{}
			for each, count := range test.loaded {
				for order := range uint64(count) {
					queue.claims = append(queue.claims, claim{
						used: true, lane: lane(each), line: lane(each), order: encodeUint64(order), charge: 10,
					})
					queue.addLoadedLocked(len(queue.claims) - 1)
				}
				queue.unlimited.lanes[each].main.order = encodeUint64(uint64(count))
			}
			queue.deliveryRetained = Bytes(10 * len(queue.claims))
			queue.config.Runtime.Delivery.Retained = queue.deliveryRetained

			index, ok := queue.makeRoomLocked(&queue.unlimited, highLane, test.charge)
			require.Equal(t, test.ok, ok && !queue.claims[index].used)
			for each, line := range queue.loaded {
				assert.Equal(t, test.left[each], line.count, "%v", lane(each).priority())
				require.Len(t, queue.unlimited.lanes[each].listed, test.loaded[each]-line.count)
				for index, position := range queue.unlimited.lanes[each].listed {
					assert.Equal(t, encodeUint64(uint64(line.count+index)), position.order)
				}
			}
		})
	}
}

func TestUrgentRecordAndMemory(t *testing.T) {
	queue, large := openSmallMemory(t, 8, 5)
	entry := func(sequence uint64, priority Priority, payload []byte) Entry {
		return Entry{ID: ID{Sequence: sequence}, Priority: priority, Payload: payload}
	}
	for sequence := range uint64(3) {
		submitEntries(t, queue, entry(sequence, PriorityLow, large))
	}
	settleLoads(t, queue)
	require.Equal(t, Count(2), claimsOf(queue), "record 2 waits for memory")

	submitEntries(t, queue, entry(10, PriorityHigh, nil))
	settleLoads(t, queue)
	require.Equal(t, Count(3), claimsOf(queue), "there is room for a small one")
	submitEntries(t, queue, entry(11, PriorityHigh, large))
	settleLoads(t, queue)
	receiveSequence(t, queue, 10)
	receiveSequence(t, queue, 11)
	last := receiveSequence(t, queue, 0)
	settleLoads(t, queue)
	require.Equal(t, Count(3), claimsOf(queue))
	submitEntries(t, queue, entry(12, PriorityHigh, large))
	dropSequence(t, queue, 12)
	ackOne(t, queue, last)
	receiveSequence(t, queue, 1)
	dropSequence(t, queue, 2)
	assert.Zero(t, queue.Snapshot().Delivery.Loaded)
}

// Every second handler sees an urgent record arrive, which needs a claim, while normal records
// alone could fill the reserve of the lower lanes. The phase decides which loads are undone.
func TestLowRecordIsNotUnloadedForever(t *testing.T) {
	for _, claims := range []Count{2, 3, 16, 256} {
		for phase := range 2 {
			t.Run(fmt.Sprint(claims, " ", phase), func(t *testing.T) {
				t.Parallel()
				queue, _ := openTestQueue(t, claimsConfig(t, claims))
				submitPriority(t, queue, PriorityNormal, 1000, 256)
				submitPriority(t, queue, PriorityNormal, 1256, 200)
				submitPriority(t, queue, PriorityLow, 2000, 60)
				received := map[Priority]int{}
				held := receiveOne(t, queue)
				for turn := range 400 {
					next := receiveOne(t, queue)
					ackOne(t, queue, held)
					settleLoads(t, queue)
					if turn%2 == phase {
						submitPriority(t, queue, PriorityHigh, uint64(turn), 1)
					}
					held = next
					received[priorityOfSequence(held.ID.Sequence)]++
				}
				assert.GreaterOrEqual(t, received[PriorityHigh], 190)
				assert.GreaterOrEqual(t, received[PriorityLow], 15, "one in ten of about 200")
			})
		}
	}
}

func TestLargeBatchesKeepTheShares(t *testing.T) {
	config := claimsConfig(t, 256)
	config.Runtime.Delivery.ReceiveItems = 256
	queue, _ := openTestQueue(t, config)
	submitPriority(t, queue, PriorityNormal, 1000, 256)
	submitPriority(t, queue, PriorityNormal, 1256, 256)
	submitPriority(t, queue, PriorityLow, 2000, 40)
	for sequence := uint64(0); sequence < 1000; sequence += 250 {
		submitPriority(t, queue, PriorityHigh, sequence, 250)
	}
	received := map[Priority]int{}
	for batch := range 4 {
		deliveries, err := queue.Receive(t.Context(), 256)
		require.NoError(t, err)
		tokens := make([]Token, len(deliveries))
		for index, delivery := range deliveries {
			tokens[index] = delivery.Token
			// The first batch holds what loaded before the urgent records came.
			if batch > 0 {
				received[priorityOfSequence(delivery.ID.Sequence)]++
			}
		}
		_, err = queue.AckBatch(t.Context(), tokens)
		require.NoError(t, err)
		// The first turn of the coordinator fills the claims, and the second one unloads.
		settleLoads(t, queue)
		settleLoads(t, queue)
	}
	assert.InDelta(t, 768*9/10, received[PriorityHigh], 8)
	assert.InDelta(t, 768/100, received[PriorityLow], 2)
}

func TestUnloadedRecordDisplacesTheLastListedOne(t *testing.T) {
	position := func(order uint64) scanPosition { return scanPosition{order: encodeUint64(order)} }
	scan := deliveryScan{main: position(9)}
	scan.addPromoted(position(5), 2)
	scan.addPromoted(position(4), 2)
	scan.addUnloaded(position(8), 2)
	assert.Equal(t, []scanPosition{position(8), position(5)}, scan.listed)
	assert.Equal(t, 1, scan.released, "record 4 is only delayed")
}

// Each path runs with idle lanes and without the safety net, so only the path can wake its lane.
func TestEveryReadyRecordWakesItsLane(t *testing.T) {
	id := ID{Sequence: 1}
	for name, test := range map[string]struct {
		key    string
		change func(*testing.T, *Queue, Token)
	}{
		"release": {change: func(t *testing.T, queue *Queue, token Token) {
			_, err := queue.executeRelease(t.Context(), token)
			require.NoError(t, err)
		}},
		"refused start": {change: func(t *testing.T, queue *Queue, _ Token) {
			delivery := queue.claims[0].delivery
			_, err := queue.opened.storage.conn.ExecContext(t.Context(), "UPDATE receipts SET started=0")
			require.NoError(t, err)
			queue.finishLocked(&queue.progress, &command{
				kind: startCommand, deliveries: []Delivery{delivery},
			}, CommitResult{}, nil, ErrStopped)
		}},
		"due": {change: func(t *testing.T, queue *Queue, token Token) {
			runGroup(t, queue, &command{kind: snoozeCommand, token: token, snooze: &snooze{}})
			time.Sleep(2 * time.Millisecond)
			require.NoError(t, queue.moveDueRecords(t.Context()))
		}},
		"RetryNow": {change: func(t *testing.T, queue *Queue, token Token) {
			later := &snooze{delay: time.Hour}
			runGroup(t, queue, &command{kind: snoozeCommand, token: token, snooze: later})
			runGroup(t, queue, &command{kind: retryNowCommand, id: id})
		}},
		"unloading": {change: func(t *testing.T, queue *Queue, _ Token) {
			low := Entry{ID: ID{Sequence: 2}, Priority: PriorityLow}
			limit := queue.claims[0].limit
			submission := submitCommand(low)
			submission.limits = []limitNumber{limit}
			runGroup(t, queue, submission)
			require.NoError(t, queue.dispatch(t.Context()))
			queue.groupOf(limit).lanes[lowLane].active = false
			queue.unloadLocked(int(queue.loaded[lowLane].newest - 1))
		}},
		"Ack": {key: "a", change: func(t *testing.T, queue *Queue, token Token) {
			runGroup(t, queue, &command{kind: ackCommand, tokens: []Token{token}})
		}},
		"Drop": {key: "a", change: func(t *testing.T, queue *Queue, token Token) {
			later := &snooze{delay: time.Hour}
			runGroup(t, queue, &command{kind: snoozeCommand, token: token, snooze: later})
			runGroup(t, queue, &command{kind: dropCommand, id: id})
		}},
		"expiry": {key: "a", change: func(t *testing.T, queue *Queue, token Token) {
			report := &failure{final: true, text: []byte{}}
			runGroup(t, queue, &command{kind: failCommand, token: token, failure: report})
			queue.snapshot.Store.DeadRetention = time.Millisecond
			queue.opened.metadata.retention.dead = time.Millisecond
			time.Sleep(5 * time.Millisecond)
			require.NoError(t, queue.expireDeadRecords(t.Context()))
		}},
	} {
		for _, limit := range []string{"", "api"} {
			t.Run(name+limit, func(t *testing.T) {
				config := claimsConfig(t, 3)
				config.Limits = []Limit{{Name: "api", MaxRunning: 2}}
				queue := groupFixture(t, config)
				group := queue.limited[0]
				if limit == "" {
					group = &queue.unlimited
				}
				load := func() bool {
					group.searchedAgain = true
					require.NoError(t, queue.dispatch(t.Context()))
					return queue.loadedLocked() == 1
				}
				entries := []Entry{{ID: id, Priority: PriorityLow, SerialKey: test.key, LimitName: limit}}
				if test.key != "" {
					next := entries[0]
					next.ID.Sequence++
					entries = append(entries, next)
				}
				refused := submitCommand(Entry{ID: ID{Sequence: 9}}, Entry{ID: id, Codec: "other"})
				accepted := submitCommand(entries...)
				accepted.limits = queue.limitNumbers(entries)
				commands := runGroup(t, queue, accepted, refused).commands
				require.ErrorIs(t, commands[1].err, ErrConflict)
				assert.False(t, queue.unlimited.lanes[normalLane].active, "a refused command wakes no lane")
				require.True(t, load(), "a submission wakes its lane")

				index := queue.takeLoadedLocked()
				queue.claims[index].acquired = true
				group.startLocked(time.Now())
				startClaims(t, queue)
				token := queue.claims[index].delivery.Token
				for each := range group.lanes {
					group.lanes[each].active = false
				}
				test.change(t, queue, token)
				assert.True(t, load())
			})
		}
	}
}

func TestIdleLanesAreSearchedAgainOnlyOnce(t *testing.T) {
	queue := groupFixture(t, claimsConfig(t, 3))
	for sequence := range uint64(2) {
		runGroup(t, queue, submitCommand(Entry{ID: ID{Sequence: sequence}, Priority: PriorityLow}))
		queue.unlimited.lanes[lowLane].active = false
		require.NoError(t, queue.dispatch(t.Context()))
		assert.Equal(t, int(sequence)+1, queue.loadedLocked(), "a load allows the next search")
	}

	queue.opened.metadata.counts.PendingItems++
	queue.deliveryDirty = true
	require.NoError(t, queue.dispatch(t.Context()))
	assert.False(t, queue.deliveryDirty, "a wrong count ends the search")
	assert.True(t, queue.unlimited.searchedAgain)
	queue.wakeMissedLanesLocked()
	assert.Zero(t, queue.unlimited.activeLanes())
}

func TestPriorityOfARecord(t *testing.T) {
	assert.Equal(t, "low normal high Priority(7)",
		fmt.Sprint(PriorityLow, " ", PriorityNormal, " ", PriorityHigh, " ", Priority(7)))
	config := claimsConfig(t, 300)
	config.Runtime.Delivery.ReceiveItems = 300
	queue, directory := openTestQueue(t, config)
	urgent := Entry{ID: ID{Sequence: 0}, Priority: PriorityHigh}
	submitEntries(t, queue, urgent)
	urgent.Priority = PriorityLow
	submitEntries(t, queue, urgent)
	for _, priority := range []Priority{-2, 2} {
		_, err := queue.SubmitBatch(t.Context(), []Entry{{Priority: priority}})
		assert.ErrorIs(t, err, ErrInvalidInput)
	}
	for each := range laneCount {
		submitPriority(t, queue, each.priority(), 1+1000*uint64(each), 99)
	}
	held, err := queue.Receive(t.Context(), 300)
	require.NoError(t, err)
	require.Len(t, held, 298)
	require.NoError(t, queue.Close(t.Context()))
	request := resizeRequest(t, directory)
	request.Next.MaxPendingItems++
	_, err = Resize(t.Context(), directory, request)
	require.NoError(t, err)
	config.Policy = request.Next

	// Recovery needs two batches and must pass from one lane to the next.
	queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, uint64(298), queue.Snapshot().Outcomes.Interrupted)
	for _, sequence := range []uint64{0, 1, 1001, 2099} {
		record, err := queue.LookupRecord(t.Context(), ID{Sequence: sequence})
		require.NoError(t, err)
		assert.Equal(t, priorityOfSequence(sequence), record.Priority)
	}
	require.NoError(t, queue.Close(t.Context()))

	v1, _ := openTestQueue(t, testConfig(t))
	_, err = v1.SubmitBatch(t.Context(), []Entry{{Priority: PriorityLow}})
	assert.ErrorIs(t, err, ErrInvalidInput)
}

func TestBacklogOfEachPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := claimsConfig(t, 1)
		config.Runtime.SQLite.CheckpointInterval = time.Second
		queue, _ := openTestQueue(t, config)
		submitPriority(t, queue, PriorityNormal, 0, 1)
		held := receiveOne(t, queue)
		started := time.Now()
		var want PriorityBacklog
		for index, since := range []*time.Time{&want.Low, &want.High} {
			time.Sleep(time.Minute)
			submitPriority(t, queue, []Priority{PriorityLow, PriorityHigh}[index], uint64(index+1), 1)
			*since = started.Add(time.Duration(index+1) * time.Minute)
		}
		assert.Equal(t, want, queue.Snapshot().BacklogByPriority)
		assert.Equal(t, want.Low, queue.Snapshot().BacklogSince, "the oldest of all")

		ackOne(t, queue, held)
		time.Sleep(2 * time.Second)
		dropSequence(t, queue, 1)
		assert.Zero(t, queue.Snapshot().BacklogByPriority)
		assert.Zero(t, queue.Snapshot().BacklogSince)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestValidationRefusesBrokenPriorityOrFlag(t *testing.T) {
	config := v2Config(t, Synchronized)
	queue, directory := openTestQueue(t, config)
	submitPriority(t, queue, PriorityHigh, 0, 1)
	submitPriority(t, queue, PriorityNormal, 1, 1)
	submitPriority(t, queue, PriorityLow, 2, 1)
	ackOne(t, queue, receiveSequence(t, queue, 0))
	dropSequence(t, queue, 2)
	require.NoError(t, queue.Close(t.Context()))
	_, err := Inspect(t.Context(), directory, nil)
	require.NoError(t, err, "finished records have neither")
	files := readFiles(t, directory)
	for _, assignment := range []string{
		"priority=-2 WHERE state=0", "priority=7 WHERE state=0", "priority=1 WHERE state=1",
		"priority=x'01' WHERE state=0", "absorbs_equal=2 WHERE state=0",
		"absorbs_equal=x'01' WHERE state=0", "absorbs_equal=1 WHERE state=1",
		"absorbs_equal=1,state=3,failed_attempts=x'00000001',failed_at=state_at WHERE state=0",
	} {
		t.Run(assignment, func(t *testing.T) {
			damaged := t.TempDir()
			writeFiles(t, damaged, files)
			editStore(t, damaged,
				"PRAGMA ignore_check_constraints=ON; UPDATE receipts SET "+assignment)
			_, err := Open(t.Context(), damaged, config)
			assert.ErrorIs(t, err, ErrStorage)
		})
	}
}

// checkLanes compares each ready record of the store with the groups of its lane.
func checkLanes(t *testing.T, queue *Queue) {
	t.Helper()
	type place struct {
		limit limitNumber
		lane  lane
	}
	rows, err := queue.opened.storage.conn.QueryContext(t.Context(),
		"SELECT limit_number,priority,accept_order,id FROM receipts WHERE state=0")
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	released, listed := map[place]int{}, map[place]int{}
	for rows.Next() {
		var at place
		var priority Priority
		var order, encoded []byte
		require.NoError(t, rows.Scan(&at.limit, &priority, &order, &encoded))
		at.lane = laneOf(priority)
		position, err := decodePosition(order, encoded)
		require.NoError(t, err)
		scan := &queue.groupOf(at.limit).lanes[at.lane]
		claimed, onList := queue.claimLocked(position.id) >= 0, scan.listedIndex(order) >= 0
		switch {
		case !scan.passed(order):
			require.False(t, claimed || onList, "%v", position)
			require.True(t, scan.active, "the cursor must still reach %v", position)
		case onList:
			require.False(t, claimed, "%v", position)
			listed[at]++
		case !claimed:
			released[at]++
		}
	}
	require.NoError(t, rows.Err())
	for group := range queue.groups() {
		require.GreaterOrEqual(t, group.room(time.Now()), group.loaded, "each loaded record can start")
		for each := range group.lanes {
			scan, at := &group.lanes[each], place{group.number, lane(each)}
			require.Equal(t, released[at], scan.released)
			require.Len(t, scan.listed, listed[at])
			require.LessOrEqual(t, listed[at], group.mostRoom(len(queue.claims)))
			require.True(t, scan.active || released[at]+listed[at] == 0)
		}
	}
}

func TestEachReadyRecordIsInOneGroup(t *testing.T) {
	for _, claims := range []Count{1, 2, 7} {
		t.Run(fmt.Sprint(claims), func(t *testing.T) {
			config := claimsConfig(t, claims)
			config.Policy.MaxCodec = 0
			largest, err := deliveryCharge(config.Policy.MaxPayload, 0)
			require.NoError(t, err)
			config.Runtime.Delivery.Retained = 2 * largest
			config.Runtime.Delivery.ScanRows = 3
			limits := []string{"", "running", "rate"}
			config.Limits = []Limit{
				{Name: "running", MaxRunning: 2}, {Name: "rate", Starts: 1000, MaxRunning: 3},
			}
			queue := groupFixture(t, config)
			total, held := uint64(0), []Token{}
			submit := func() {
				entries := make([]Entry, 1+rand.IntN(6))
				for index := range entries {
					size := rand.IntN(2) * int(config.Policy.MaxPayload)
					entries[index] = Entry{
						ID: ID{Sequence: total}, Priority: lane(rand.IntN(int(laneCount))).priority(),
						Payload: make([]byte, size), LimitName: limits[rand.IntN(len(limits))],
					}
					if key := rand.IntN(6); key < 3 {
						entries[index].SerialKey = fmt.Sprint(key)
						entries[index].LeaveKeyWhenDead = rand.IntN(2) == 0
					} else if key == 3 {
						// Nothing then blocks a retry.
						entries[index].SerialKey = fmt.Sprint("own", total)
						entries[index].LeaveKeyWhenDead = true
					}
					total++
				}
				submission := submitCommand(entries...)
				submission.limits = queue.limitNumbers(entries)
				runGroup(t, queue, submission)
			}
			for range 1500 {
				choice := rand.IntN(10)
				if pending := queue.opened.metadata.counts.PendingItems; pending < 40 {
					submit()
				}
				switch {
				case choice < 4 && queue.loadedLocked() > 0:
					slot := &queue.claims[queue.takeLoadedLocked()]
					slot.acquired = true
					queue.groupOf(slot.limit).startLocked(time.Now())
					held = append(held, slot.delivery.Token)
					start := &command{kind: startCommand, deliveries: []Delivery{slot.delivery}}
					runGroup(t, queue, start)
				case choice < 8 && len(held) > 0:
					token := held[0]
					held = held[1:]
					switch rand.IntN(5) {
					case 0, 1:
						runGroup(t, queue, &command{kind: ackCommand, tokens: []Token{token}})
					case 2:
						_, err := queue.executeRelease(t.Context(), token)
						require.NoError(t, err)
					case 3:
						runGroup(t, queue, &command{
							kind: failCommand, token: token,
							failure: &failure{final: rand.IntN(2) == 0, text: []byte{}},
						})
					case 4:
						runGroup(t, queue, &command{kind: snoozeCommand, token: token, snooze: &snooze{}})
					}
				case choice == 8:
					require.NoError(t, queue.moveDueRecords(t.Context()))
				default:
					id := ID{Sequence: total - 1 - rand.Uint64N(min(total, 60))}
					kind := []commandKind{dropCommand, retryNowCommand}[rand.IntN(2)]
					runGroup(t, queue, &command{kind: kind, id: id})
				}
				checkLanes(t, queue)
				queue.deliveryDirty = true
				require.NoError(t, queue.dispatch(t.Context()))
				checkLanes(t, queue)
				require.LessOrEqual(t, queue.deliveryRetained, config.Runtime.Delivery.Retained)
			}
			counts, _, err := queue.opened.storage.validateLogicalState(
				t.Context(), queue.opened.metadata,
			)
			require.NoError(t, err)
			metadata := queue.opened.metadata
			assert.Equal(t, counts.limited, metadata.limited)
			assert.Equal(t, counts.retries, metadata.retries)
			assert.Equal(t, []Count{counts.delayed, counts.blocked, counts.stoppedKeys},
				[]Count{metadata.delayed, metadata.blocked, metadata.stoppedKeys})
			for index, limit := range queue.Limits() {
				held := queue.limited[index].held
				assert.Equal(t, int(counts.limited[index+1].ready), int(limit.Ready)+held)
			}
		})
	}
}
