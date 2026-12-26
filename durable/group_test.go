package durable

import (
	"math"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A coordinator-free fixture exercises the actual transaction engine on disk.
// Only this test goroutine owns SQL, metadata, and claim state.
func groupFixture(t *testing.T, config Config) *Queue {
	t.Helper()
	opened, err := startStore(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, opened.close()) })
	queue := &Queue{opened: opened, config: config, changed: make(chan struct{}),
		noDelivery: make(chan struct{}), snapshot: Snapshot{Store: opened.metadata.info()},
		claims: make([]claim, config.Runtime.Delivery.Items)}
	queue.openGroups(time.Now())
	for group := range queue.groups() {
		for each := range group.lanes {
			group.lanes[each].active = false
		}
	}
	return queue
}

func runGroup(t *testing.T, queue *Queue, commands ...*command) commandGroup {
	t.Helper()
	group := commandGroup{commands: make([]groupedCommand, len(commands))}
	group.count = len(commands)
	for index, command := range commands {
		group.commands[index].slot = command
	}
	require.NoError(t, queue.executeGroup(t.Context(), &group))
	return group
}

// startClaims records the starts that Receive would have recorded for made-up claims.
func startClaims(t *testing.T, queue *Queue) {
	t.Helper()
	if queue.config.Policy.Format != FormatV2 {
		return
	}
	var deliveries []Delivery
	for _, held := range queue.claims {
		if held.used {
			deliveries = append(deliveries, held.delivery)
		}
	}
	runGroup(t, queue, &command{kind: startCommand, deliveries: deliveries})
}

func submitCommand(entries ...Entry) *command {
	return &command{
		submit: true, entries: entries, keys: hashSerialKeys(entries), found: &foundWork{},
	}
}

// decisionOf lets a test treat a submission like the other changes.
func decisionOf(result SubmitResult, err error) (CommitResult, error) {
	return CommitResult{Decision: result.Decision}, err
}

func TestGroupOrderedCapacityAndExactAck(t *testing.T) {
	for _, ackFirst := range []bool{true, false} {
		t.Run(map[bool]string{true: "ackFirst", false: "submitFirst"}[ackFirst], func(t *testing.T) {
			config := testConfig(t)
			config.Policy.MaxPendingItems = 1
			queue := groupFixture(t, config)
			old := Entry{ID: ID{Sequence: 1}, Payload: []byte("old")}
			runGroup(t, queue, submitCommand(old))
			token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, old.ID, 1)
			queue.claims[0] = claim{used: true, acquired: true, delivery: Delivery{ID: old.ID, Token: token}}
			ack := &command{kind: ackCommand, tokens: []Token{token}}
			next := submitCommand(Entry{ID: ID{Sequence: 2}})
			commands := []*command{ack, next, ack}
			if !ackFirst {
				commands = []*command{next, ack, ack}
			}
			group := runGroup(t, queue, commands...)
			for index := range group.count {
				result := group.commands[index]
				if !ackFirst && index == 0 {
					assert.ErrorIs(t, result.err, ErrCapacity)
					assert.Equal(t, NotApplied, result.result.Decision)
				} else {
					assert.NoError(t, result.err)
					assert.Equal(t, Applied, result.result.Decision)
				}
			}
			assert.False(t, queue.claims[0].used)
			expected := Count(0)
			if ackFirst {
				expected = 1
			}
			assert.Equal(t, expected, queue.opened.metadata.counts.PendingItems)
		})
	}
}

func TestGroupRejectedCommandDoesNotMutate(t *testing.T) {
	queue := groupFixture(t, testConfig(t))
	group := runGroup(t, queue,
		submitCommand(Entry{ID: ID{Sequence: 1}, Payload: []byte("first")}),
		submitCommand(Entry{ID: ID{Sequence: 2}}, Entry{ID: ID{Sequence: 1}}),
		submitCommand(Entry{ID: ID{Sequence: 3}}),
	)
	assert.ErrorIs(t, group.commands[1].err, ErrConflict)
	statuses, err := queue.opened.storage.lookup(
		t.Context(),
		queue.config.Policy.Format,
		[]ID{{Sequence: 1}, {Sequence: 2}, {Sequence: 3}},
	)
	require.NoError(t, err)
	assert.Equal(t, StatusPending, statuses[0].Kind)
	assert.Equal(t, StatusAbsent, statuses[1].Kind)
	assert.Equal(t, StatusPending, statuses[2].Kind)
	assert.Equal(t, uint64(2), queue.opened.metadata.lastOrder)
}

func TestGroupSQLFailureRollsBackEveryCommand(t *testing.T) {
	queue := groupFixture(t, testConfig(t))
	// A real constraint violation after an earlier command's inserts exercises
	// storage failure rather than an expected pre-mutation validation refusal.
	_, err := queue.opened.storage.conn.ExecContext(t.Context(),
		"CREATE TRIGGER reject_second BEFORE INSERT ON receipts WHEN NEW.id=x'"+
			"000000000000000000000000000000000000000000000002' "+
			"BEGIN SELECT RAISE(ABORT,'injected'); END")
	require.NoError(t, err)
	group := commandGroup{commands: make([]groupedCommand, 3)}
	group.count = 3
	for index := range group.count {
		group.commands[index].slot = submitCommand(Entry{ID: ID{Sequence: uint64(index + 1)}})
	}
	err = queue.executeGroup(t.Context(), &group)
	require.ErrorIs(t, err, ErrStorage)
	for index := range group.count {
		assert.Equal(t, NotApplied, group.commands[index].result.Decision)
		assert.ErrorIs(t, group.commands[index].err, ErrStorage)
	}
	assert.Zero(t, queue.opened.metadata.counts.Receipts)
	var count int
	require.NoError(t, queue.opened.storage.conn.QueryRowContext(t.Context(),
		"SELECT count(*) FROM receipts").Scan(&count))
	assert.Zero(t, count)
}

func TestCollectionBoundsAndBarriers(t *testing.T) {
	tests := []struct {
		name   string
		limits GroupConfig
		middle command
		want   int
	}{
		{"commands", GroupConfig{Commands: 2, Operations: 8, Encoded: 1000},
			command{submit: true, entries: make([]Entry, 2)}, 2},
		{"operationsNoSplit", GroupConfig{Commands: 8, Operations: 2, Encoded: 1000},
			command{submit: true, entries: make([]Entry, 2)}, 1},
		{"encodedNoSplit", GroupConfig{Commands: 8, Operations: 8, Encoded: 200},
			command{submit: true, entries: make([]Entry, 2)}, 1},
		{"firstMeetsLimit", GroupConfig{Commands: 8, Operations: 1, Encoded: 1000},
			command{submit: true}, 1},
		{"firstExceedsOperations", GroupConfig{Commands: 8, Operations: 0, Encoded: 1000},
			command{submit: true}, 1},
		{"firstExceedsEncoded", GroupConfig{Commands: 8, Operations: 8, Encoded: 87},
			command{submit: true}, 1},
		{"lookup", GroupConfig{Commands: 8, Operations: 8, Encoded: 1000}, command{}, 1},
		{"release", GroupConfig{Commands: 8, Operations: 8, Encoded: 1000},
			command{kind: releaseCommand}, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			queue := &Queue{changed: make(chan struct{}),
				config: Config{Runtime: RuntimeConfig{Group: tc.limits}}}
			queue.ordinary.slots = []command{
				{used: true, handed: true, sequence: 1, submit: true, entries: []Entry{{}}},
				tc.middle,
				{used: true, handed: true, sequence: 3, submit: true, entries: []Entry{{}}},
			}
			middle := &queue.ordinary.slots[1]
			middle.used, middle.handed, middle.sequence = true, true, 2
			queue.mu.Lock()
			group := queue.collectGroupLocked(t.Context(), &queue.ordinary, &queue.ordinary.slots[0])
			queue.mu.Unlock()
			assert.Equal(t, tc.want, group.count)
			// A group always accepts its first command, here one operation of 88 bytes.
			assert.LessOrEqual(t, group.operations, max(tc.limits.Operations, 1))
			assert.LessOrEqual(t, group.encoded, max(tc.limits.Encoded, 88))
		})
	}
}

func TestCollectionDelay(t *testing.T) {
	for _, test := range []struct {
		name                        string
		first                       commandKind
		delay, commit, want         time.Duration
		callers, ready, late, count int
	}{
		{"lone caller is back", ackCommand, 0, 8 * time.Millisecond, 0, 1, 1, 1, 1},
		{"all callers are back", ackCommand, 0, 8 * time.Millisecond, 0, 4, 4, 1, 4},
		{"larger burst", ackCommand, 0, 8 * time.Millisecond, 0, 2, 6, 0, 6},
		{"ready at the end", ackCommand, 0, 8 * time.Millisecond, time.Millisecond, 3, 1, 5, 6},
		{"after a fast commit", ackCommand, 0, time.Millisecond - 1, 0, 3, 1, 5, 1},
		{"part of the commit", ackCommand, 0, 2 * time.Millisecond, time.Millisecond / 4, 3, 1, 0, 1},
		{"after a slow commit", ackCommand, 0, time.Second, time.Millisecond, 3, 1, 5, 6},
		{"set delay", ackCommand, time.Millisecond, 0, time.Millisecond, 0, 1, 1, 2},
		{"no delay", ackCommand, -1, time.Second, 0, 3, 1, 5, 1},
		{"full", ackCommand, time.Millisecond, 0, 0, 0, 7, 0, 7},
		{"start", startCommand, time.Millisecond, 0, 0, 0, 1, 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limits := GroupConfig{Commands: 8, Operations: 7, Encoded: 1000, MaxDelay: test.delay}
				queue := &Queue{changed: make(chan struct{}),
					lastGroup: committedGroup{callers: test.callers, duration: test.commit},
					config:    Config{Runtime: RuntimeConfig{Group: limits}}}
				slots := make([]command, test.ready+test.late)
				for index := range slots {
					slots[index] = command{used: true, handed: index < test.ready,
						sequence: uint64(index + 1), kind: ackCommand, tokens: make([]Token, 1)}
				}
				slots[0].kind, queue.ordinary.slots = test.first, slots
				timer := time.AfterFunc(time.Millisecond/2, func() {
					queue.mu.Lock()
					defer queue.mu.Unlock()
					// Without a signal, only the end of the delay shows these commands.
					for index := range slots {
						slots[index].handed = true
					}
				})
				defer timer.Stop()
				started := time.Now()
				queue.mu.Lock()
				group := queue.collectGroupLocked(t.Context(), &queue.ordinary, &queue.ordinary.slots[0])
				queue.mu.Unlock()
				assert.Equal(t, test.count, group.count)
				assert.Equal(t, test.want, time.Since(started))
			})
		})
	}
}

func TestGroupLedgerAndOrderExhaustion(t *testing.T) {
	referenceCharge, err := allocationCharge(Bytes(unsafe.Sizeof(groupedCommand{})))
	require.NoError(t, err)
	assert.LessOrEqual(t, referenceCharge+Bytes(unsafe.Sizeof(commandGroup{})), Bytes(256))
	assert.LessOrEqual(t, 64*referenceCharge, Bytes(48<<10))
	queue := groupFixture(t, testConfig(t))
	queue.opened.metadata.lastOrder = math.MaxUint64 - 1
	group := runGroup(t, queue, submitCommand(Entry{ID: ID{Sequence: 1}}),
		submitCommand(Entry{ID: ID{Sequence: 2}}))
	assert.Equal(t, Applied, group.commands[0].result.Decision)
	assert.ErrorIs(t, group.commands[1].err, ErrExhausted)
	assert.Equal(t, uint64(math.MaxUint64), queue.opened.metadata.lastOrder)
}

func TestEpochExhaustion(t *testing.T) {
	config := testConfig(t)
	directory := filepath.Join(t.TempDir(), "queue")
	opened, err := startStore(t.Context(), directory, config)
	require.NoError(t, err)
	encoded := encodeUint64(math.MaxUint64)
	_, err = opened.storage.conn.ExecContext(t.Context(), "UPDATE meta SET value=? WHERE key=?",
		encoded[:], metaEpoch)
	require.NoError(t, err)
	require.NoError(t, opened.close())
	queue, err := Open(t.Context(), directory, config)
	assert.Nil(t, queue)
	assert.ErrorIs(t, err, ErrExhausted)
}

func TestGroupRollbackPreservesAcknowledgedClaim(t *testing.T) {
	queue := groupFixture(t, testConfig(t))
	id := ID{Sequence: 1}
	runGroup(t, queue, submitCommand(Entry{ID: id, Payload: []byte("pending")}))
	token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, id, 1)
	queue.claims[0] = claim{used: true, acquired: true, delivery: Delivery{ID: id, Token: token}}
	_, err := queue.opened.storage.conn.ExecContext(t.Context(),
		"CREATE TRIGGER reject_insert BEFORE INSERT ON receipts "+
			"BEGIN SELECT RAISE(ABORT,'injected'); END")
	require.NoError(t, err)
	group := commandGroup{commands: make([]groupedCommand, 2)}
	group.count = 2
	group.commands[0].slot = &command{kind: ackCommand, tokens: []Token{token}}
	group.commands[1].slot = submitCommand(Entry{ID: ID{Sequence: 2}})
	require.ErrorIs(t, queue.executeGroup(t.Context(), &group), ErrStorage)
	assert.True(t, queue.claims[0].used)
	assert.True(t, queue.claims[0].acquired)
	assert.Equal(t, token, queue.claims[0].delivery.Token)
	assert.Equal(t, Count(1), queue.opened.metadata.counts.PendingItems)
	assert.Equal(t, Bytes(7), queue.opened.metadata.counts.PendingPayload)
	status, err := queue.opened.storage.lookupID(t.Context(), queue.config.Policy.Format, id)
	require.NoError(t, err)
	assert.Equal(t, StatusPending, status.Kind)
	for index := range group.count {
		assert.Equal(t, NotApplied, group.commands[index].result.Decision)
	}
}

func TestGroupAutomaticRollbackLeavesUnstartedCommandsNotApplied(t *testing.T) {
	queue := groupFixture(t, testConfig(t))
	pendingID := ID{Sequence: 10}
	runGroup(t, queue, submitCommand(Entry{ID: pendingID, Payload: []byte("pending")}))
	token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, pendingID, 1)
	originalClaim := claim{used: true, acquired: true,
		delivery: Delivery{ID: pendingID, Token: token}}
	queue.claims[0] = originalClaim
	originalMetadata := queue.opened.metadata
	_, err := queue.opened.storage.conn.ExecContext(t.Context(),
		"CREATE TRIGGER reject_second BEFORE INSERT ON receipts WHEN NEW.id=x'"+
			"000000000000000000000000000000000000000000000002' "+
			"BEGIN SELECT RAISE(ROLLBACK,'injected automatic rollback'); END")
	require.NoError(t, err)

	retirement := ID{Producer: [16]byte{1}, Sequence: 5}
	commands := []*command{
		submitCommand(Entry{ID: ID{Sequence: 1}, Payload: []byte("first")}),
		submitCommand(Entry{ID: ID{Sequence: 1}, Payload: []byte("conflict")}),
		submitCommand(Entry{ID: ID{Sequence: 2}}),
		submitCommand(Entry{ID: ID{Sequence: 3}}),
		{kind: ackCommand, tokens: []Token{token}},
		{kind: retireCommand, retirement: retirement},
	}
	group := commandGroup{commands: make([]groupedCommand, len(commands)), count: len(commands)}
	for index, command := range commands {
		group.commands[index].slot = command
	}
	require.ErrorIs(t, queue.executeGroup(t.Context(), &group), ErrStorage)
	for _, index := range []int{0, 2} {
		assert.Equal(t, NotApplied, group.commands[index].result.Decision, "command %d", index)
		assert.ErrorIs(t, group.commands[index].err, ErrStorage)
	}
	assert.Equal(t, NotApplied, group.commands[1].result.Decision)
	assert.ErrorIs(t, group.commands[1].err, ErrConflict)
	assert.NotErrorIs(t, group.commands[1].err, ErrStorage)
	for index, name := range []string{"Submit", "Ack", "retirement"} {
		result := group.commands[index+3]
		assert.Equal(t, NotApplied, result.result.Decision, "unstarted %s", name)
		assert.ErrorIs(t, result.err, ErrStorage, "unstarted %s", name)
	}
	assert.Equal(t, uint64(1), queue.snapshot.Outcomes.Rollbacks)
	assert.Equal(t, originalClaim, queue.claims[0])
	assert.Equal(t, originalMetadata, queue.opened.metadata)
	storedMetadata, err := queue.opened.storage.readMetadata(t.Context())
	require.NoError(t, err)
	assert.Equal(t, originalMetadata, storedMetadata)
	statuses, err := queue.opened.storage.lookup(t.Context(), queue.config.Policy.Format, []ID{
		{Sequence: 1}, {Sequence: 2}, {Sequence: 3}, pendingID, retirement,
	})
	require.NoError(t, err)
	for _, index := range []int{0, 1, 2, 4} {
		assert.Equal(t, StatusAbsent, statuses[index].Kind, "lookup %d", index)
	}
	assert.Equal(t, StatusPending, statuses[3].Kind)
	assert.False(t, statuses[4].HasRetirement)
}

func TestGroupWaitsForReleasedCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := groupFixture(t, testConfig(t))
		require.NoError(t, hookCommits(queue.opened, func() int {
			time.Sleep(8 * time.Millisecond)
			return 0
		}))
		slots := []command{
			{used: true, handed: true, sequence: 1, submit: true},
			{used: true, handed: true, sequence: 2, submit: true, abandoned: true},
			{used: true, handed: true, sequence: 3, kind: lookupCommand},
			{used: true, handed: true, sequence: 4, submit: true},
		}
		queue.ordinary.slots = slots
		runGroup(t, queue, &slots[0], &slots[1])

		slots[0], slots[1], slots[2] = command{}, command{}, command{}
		time.AfterFunc(time.Millisecond/2, func() {
			queue.mu.Lock()
			defer queue.mu.Unlock()
			slots[0] = command{used: true, handed: true, sequence: 5, submit: true}
			queue.signalLocked()
		})
		started := time.Now()
		queue.mu.Lock()
		group := queue.collectGroupLocked(t.Context(), &queue.ordinary, &slots[3])
		queue.mu.Unlock()
		assert.Equal(t, 2, group.count)
		assert.Equal(t, time.Millisecond/2, time.Since(started))
	})
}
