//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func flagged(sequence uint64, work string) Entry {
	return Entry{ID: ID{Sequence: sequence}, Payload: []byte(work), SkipIfWaiting: true}
}

func skipped(sequence, waiting uint64) SkippedEntry {
	return SkippedEntry{ID: ID{Sequence: sequence}, WaitingID: ID{Sequence: waiting}}
}

func submitFlagged(t *testing.T, queue *Queue, entries ...Entry) []SkippedEntry {
	t.Helper()
	result, err := queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
	require.Equal(t, Applied, result.Decision)
	return result.Skipped
}

func TestSkipDependsOnTheExistingRecord(t *testing.T) {
	nothing := func(*Entry) {}
	twoAttempts := func(entry *Entry) { entry.MaxAttempts = 2 }
	for _, test := range []struct {
		// arrangeRecord knows most states.
		name, state   string
		first, second func(*Entry)
		skipped       bool
	}{
		{"ready", "", nothing, nothing, true},
		{"released", "released", nothing, nothing, true},
		{"snoozed", "snoozed", nothing, nothing, true},
		{"failed", "scheduled", nothing, nothing, true},
		{"failed and ready", "retried", nothing, nothing, true},
		{"held", "claimed", nothing, nothing, false},
		{"dead", "dead", nothing, nothing, false},
		{"revived", "revived", nothing, nothing, false},
		{"acknowledged", "acknowledged", nothing, nothing, false},
		{"dropped", "dropped", nothing, nothing, false},
		{"last attempt", "scheduled", twoAttempts, twoAttempts, false},
		{"last attempt of the session", "failed twice", nothing, nothing, false},
		{"interrupted", "interrupted", nothing, nothing, true},
		{"interrupted before the last attempt", "interrupted",
			twoAttempts, twoAttempts, false},
		{"same attempts", "", twoAttempts, twoAttempts, true},
		{"other attempts", "", twoAttempts, nothing, false},
		{"codec", "", nothing, func(e *Entry) { e.Codec = "c" }, false},
		{"payload", "", nothing, func(e *Entry) { e.Payload = nil }, false},
		{"new key", "", nothing, func(e *Entry) { e.SerialKey = "other" }, false},
		{"old key", "", func(e *Entry) { e.SerialKey = "other" }, nothing, false},
		{"old without flag", "", func(e *Entry) { e.SkipIfWaiting = false }, nothing, false},
		{"new without flag", "", nothing, func(e *Entry) { e.SkipIfWaiting = false }, false},
		{"more urgent", "", nothing, func(e *Entry) { e.Priority = PriorityHigh }, false},
		{"less urgent", "", nothing, func(e *Entry) { e.Priority = PriorityLow }, true},
	} {
		for _, key := range []string{"", "k"} {
			t.Run(test.name+"/key="+key, func(t *testing.T) {
				t.Parallel()
				config := retryConfig(t, 3, time.Hour)
				config.Durability = ProcessCrash
				queue, directory := openTestQueue(t, config)
				first, second := flagged(0, "w"), flagged(1, "w")
				second.ID.Producer[0] = 1
				first.SerialKey, second.SerialKey = key, key
				test.first(&first)
				test.second(&second)
				require.Nil(t, submitFlagged(t, queue, first))
				arrangeRecord(t, queue, test.state)
				switch test.state {
				case "released":
					releaseHeld(t, queue, receiveOne(t, queue).Token)
				case "snoozed":
					snoozeOne(t, queue, time.Hour)
				case "revived":
					arrangeRecord(t, queue, "dead")
					require.NoError(t, errorOf(queue.RetryNow(t.Context(), ID{})))
				case "failed twice":
					arrangeRecord(t, queue, "retried")
					failOne(t, queue, FailRequest{})
				case "interrupted":
					receiveOne(t, queue)
					require.NoError(t, queue.Close(t.Context()))
					var err error
					queue, err = Open(t.Context(), directory, config)
					require.NoError(t, err)
					defer func() { assert.NoError(t, queue.Close(t.Context())) }()
				}
				before := queue.Snapshot().Store.Counts

				got := submitFlagged(t, queue, second)
				statuses, err := queue.Lookup(t.Context(), []ID{second.ID})
				require.NoError(t, err)
				if !test.skipped {
					assert.Nil(t, got)
					assert.Equal(t, StatusPending, statuses[0].Kind)
					return
				}
				waiting, err := queue.LookupRecord(t.Context(), ID{})
				require.NoError(t, err)
				assert.Equal(t, []SkippedEntry{{ID: second.ID, DueAt: waiting.DueAt}}, got)
				assert.Equal(t, StatusAbsent, statuses[0].Kind)
				after := queue.Snapshot()
				assert.Equal(t, before, after.Store.Counts)
				assert.Equal(t, uint64(1), after.Outcomes.Skipped)
			})
		}
	}
}

// TestSkipKeepsTheOrderOfABatch writes entries as words. Equal words are equal work, and a "-"
// leaves out the flag. The entries of both submissions are numbered from 0.
func TestSkipKeepsTheOrderOfABatch(t *testing.T) {
	for _, test := range []struct {
		name, key, before, batch string
		want                     []SkippedEntry
	}{
		{"last of its key", "k", "y x", "x", []SkippedEntry{skipped(2, 1)}},
		{"not the last one", "k", "x y", "x", nil},
		{"behind the batch", "k", "x", "y x", nil},
		{"behind an entry without the flag", "k", "x", "-y x x", []SkippedEntry{skipped(3, 2)}},
		{"alternating", "k", "", "x y x", nil},
		{"last without the flag", "k", "", "-x x", nil},
		{"many", "k", "x", "x y y x x",
			[]SkippedEntry{skipped(1, 0), skipped(3, 2), skipped(5, 4)}},
		{"without a key", "", "x", "y x y -x x z",
			[]SkippedEntry{skipped(2, 0), skipped(3, 1), skipped(5, 0)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			queue, _ := openTestQueue(t, v2Config(t, ProcessCrash))
			total := uint64(0)
			entries := func(words string) (batch []Entry) {
				for word := range strings.FieldsSeq(words) {
					work, unflagged := strings.CutPrefix(word, "-")
					entry := flagged(total, work)
					entry.SerialKey, entry.SkipIfWaiting = test.key, !unflagged
					batch = append(batch, entry)
					total++
				}
				return batch
			}
			require.Nil(t, submitFlagged(t, queue, entries(test.before)...))
			require.Equal(t, test.want, submitFlagged(t, queue, entries(test.batch)...))

			// Delivery follows the acceptance order, in which skipped entries leave gaps.
			next := uint64(0)
			for range int(total) - len(test.want) {
				delivery := receiveOne(t, queue)
				assert.GreaterOrEqual(t, delivery.ID.Sequence, next)
				next = delivery.ID.Sequence + 1
				ackOne(t, queue, delivery)
			}
		})
	}
}

func TestSkipNamesTheSoonestRecord(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, time.Hour))
	var tokens []Token
	for sequence := range uint64(3) {
		require.Nil(t, submitFlagged(t, queue, flagged(sequence, "w")), "the others are held")
		tokens = append(tokens, receiveSequence(t, queue, sequence).Token)
	}
	for index, delay := range []time.Duration{3 * time.Hour, time.Hour, 2 * time.Hour} {
		request := SnoozeRequest{Token: tokens[index], Delay: delay}
		require.NoError(t, errorOf(queue.Snooze(t.Context(), request)))
	}
	assert.Equal(t, uint64(1), submitFlagged(t, queue, flagged(3, "w"))[0].WaitingID.Sequence)
	require.NoError(t, errorOf(queue.RetryNow(t.Context(), ID{Sequence: 2})))
	assert.Equal(t, []SkippedEntry{skipped(3, 2)}, submitFlagged(t, queue, flagged(3, "w")))

	// The more urgent entry is stored too, and the last one waits for it.
	batch := []Entry{flagged(4, "v"), flagged(5, "v"), flagged(6, "v")}
	batch[1].Priority = PriorityHigh
	assert.Equal(t, []SkippedEntry{skipped(6, 5)}, submitFlagged(t, queue, batch...))
	batch[0].SkipIfWaiting = false
	assert.Nil(t, submitFlagged(t, queue, batch[:2]...), "a stored ID is a repeated submission")

	batch = []Entry{flagged(7, "u"), flagged(8, "u")}
	batch[0].SerialKey, batch[1].SerialKey, batch[1].Codec = "k", "k", "c"
	assert.Nil(t, submitFlagged(t, queue, batch...), "another codec is other work")
}

func TestSkipSeesTheEarlierCommandsOfItsGroup(t *testing.T) {
	queue := groupFixture(t, retryConfig(t, 0, time.Hour))
	var first, second []Entry
	for index, work := range []string{"ack", "fail", "dead", "start", "drop"} {
		first = append(first, flagged(uint64(index), work))
		second = append(second, flagged(uint64(10+index), work))
	}
	runGroup(t, queue, submitCommand(first...))
	var held [4]Delivery
	for index := range held {
		id := first[index].ID
		token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, id, 1)
		held[index] = Delivery{ID: id, Token: token, Attempt: 1, MaxAttempts: 25}
		if index == 3 {
			startClaims(t, queue)
		}
		queue.claims[index] = claim{used: true, acquired: true, delivery: held[index]}
	}

	submission := submitCommand(second...)
	group := runGroup(
		t,
		queue,
		&command{kind: ackCommand, tokens: []Token{held[0].Token}},
		&command{kind: failCommand, token: held[1].Token, failure: &failure{text: []byte{}}},
		&command{kind: failCommand, token: held[2].Token, failure: &failure{final: true, text: []byte{}}},
		&command{kind: startCommand, deliveries: held[3:]},
		&command{kind: dropCommand, id: first[4].ID},
		submission,
	)
	for _, command := range group.commands {
		require.NoError(t, command.err)
	}
	require.Len(t, submission.found.skipped, 1)
	assert.Equal(t, first[1].ID, submission.found.skipped[0].WaitingID, "the retried record")
}

func TestSkipFitsIntoAFullQueue(t *testing.T) {
	limited, full := v2Config(t, ProcessCrash), v2Config(t, ProcessCrash)
	limited.Policy.MaxPendingItems, limited.Policy.MaxReceipts = 1, 1
	limited.Policy.MaxProducers = 1
	full.Policy.DatabaseLimit = 1 << 20
	long := errors.New(strings.Repeat("x", maxErrorBytes))
	for _, config := range []Config{limited, full} {
		queue, _ := openTestQueue(t, config)
		large := flagged(1<<32, string(make([]byte, 16<<10)))
		require.Nil(t, submitFlagged(t, queue, large))
		fillDatabase(t, queue, 1000, 0)
		// The error texts take room that new records must leave.
		for range queue.Snapshot().Store.Counts.PendingItems {
			request := FailRequest{Token: receiveOne(t, queue).Token, Err: long}
			require.NoError(t, errorOf(queue.Fail(t.Context(), request)))
		}

		large.ID.Producer[0] = 1
		assert.Len(t, submitFlagged(t, queue, large), 1)
		other := Entry{ID: ID{Producer: large.ID.Producer}, Payload: make([]byte, 1000)}
		result, err := queue.SubmitBatch(t.Context(), []Entry{large, other})
		assert.ErrorIs(t, err, ErrCapacity)
		assert.Equal(t, SubmitResult{Decision: NotApplied}, result, "nil with every error")
	}
}

func TestSkipIsNotReportedWithAnError(t *testing.T) {
	v1, _ := openTestQueue(t, testConfig(t))
	assert.ErrorIs(t, errorOf(v1.SubmitBatch(t.Context(), []Entry{flagged(1, "w")})), ErrInvalidInput)
	queue, err := Open(t.Context(), t.TempDir(), v2Config(t, Synchronized))
	require.NoError(t, err)
	require.Nil(t, submitFlagged(t, queue, flagged(0, "w")))
	delayed := flagged(1, "w")
	delayed.RunAt = time.Now().Add(-time.Hour)
	assert.ErrorIs(t, errorOf(queue.SubmitBatch(t.Context(), []Entry{delayed})), ErrInvalidInput)

	failCommit := beforeExecute(func() {
		assert.NoError(t, hookCommits(queue.opened, func() int { return 1 }))
	})
	result, err := queue.submitBatchObserved(t.Context(), []Entry{flagged(1, "w")}, failCommit)
	assert.ErrorIs(t, err, ErrStorage)
	assert.Equal(t, SubmitResult{Decision: Unknown}, result)
	assert.Zero(t, queue.Snapshot().Outcomes.Skipped)
	assert.ErrorIs(t, queue.Wait(), ErrStorage)
}

const changingPieces = 3

// changeModel checks that each submission is followed by a successful attempt that started later.
type changeModel struct {
	*testing.T
	queue *Queue

	mu sync.Mutex
	// versions counts the changes of each piece of work, which the source stores before it submits.
	versions [changingPieces]uint64
	// read is the version that the successful attempt of a record read at its start, and owed is the
	// one that it must read.
	read, owed map[ID]uint64
}

func (m *changeModel) submit() bool {
	piece := rand.IntN(changingPieces)
	m.mu.Lock()
	m.versions[piece]++
	version := m.versions[piece]
	m.mu.Unlock()
	entry := flagged(version, string([]byte{byte(piece)}))
	entry.ID.Producer[0] = byte(piece)
	entry.SerialKey = []string{"k", "", ""}[piece]
	result, err := m.queue.SubmitBatch(context.Background(), []Entry{entry})
	if err != nil {
		assert.ErrorIs(m, err, ErrStopped)
		return false
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	record := entry.ID
	if len(result.Skipped) > 0 {
		record = result.Skipped[0].WaitingID
	}
	m.owed[record] = max(m.owed[record], version)
	// Without skips, this standing load of retries leaves hundreds.
	return assert.Less(m, m.queue.Snapshot().Store.Counts.PendingItems, Count(60))
}

func (m *changeModel) work() bool {
	ctx := context.Background()
	deliveries, err := m.queue.Receive(ctx, 1)
	if err != nil {
		return false
	}
	id, token := deliveries[0].ID, deliveries[0].Token
	m.mu.Lock()
	version := m.versions[id.Producer[0]]
	m.mu.Unlock()
	switch choice := rand.IntN(10); {
	case choice < 4:
		m.mu.Lock()
		m.read[id] = version
		m.mu.Unlock()
		err = errorOf(m.queue.AckBatch(ctx, []Token{token}))
	case choice < 5:
		err = errorOf(m.queue.Release(ctx, token))
	case choice < 7:
		request := SnoozeRequest{Token: token, Delay: rand.N(2 * time.Millisecond)}
		err = errorOf(m.queue.Snooze(ctx, request))
	default:
		err = errorOf(m.queue.Fail(ctx, FailRequest{Token: token, Err: errWork}))
	}
	return err == nil || !assert.ErrorIs(m, err, ErrStopped)
}

// revive retries dead records and those that an abort interrupted, which wait for a second or more.
func (m *changeModel) revive() {
	for _, state := range []RecordState{RecordScheduled, RecordDead} {
		for record, err := range m.queue.Records(m.Context(), RecordQuery{State: state, Failed: true}) {
			require.NoError(m, err)
			require.NoError(m, errorOf(m.queue.RetryNow(m.Context(), record.ID)))
		}
	}
}

func TestNoChangeIsMissedAcrossAborts(t *testing.T) {
	config := retryConfig(t, 4, time.Millisecond)
	config.Durability = ProcessCrash
	model := &changeModel{T: t, read: map[ID]uint64{}, owed: map[ID]uint64{}}
	directory := filepath.Join(t.TempDir(), "queue")
	for session := range 8 {
		last := session == 7
		var err error
		model.queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err)
		model.revive()
		var callers sync.WaitGroup
		for range 6 {
			callers.Go(func() {
				for range 100 {
					if !model.submit() {
						return
					}
				}
			})
			callers.Go(func() {
				for model.work() {
				}
			})
		}
		time.Sleep(rand.N(30 * time.Millisecond))
		if last {
			model.queue.StopAdmission()
		} else {
			model.queue.Abort(nil)
		}
		callers.Wait()
		for last && model.queue.Snapshot().Store.Counts.PendingItems > 0 {
			model.revive()
			model.work()
		}
		// The abort is the terminal error of every session but the last.
		_ = model.queue.Close(t.Context())
	}

	for id, version := range model.owed {
		assert.GreaterOrEqual(t, model.read[id], version, "record %v missed a change", id)
	}
}
