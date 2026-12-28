//go:build linux || darwin

package durable

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// knowledge is what the model can say about a record while calls run at the same time.
type knowledge uint8

const (
	// uncertain covers a call that has not returned, and a dead record, which can expire.
	uncertain knowledge = iota
	pending
	ended
)

type modelRecord struct {
	known    knowledge
	attempts int
	dead     bool
	// moved means that a retry may have put the record at the end of its line.
	moved bool
}

// keyModel holds every record in acceptance order, which it knows because one goroutine submits.
type keyModel struct {
	*testing.T
	queue *Queue

	mu      sync.Mutex
	records []modelRecord
	running [modelKeys]bool
}

const modelKeys = 5

func freesKey(sequence uint64) bool { return sequence/modelKeys%2 == 0 }

func (m *keyModel) change(sequence uint64, change func(*modelRecord)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change(&m.records[sequence])
}

// start checks a delivery against the records of its key.
func (m *keyModel) start(sequence uint64) (attempt int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := sequence % modelKeys
	assert.False(m, m.running[key], "record %d runs beside another one of its key", sequence)
	m.running[key] = true
	for earlier := key; earlier < sequence; earlier += modelKeys {
		known := m.records[earlier].known
		assert.NotEqual(m, pending, known, "record %d overtook %d", sequence, earlier)
	}
	record := &m.records[sequence]
	assert.NotEqual(m, ended, record.known, "record %d had ended", sequence)
	*record = modelRecord{known: pending, attempts: record.attempts + 1, moved: record.moved}
	return record.attempts
}

// stop runs before the attempt is resolved, because the next one can start before the call returns.
func (m *keyModel) stop(sequence uint64, known knowledge) {
	m.change(sequence, func(record *modelRecord) {
		m.running[sequence%modelKeys] = false
		record.known = known
	})
}

// applied allows only a stopped session as the reason for an error.
func (m *keyModel) applied(err error) bool {
	if err != nil {
		assert.ErrorIs(m, err, ErrStopped)
	}
	return err == nil
}

func (m *keyModel) submit() bool {
	entries := make([]Entry, 1+rand.IntN(12))
	m.mu.Lock()
	first := uint64(len(m.records))
	m.records = append(m.records, make([]modelRecord, len(entries))...)
	m.mu.Unlock()
	for index := range entries {
		sequence := first + uint64(index)
		entries[index] = keyed(sequence, fmt.Sprint(sequence%modelKeys))
		entries[index].FreeSerialKeyWhenDead = freesKey(sequence)
		entries[index].Priority = lane(rand.IntN(int(laneCount))).priority()
		if rand.IntN(6) == 0 {
			entries[index].RunAt = time.Now().Add(rand.N(4 * time.Millisecond))
		}
	}
	if !m.applied(errorOf(m.queue.SubmitBatch(context.Background(), entries))) {
		return false
	}
	for index := range entries {
		m.change(first+uint64(index), func(record *modelRecord) {
			if record.attempts == 0 {
				record.known = pending
			}
		})
	}
	// Some records go before any attempt, whatever their state.
	return rand.IntN(3) > 0 || m.drop(first+rand.Uint64N(uint64(len(entries))))
}

func (m *keyModel) drop(sequence uint64) bool {
	droppable := false
	m.change(sequence, func(record *modelRecord) {
		droppable = record.attempts == 0 || record.dead
		if droppable {
			record.known = uncertain
		}
	})
	if !droppable {
		return true
	}
	err := errorOf(m.queue.Drop(context.Background(), ID{Sequence: sequence}))
	if errors.Is(err, ErrConflict) {
		return true
	}
	if !m.applied(err) {
		return false
	}
	m.change(sequence, func(record *modelRecord) { record.known = ended })
	return true
}

// retry puts a dead record that has freed its key back into the line.
func (m *keyModel) retry(sequence uint64) {
	m.change(sequence, func(record *modelRecord) { record.dead, record.moved = false, true })
	err := errorOf(m.queue.RetryNow(context.Background(), ID{Sequence: sequence}))
	if !errors.Is(err, ErrConflict) {
		m.applied(err)
	}
}

func (m *keyModel) work(ctx context.Context) bool {
	deliveries, err := m.queue.Receive(ctx, 2)
	if errors.Is(err, ErrDrained) || !m.applied(err) {
		return false
	}
	attempts := make([]int, len(deliveries))
	for index, delivery := range deliveries {
		attempts[index] = m.start(delivery.ID.Sequence)
	}
	for index, delivery := range deliveries {
		m.resolve(delivery, attempts[index])
	}
	return true
}

func (m *keyModel) resolve(delivery Delivery, attempt int) {
	ctx, sequence, token := context.Background(), delivery.ID.Sequence, delivery.Token
	switch choice := rand.IntN(20); {
	case choice < 12:
		m.stop(sequence, uncertain)
		if m.applied(errorOf(m.queue.AckBatch(ctx, []Token{token}))) {
			m.change(sequence, func(record *modelRecord) { record.known = ended })
		}
	case choice < 14:
		m.stop(sequence, pending)
		m.applied(errorOf(m.queue.Release(ctx, token)))
	case choice < 16:
		m.stop(sequence, pending)
		request := SnoozeRequest{Token: token, Delay: rand.N(3 * time.Millisecond)}
		m.applied(errorOf(m.queue.Snooze(ctx, request)))
	default:
		m.stop(sequence, uncertain)
		request := FailRequest{Token: token, Err: errWork, Final: choice == 19}
		result, err := m.queue.Fail(ctx, request)
		if !m.applied(err) {
			return
		}
		m.change(sequence, func(record *modelRecord) {
			record.dead = result.Dead
			if !result.Dead && record.attempts == attempt {
				record.known = pending
			}
		})
		switch {
		case !result.Dead || rand.IntN(3) == 0:
		case freesKey(sequence) && rand.IntN(2) == 0:
			m.retry(sequence)
		default:
			m.drop(sequence)
		}
	}
}

// runSession works until an abort, or in the last session until every record has ended.
func (m *keyModel) runSession(last bool) {
	// Only a record that nobody delivers lets a session take this long.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var submitter, workers sync.WaitGroup
	submitter.Go(func() {
		for range 20 {
			if !m.submit() {
				return
			}
		}
	})
	for range 4 {
		workers.Go(func() {
			for m.work(ctx) {
			}
		})
	}
	if !last {
		time.Sleep(rand.N(60 * time.Millisecond))
		m.queue.Abort(nil)
	}
	submitter.Wait()
	if last {
		m.queue.StopAdmission()
		// A dead head ends each drain until it expires.
		for m.queue.Snapshot().Store.Counts.PendingItems > 0 && ctx.Err() == nil {
			m.work(ctx)
		}
	}
	workers.Wait()
	assert.NoError(m, ctx.Err(), "records stand still: %+v", m.queue.Snapshot().Store)
}

// compare requires what the last session confirmed, and learns the rest.
func (m *keyModel) compare() {
	m.running = [modelKeys]bool{}
	for sequence := range m.records {
		id := ID{Sequence: uint64(sequence)}
		statuses, err := m.queue.Lookup(m.Context(), []ID{id})
		require.NoError(m, err)
		kind := statuses[0].Kind
		found := map[StatusKind]knowledge{StatusPending: pending, StatusDead: pending}[kind]
		if found == uncertain {
			found = ended
		}
		record := &m.records[sequence]
		// Open makes a record dead if the abort interrupted its last attempt, and it then expires.
		if record.known != uncertain && kind != StatusExpired {
			require.Equal(m, record.known, found, "record %d is %s", sequence, kind)
		}
		record.known, record.dead = found, false
		if kind == StatusDead {
			record.known, record.dead = uncertain, true
		}
		if kind == StatusPending {
			// An interrupted attempt would otherwise wait for a second or more.
			_, err := m.queue.RetryNow(m.Context(), id)
			require.True(m, err == nil || errors.Is(err, ErrConflict), "%v", err)
			if record.moved {
				// Its place in the line is no longer that of its number.
				record.known = uncertain
			}
		}
	}
}

func TestKeysKeepTheirOrderAcrossAborts(t *testing.T) {
	config := retryConfig(t, 3, 0)
	config.Durability = ProcessCrash
	config.Runtime.Delivery.Items, config.Runtime.Delivery.ReceiveItems = 3, 2
	config.Runtime.SQLite.CheckpointInterval = time.Millisecond
	config.Retry.Policy = policyFunc(func(FailedAttempt) time.Duration {
		return rand.N(3 * time.Millisecond)
	})
	config.Retry.DeadRetention = 5 * time.Millisecond
	directory := filepath.Join(t.TempDir(), "queue")
	model := &keyModel{T: t}
	const sessions = 10
	for session := range sessions {
		var err error
		model.queue, err = Open(t.Context(), directory, config)
		require.NoError(t, err, "Open refuses a store whose keys are out of order")
		model.compare()
		model.runSession(session == sessions-1)
		// The abort is the terminal error of every session but the last.
		require.NotErrorIs(t, model.queue.Close(t.Context()), ErrStorage)
		require.False(t, t.Failed())
	}
	var err error
	model.queue, err = Open(t.Context(), directory, config)
	require.NoError(t, err)
	model.compare()
	assert.Zero(t, model.queue.Snapshot().Store.Blocked)
	assert.Zero(t, model.queue.Snapshot().Store.StoppedKeys)
	require.NoError(t, model.queue.Close(t.Context()))
}
