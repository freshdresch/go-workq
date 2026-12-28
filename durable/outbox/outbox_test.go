package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/outbox"
)

const pollInterval = time.Second

var (
	errSource = errors.New("source unavailable")
	tooLarge  = make([]byte, 1<<20+1)
)

type contextKey struct{}

// table is a source in memory. The hooks run before a call does anything, and an error ends it.
type table struct {
	rows    []durable.Entry
	settled []outbox.Result
	reads   int
	// turn tells the race detector that the test and the relay take turns, because the fake clock,
	// which orders them, does not.
	turn     atomic.Int32
	onRead   func() error
	onSettle func(ctx context.Context, results []outbox.Result) error
}

func (s *table) Unsettled(_ context.Context, limit int) ([]durable.Entry, error) {
	s.turn.Load()
	s.reads++
	if s.onRead != nil {
		if err := s.onRead(); err != nil {
			return nil, err
		}
	}
	return s.rows[:min(limit, len(s.rows))], nil
}

func (s *table) Settle(ctx context.Context, results []outbox.Result) error {
	s.turn.Load()
	if s.onSettle != nil {
		if err := s.onSettle(ctx, results); err != nil {
			return err
		}
	}
	s.settled = append(s.settled, results...)
	s.rows = s.rows[len(results):]
	return nil
}

func ignore(context.Context, outbox.Problem) {}

func rowID(sequence int) durable.ID { return durable.ID{Sequence: uint64(sequence)} }

// rows returns entries with the sequences first to last and one serial key.
func rows(first, last int) []durable.Entry {
	var entries []durable.Entry
	for sequence := first; sequence <= last; sequence++ {
		entries = append(entries, durable.Entry{ID: rowID(sequence), SerialKey: "key"})
	}
	return entries
}

func queueConfig(t *testing.T) durable.Config {
	policy := durable.Policy{
		MaxPayload: 1 << 20, MaxCodec: 64,
		MaxPendingItems: 1000, MaxPendingPayload: 1 << 20,
		MaxReceipts: 1000, MaxProducers: 4, DatabaseLimit: 64 << 20,
	}
	runtimeConfig, err := durable.DefaultRuntime(policy)
	require.NoError(t, err)
	return durable.Config{Policy: policy, Runtime: runtimeConfig}
}

func openQueue(t *testing.T, config durable.Config) *durable.Queue {
	t.Helper()
	queue, err := durable.Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	return queue
}

// event is a problem and the time since the start of the relay.
type event struct {
	kind     outbox.ProblemKind
	sequence int
	at       time.Duration
}

type relay struct {
	problems []event
	errs     []error
	cancel   context.CancelCauseFunc
	done     chan error
}

// start runs a relay in the background and returns once it waits.
func start(t *testing.T, queue *durable.Queue, config outbox.Config) *relay {
	t.Helper()
	ctx := context.WithValue(t.Context(), contextKey{}, "value")
	ctx, cancel := context.WithCancelCause(ctx)
	r := &relay{cancel: cancel, done: make(chan error, 1)}
	started := time.Now()
	config.OnProblem = func(ctx context.Context, problem outbox.Problem) {
		checkContext(ctx, t)
		r.errs = append(r.errs, problem.Err)
		r.problems = append(r.problems, event{
			problem.Kind, int(problem.ID.Sequence), time.Since(started),
		})
	}
	go func() { r.done <- outbox.Run(ctx, queue, config) }()
	synctest.Wait()
	return r
}

// checkContext checks what the context of Settle and of OnProblem has in common.
func checkContext(ctx context.Context, t *testing.T) {
	deadline, _ := ctx.Deadline()
	assert.Equal(t, 10*time.Second, time.Until(deadline))
	assert.NoError(t, ctx.Err())
	assert.Equal(t, "value", ctx.Value(contextKey{}))
}

func (r *relay) stop() error {
	r.cancel(nil)
	return <-r.done
}

func (s *table) waitPollInterval() {
	s.turn.Add(1)
	time.Sleep(pollInterval)
	synctest.Wait()
}

func sequences(results []outbox.Result) []int {
	var found []int
	for _, result := range results {
		found = append(found, int(result.ID.Sequence))
	}
	return found
}

// receiveAndAck expects the next records to have the sequences first to last.
func receiveAndAck(t *testing.T, queue *durable.Queue, first, last int) {
	t.Helper()
	for sequence := first; sequence <= last; sequence++ {
		deliveries, err := queue.Receive(t.Context(), 1)
		require.NoError(t, err)
		require.Equal(t, rowID(sequence), deliveries[0].ID)
		_, err = queue.AckBatch(t.Context(), []durable.Token{deliveries[0].Token})
		require.NoError(t, err)
	}
}

func pending(queue *durable.Queue) int {
	return int(queue.Snapshot().Store.Counts.PendingItems)
}

// TestMisleadingCauseRefusesNoRow stops the relay right before it submits a good row.
func TestMisleadingCauseRefusesNoRow(t *testing.T) {
	for _, cause := range []error{durable.ErrInvalidInput, durable.ErrConflict, durable.ErrCapacity} {
		for _, name := range []string{"cancel batch", "abort batch", "cancel row", "abort row"} {
			t.Run(name+" with "+cause.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					queue := openQueue(t, queueConfig(t))
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					stop, want := queue.Abort, cause
					if strings.HasPrefix(name, "cancel") {
						stop, want = cancel, nil
					}
					source := &table{rows: rows(1, 3)}
					var settled []int
					if strings.HasSuffix(name, "batch") {
						source.onRead = func() error { stop(cause); return nil }
					} else {
						source.rows[1].Payload, settled = tooLarge, []int{1, 2}
						source.onSettle = func(_ context.Context, results []outbox.Result) error {
							if results[0].Refused != nil {
								stop(cause)
							}
							return nil
						}
					}

					err := outbox.Run(ctx, queue, outbox.Config{Source: source, OnProblem: ignore})
					assert.ErrorIs(t, err, want)
					assert.Equal(t, settled, sequences(source.settled))
				})
			})
		}
	}
}

func TestBadRowsAreRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openQueue(t, queueConfig(t))
		_, err := queue.SubmitBatch(t.Context(), []durable.Entry{{ID: rowID(3)}})
		require.NoError(t, err)
		retiredProducer := [16]byte{1}
		_, err = queue.RetireThrough(t.Context(), retiredProducer, 10)
		require.NoError(t, err)

		wake := make(chan struct{}, 1)
		wake <- struct{}{}
		source := &table{rows: rows(1, 6)}
		source.rows[1].Payload = tooLarge
		source.rows[2].Payload = []byte("other")
		source.rows[3].ID.Producer = retiredProducer
		relay := start(t, queue, outbox.Config{Source: source, BatchItems: 6, Wake: wake})
		assert.Equal(t, []event{
			{outbox.ProblemRefused, 2, 0}, {outbox.ProblemRefused, 3, 0}, {outbox.ProblemRefused, 4, 0},
		}, relay.problems)
		assert.Equal(t, 1, source.reads, "neither a full batch nor Wake shortens the wait")
		require.Equal(t, []int{1, 2, 3, 4, 5, 6}, sequences(source.settled))
		assert.ErrorIs(t, source.settled[1].Refused, durable.ErrInvalidInput)
		assert.ErrorIs(t, source.settled[2].Refused, durable.ErrConflict)
		assert.ErrorIs(t, source.settled[3].Refused, durable.ErrRetired)
		assert.NoError(t, source.settled[4].Refused)

		// The application corrects a refused row and makes it unsettled again.
		source.rows = rows(2, 2)
		source.waitPollInterval()
		assert.Len(t, relay.problems, 3)
		assert.Equal(t, 5, pending(queue))
	})
}

func TestLimitsKeepOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := queueConfig(t)
		config.Runtime.Batches.SubmitItems = 3
		queue := openQueue(t, config)
		source := &table{rows: rows(1, 4)}
		source.rows[1].Payload = make([]byte, 600<<10)
		source.rows[2].Payload = make([]byte, 700<<10)
		relay := start(t, queue, outbox.Config{Source: source, PollInterval: pollInterval})
		assert.Equal(t, []int{1, 2}, sequences(source.settled), "row 4 would fit")
		receiveAndAck(t, queue, 1, 1)
		source.waitPollInterval()
		receiveAndAck(t, queue, 2, 2)
		source.waitPollInterval()
		receiveAndAck(t, queue, 3, 4)
		assert.Equal(t, []event{
			{outbox.ProblemNoRoom, 3, 0}, {outbox.ProblemNoRoom, 3, pollInterval},
		}, relay.problems)
		assert.ErrorIs(t, relay.errs[0], durable.ErrCapacity)
	})
}

func TestTooLargeBatchIsHalved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := queueConfig(t)
		config.Runtime.Batches.SubmitItems = 8
		queue := openQueue(t, config)
		source := &table{rows: rows(1, 16)}
		start(t, queue, outbox.Config{Source: source})
		assert.Len(t, source.settled, 16)
		assert.Equal(t, uint64(2), queue.Snapshot().Outcomes.Commits)
	})
}

func TestRowWaitsForTheConfigurationOfItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := queueConfig(t)
		config.Limits = []durable.Limit{{Name: "api", MaxRunning: 1}}
		queue := openQueue(t, config)
		source := &table{rows: rows(1, 3)}
		source.rows[0].LimitName, source.rows[1].LimitName = "api", "missing"
		relay := start(t, queue, outbox.Config{Source: source, PollInterval: pollInterval})
		source.waitPollInterval()
		assert.Equal(t, []int{1}, sequences(source.settled), "row 3 must not overtake row 2")
		assert.Equal(t, []event{
			{outbox.ProblemNoRoom, 2, 0}, {outbox.ProblemNoRoom, 2, pollInterval},
		}, relay.problems)
		assert.ErrorIs(t, relay.errs[0], durable.ErrUnknownLimit)
	})
}

func TestOnlySettleIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openQueue(t, queueConfig(t))
		source := &table{rows: rows(1, 3)}
		source.rows[1].Payload = tooLarge
		failures := map[int]int{1: 2, 2: 1}
		source.onSettle = func(_ context.Context, results []outbox.Result) error {
			sequence := int(results[0].ID.Sequence)
			if failures[sequence] == 0 {
				return nil
			}
			failures[sequence]--
			results[0] = outbox.Result{} // The source may keep the slice.
			assert.Equal(t, 1, pending(queue), "only row 1 is submitted")
			return errSource
		}
		wake := make(chan struct{}, 1)
		wake <- struct{}{}
		relay := start(t, queue, outbox.Config{Source: source, Wake: wake})
		for range 3 {
			assert.Equal(t, 1, source.reads)
			source.waitPollInterval()
		}
		assert.Equal(t, []event{
			{outbox.ProblemSettling, 0, 0}, {outbox.ProblemSettling, 0, pollInterval},
			{outbox.ProblemRefused, 2, 2 * pollInterval}, {outbox.ProblemSettling, 0, 2 * pollInterval},
		}, relay.problems)
		assert.ErrorIs(t, relay.errs[0], errSource)
		assert.Equal(t, []int{1, 2, 3}, sequences(source.settled))
	})
}

func TestWrongSourceIsReported(t *testing.T) {
	tests := []struct {
		name     string
		source   *table
		sequence int
		pending  int
	}{
		{"error", &table{onRead: func() error { return errSource }}, 0, 0},
		{"too many rows", &table{rows: rows(1, 3)}, 0, 0},
		{"one ID twice", &table{rows: append(rows(1, 1), rows(1, 1)...)}, 1, 0},
		{"rows stay unsettled", &table{rows: rows(1, 2)}, 1, 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queue := openQueue(t, queueConfig(t))
				wake := make(chan struct{}, 1)
				wake <- struct{}{}
				source := wrongSource{tc.source}
				relay := start(t, queue, outbox.Config{Source: source, BatchItems: 2, Wake: wake})
				source.waitPollInterval()
				assert.Equal(t, []event{
					{outbox.ProblemReading, tc.sequence, 0},
					{outbox.ProblemReading, tc.sequence, pollInterval},
				}, relay.problems)
				assert.Equal(t, tc.pending, pending(queue))
			})
		})
	}
}

// wrongSource ignores the limit, and Settle changes nothing.
type wrongSource struct{ *table }

func (s wrongSource) Unsettled(ctx context.Context, _ int) ([]durable.Entry, error) {
	return s.table.Unsettled(ctx, len(s.rows))
}

func (s wrongSource) Settle(context.Context, []outbox.Result) error { return nil }

// hungSource never answers, such as while another connection locks the table.
type hungSource struct{ table }

func (s *hungSource) Unsettled(ctx context.Context, _ int) ([]durable.Entry, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestHungReadIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openQueue(t, queueConfig(t))
		relay := start(t, queue, outbox.Config{Source: &hungSource{}, PollInterval: pollInterval})
		time.Sleep(11 * time.Second)
		synctest.Wait()
		assert.Equal(t, []event{{outbox.ProblemReading, 0, 10 * time.Second}}, relay.problems)

		queue.Abort(durable.ErrStorage)
		stopped := time.Now()
		assert.ErrorIs(t, <-relay.done, durable.ErrStorage)
		assert.LessOrEqual(t, time.Since(stopped), 10*time.Second)
	})
}

func TestFullBatchAndWakeStartNextPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := openQueue(t, queueConfig(t))
		source, wake := &table{rows: rows(1, 5)}, make(chan struct{})
		relay := start(t, queue, outbox.Config{Source: source, BatchItems: 2, Wake: wake})
		assert.Len(t, source.settled, 5)
		assert.Equal(t, 3, source.reads)

		source.rows = rows(6, 6)
		wake <- struct{}{}
		synctest.Wait()
		assert.Len(t, source.settled, 6)

		close(wake)
		synctest.Wait()
		assert.Equal(t, 4, source.reads, "a closed channel is no value")
		source.waitPollInterval()
		assert.Equal(t, 5, source.reads)

		// The application makes a row unsettled again after a read without it.
		source.rows = rows(6, 6)
		source.waitPollInterval()
		assert.Len(t, source.settled, 7)
		assert.Empty(t, relay.problems)

		// Before the next read, it looks like a source that settles nothing.
		source.rows = rows(6, 6)
		source.waitPollInterval()
		assert.Len(t, relay.problems, 1)
		source.waitPollInterval()
		assert.Len(t, source.settled, 8)
		assert.Len(t, relay.problems, 1)
	})
}

func TestStops(t *testing.T) {
	stops := map[string]error{
		"cancel": nil, "StopAdmission": nil, "Close": durable.ErrStopped, "fault": durable.ErrStorage,
		"maintenance": durable.ErrMaintenanceRequired,
	}
	for name, want := range stops {
		for _, during := range []string{"the wait", "Unsettled", "Settle", "the wait for a retry"} {
			t.Run(name+" during "+during, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					config := queueConfig(t)
					config.Runtime.SQLite.CheckpointTrigger = 1
					config.Runtime.SQLite.WALRefusal = 512 << 10
					queue := openQueue(t, config)
					source, leave := &table{}, make(chan struct{})
					var settled []int
					var problems []event
					switch during {
					case "Unsettled":
						source.rows = rows(1, 2)
						source.onRead = func() error { <-leave; return nil }
					case "Settle":
						source.rows, settled = rows(1, 2), []int{1}
						source.rows[1].Payload = tooLarge
						source.onSettle = func(ctx context.Context, _ []outbox.Result) error {
							<-leave
							checkContext(ctx, t)
							return nil
						}
					case "the wait for a retry":
						source.rows, settled = rows(1, 2), []int{1, 2}
						problems = []event{{outbox.ProblemSettling, 0, 0}}
						err := errSource
						source.onSettle = func(context.Context, []outbox.Result) error {
							defer func() { err = nil }()
							return err
						}
					}

					relay := start(t, queue, outbox.Config{Source: source})
					stopped := time.Now()
					large := []durable.Entry{{ID: rowID(3), Payload: make([]byte, 600<<10)}}
					// Run returns the errors that are left out here.
					map[string]func(){
						"cancel":        func() { relay.cancel(durable.ErrConflict) },
						"StopAdmission": queue.StopAdmission,
						"Close":         func() { _ = queue.Close(t.Context()) },
						"fault":         func() { queue.Abort(durable.ErrStorage) },
						"maintenance":   func() { _, _ = queue.SubmitBatch(t.Context(), large) },
					}[name]()
					close(leave)
					assert.ErrorIs(t, <-relay.done, want)
					allowed := time.Duration(0)
					if name == "StopAdmission" && strings.HasPrefix(during, "the wait") {
						allowed = pollInterval
					}
					assert.LessOrEqual(t, time.Since(stopped), allowed)
					assert.Equal(t, settled, sequences(source.settled))
					assert.Equal(t, problems, relay.problems)
				})
			})
		}
	}
}

func TestStopReturnsLastSettleError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source := &table{rows: rows(1, 1)}
		source.onSettle = func(ctx context.Context, _ []outbox.Result) error {
			<-ctx.Done()
			return errSource
		}
		relay := start(t, openQueue(t, queueConfig(t)), outbox.Config{Source: source})
		assert.ErrorIs(t, relay.stop(), errSource)
		assert.Equal(t, []event{{outbox.ProblemSettling, 0, 10 * time.Second}}, relay.problems)
	})
}

func TestStopDuringReportLeavesRefusedRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		source := &table{rows: rows(1, 2)}
		source.rows[1].Payload = tooLarge
		err := outbox.Run(ctx, openQueue(t, queueConfig(t)), outbox.Config{
			Source: source, OnProblem: func(context.Context, outbox.Problem) { cancel() },
		})
		require.NoError(t, err)
		assert.Equal(t, []int{1}, sequences(source.settled))
	})
}

// TestStopBetweenPartsSettlesAcceptedRows stops the relay while the second half of a batch waits
// for its commit.
func TestStopBetweenPartsSettlesAcceptedRows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := queueConfig(t)
		config.Runtime.Batches.SubmitItems = 2
		config.Runtime.Group.MaxDelay = time.Minute
		source := &table{rows: rows(1, 4)}
		relay := start(t, openQueue(t, config), outbox.Config{Source: source})
		time.Sleep(90 * time.Second)
		require.NoError(t, relay.stop())
		assert.Equal(t, []int{1, 2}, sequences(source.settled))
		assert.Empty(t, relay.problems)
	})
}

// TestOtherSubmissionErrorEndsRun uses a queue that has one number of its acceptance order left.
func TestOtherSubmissionErrorEndsRun(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	config := queueConfig(t)
	queue, err := durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	database, err := sql.Open("sqlite3", filepath.Join(directory, "queue.sqlite3"))
	require.NoError(t, err)
	const lastOrder = 9
	_, err = database.ExecContext(t.Context(),
		"UPDATE meta SET value=x'fffffffffffffffe' WHERE key=?", lastOrder)
	require.NoError(t, errors.Join(err, database.Close()))

	config.Runtime.Batches.SubmitItems = 1
	queue, err = durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, queue.Close(context.Background())) })

	source := &table{rows: rows(1, 2)}
	source.onSettle = func(context.Context, []outbox.Result) error { return errSource }
	var problems []outbox.ProblemKind
	// A relay that takes the error for one of the row repeats Settle until the end of ctx.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = outbox.Run(ctx, queue, outbox.Config{
		Source: source, OnProblem: func(_ context.Context, problem outbox.Problem) {
			problems = append(problems, problem.Kind)
		},
	})
	assert.ErrorIs(t, err, durable.ErrExhausted)
	assert.ErrorIs(t, err, errSource, "Run also returns the error of its last call of Settle")
	assert.Equal(t, []outbox.ProblemKind{outbox.ProblemSettling}, problems)
	assert.Equal(t, 1, pending(queue))
}

func TestCanceledSubmissionIsRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config := queueConfig(t)
		config.Runtime.Group.MaxDelay = time.Minute
		queue := openQueue(t, config)
		source := &table{rows: rows(1, 3)}
		// Row 1 does not make row 2 redundant, because it has no SkipIfWaiting itself.
		source.rows[1].SkipIfWaiting, source.rows[2].SkipIfWaiting = true, true
		require.NoError(t, start(t, queue, outbox.Config{Source: source}).stop())
		assert.Equal(t, uint64(1), queue.Snapshot().Outcomes.UnknownResponses)
		assert.Empty(t, source.settled)

		relay := start(t, queue, outbox.Config{Source: source})
		time.Sleep(2 * time.Minute)
		require.NoError(t, relay.stop())
		skipped := &durable.SkippedEntry{ID: rowID(3), WaitingID: rowID(2)}
		assert.Equal(t, []outbox.Result{
			{ID: rowID(1)}, {ID: rowID(2)}, {ID: rowID(3), Skipped: skipped},
		}, source.settled)
		assert.Equal(t, 2, pending(queue))
	})
}

func TestExampleSourceSettlesOnce(t *testing.T) {
	t.Parallel()
	store, err := openOrderStore(t.Context(), filepath.Join(t.TempDir(), "orders.sqlite3"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.db.Close()) })
	require.NoError(t, store.PlaceOrder(t.Context(), "42", "book"))
	entries, err := store.Unsettled(t.Context(), 1)
	require.NoError(t, err)
	result := outbox.Result{ID: entries[0].ID, Refused: errSource}
	require.NoError(t, store.Settle(t.Context(), []outbox.Result{result}))
	require.NoError(t, store.Settle(t.Context(), []outbox.Result{{ID: result.ID}}))

	var refused string
	var synchronous, fullfsync int
	const query = `SELECT refused, synchronous, fullfsync
		FROM outbox, pragma_synchronous, pragma_fullfsync WHERE settled_at IS NOT NULL`
	require.NoError(t, store.db.QueryRow(query).Scan(&refused, &synchronous, &fullfsync))
	assert.Equal(t, errSource.Error(), refused)
	assert.Equal(t, []int{2, 1}, []int{synchronous, fullfsync})
}

func TestRunRefusesInvalidInput(t *testing.T) {
	t.Parallel()
	valid := outbox.Config{Source: &table{}, OnProblem: ignore}
	queue := openQueue(t, queueConfig(t))
	for _, config := range []outbox.Config{
		{OnProblem: ignore},
		{Source: &table{}},
		{Source: &table{}, OnProblem: ignore, BatchItems: -1},
		{Source: &table{}, OnProblem: ignore, PollInterval: -1},
	} {
		assert.ErrorIs(t, outbox.Run(t.Context(), queue, config), durable.ErrInvalidInput)
	}
	assert.ErrorIs(t, outbox.Run(t.Context(), nil, valid), durable.ErrInvalidInput)

	processCrash := queueConfig(t)
	processCrash.Durability = durable.ProcessCrash
	err := outbox.Run(t.Context(), openQueue(t, processCrash), valid)
	assert.ErrorIs(t, err, durable.ErrInvalidInput)
}
