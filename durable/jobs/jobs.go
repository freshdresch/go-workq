package jobs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

const (
	defaultWorkers     = 16
	defaultTimeout     = time.Minute
	defaultStopTimeout = 20 * time.Second
)

// Config configures [Open].
type Config struct {
	// OnFailure is called after a job failed or was canceled while its function ran, and the queue
	// stored the result. It is required, so that failures cannot go unnoticed. [LogFailures] returns
	// one that logs. Calls can overlap, and Queue.Run waits for them. See worker.Config.OnFailure for
	// the failures that it misses.
	OnFailure func(ctx context.Context, failure worker.Failure)
	// OnAttempt, if set, is called once for each attempt whose function was called and whose result
	// the queue stored, also for a successful one, such as to measure it. See worker.Config.OnAttempt.
	// A run of a schedule that OnScheduleProblem reports as skipped or stale counts as acknowledged.
	OnAttempt func(ctx context.Context, attempt worker.Attempt)
	// OnScheduleProblem is called when a schedule does not do what it should, such as after a time was
	// skipped. It is required for [Queue.Schedule] and [Queue.SetSchedule]. Calls can overlap, and
	// Queue.Run waits for them. The context ends with the attempt that found the problem, or with Run.
	// The call must return soon, because the queue may store no other runs meanwhile and does not
	// report the times that it skips then. It can change schedules, but it must not call Close, and a
	// panic in it can end the program.
	OnScheduleProblem func(ctx context.Context, problem ScheduleProblem)
	// Workers is the number of functions that run at the same time. Zero means 16. Unless you set
	// Store.Runtime, Open makes room for that many jobs of the largest size that the store allows, and
	// returns [durable.ErrInvalidInput] if several need more than the 512 MiB of
	// durable.Config.Deliveries. With a Store.Runtime, its Delivery must have the room, or fewer
	// functions run.
	Workers int
	// Timeout cancels the context of each attempt after this long. Zero means 1 minute, while the
	// zero of worker.Config means no limit, as a negative value does here. A longer one needs a
	// longer StopTimeout.
	Timeout time.Duration
	// StopTimeout is how long a stop waits before it cancels running functions. Zero means 20
	// seconds, and a negative value means no limit. It should exceed the normal time of a job,
	// because one that is canceled at every restart never finishes.
	StopTimeout time.Duration
	// Store configures the durable queue. Its zero value is a good start. It cannot keep receipts
	// forever, because generated IDs are never retired. Policy.MaxProducers must be at least 2, one
	// for generated IDs and one for keys. Schedules need a third one, and a ReceiptRetention of at
	// least 1 hour, or Run and SetSchedule return an error.
	Store durable.Config
}

// Queue stores jobs and runs their functions. It is safe for concurrent use.
type Queue struct {
	durable *durable.Queue
	worker  worker.Config
	// maxKindBytes is the MaxCodec of the store.
	maxKindBytes durable.Bytes
	ids          generatedIDs
	running      atomic.Bool
	// onScheduleProblem is nil without a Config.OnScheduleProblem.
	onScheduleProblem func(ctx context.Context, problem ScheduleProblem)
	// warned is set once a Dispatch without Run was reported.
	warned atomic.Bool
	// periodicStoreChecked is set once checkPeriodicStore has succeeded.
	periodicStoreChecked atomic.Bool

	mu    sync.Mutex
	kinds map[string]registration
	// nameStates has the hash of the name as its key.
	nameStates map[uint64]*nameState
	// storer is nil unless Run is active and there is an onScheduleProblem.
	storer *runStorer
	// sealedBy is the call after which Handle and Schedule are too late, or empty.
	sealedBy string
	closed   bool
	active   map[*activeCall]struct{}
}

// activeCall is a Run or a RelayOutbox that has not returned.
type activeCall struct {
	stop     context.CancelFunc
	finished chan struct{}
}

// Open opens the store in directory, or creates it. Use an absolute path, because a relative one
// creates an empty store if the program starts elsewhere. Register each kind with [Handle] or
// [HandleWith], and call [Queue.Close] at the end. ctx controls only the opening. The errors are
// those of durable.Open. A store that keeps receipts forever or has a MaxProducers of 1 returns
// [durable.ErrInvalidInput]. If RetireThrough gave the producer of the generated IDs or of the keys
// a floor, Open returns [durable.ErrRetired].
func Open(ctx context.Context, directory string, config Config) (*Queue, error) {
	if err := validate(config); err != nil {
		return nil, err
	}
	config.Workers = cmp.Or(config.Workers, defaultWorkers)
	if config.Store.Runtime == (durable.RuntimeConfig{}) {
		config.Store.Deliveries = max(config.Store.Deliveries, durable.Count(config.Workers))
	}
	store, err := durable.Open(ctx, directory, config.Store)
	if err != nil {
		return nil, err
	}
	if err := checkStore(ctx, store); err != nil {
		return nil, errors.Join(err, store.Close(context.WithoutCancel(ctx)))
	}

	queue := &Queue{
		durable:           store,
		maxKindBytes:      store.Snapshot().Store.Policy.MaxCodec,
		onScheduleProblem: config.OnScheduleProblem,
		kinds:             make(map[string]registration),
		nameStates:        make(map[uint64]*nameState),
		active:            make(map[*activeCall]struct{}),
	}
	queue.ids.start()
	queue.worker = worker.Config{
		Workers:     config.Workers,
		Handler:     queue.Dispatch,
		Timeout:     defaultOrNoLimit(config.Timeout, defaultTimeout),
		StopTimeout: defaultOrNoLimit(config.StopTimeout, defaultStopTimeout),
		OnFailure:   config.OnFailure,
		OnAttempt:   config.OnAttempt,
	}
	return queue, nil
}

func validate(config Config) error {
	if config.OnFailure == nil {
		return fmt.Errorf(
			"Config.OnFailure is required, for example LogFailures(logger): %w", durable.ErrInvalidInput,
		)
	}
	if config.Workers < 0 || uint64(config.Workers) > math.MaxUint32 {
		return fmt.Errorf("%d workers: %w", config.Workers, durable.ErrInvalidInput)
	}
	if config.Store.Policy.MaxProducers != 0 {
		if err := checkProducers(config.Store.Policy); err != nil {
			return err
		}
	}
	if config.Store.ReceiptRetention < 0 {
		return errReceiptsStayForever
	}
	return nil
}

// checkProducers makes sure that the store has room for both producers of the jobs.
func checkProducers(policy durable.Policy) error {
	if policy.MaxProducers < 2 {
		return fmt.Errorf(
			"MaxProducers of %d, but jobs need 2: %w", policy.MaxProducers, durable.ErrInvalidInput,
		)
	}
	return nil
}

var errReceiptsStayForever = fmt.Errorf(
	"receipts that stay forever, set Store.ReceiptRetention: %w", durable.ErrInvalidInput,
)

// checkStore refuses a store on which submissions would fail sooner or later.
func checkStore(ctx context.Context, store *durable.Queue) error {
	info := store.Snapshot().Store
	if info.ReceiptRetention < 0 {
		return errReceiptsStayForever
	}
	if err := checkProducers(info.Policy); err != nil {
		return err
	}
	return checkRetirement(ctx, store, generatedProducer, keyProducer)
}

func checkRetirement(ctx context.Context, store *durable.Queue, producers ...[16]byte) error {
	ids := make([]durable.ID, len(producers))
	for index, producer := range producers {
		ids[index].Producer = producer // The floor is that of the producer, so any sequence shows it.
	}
	statuses, err := store.Lookup(ctx, ids)
	if err != nil {
		return err
	}
	for _, status := range statuses {
		if status.HasRetirement {
			return fmt.Errorf(
				"RetireThrough was called for the producer %x of the jobs, which is permanent, so use "+
					"a new directory, and finish the old jobs with durable.Open and worker.Run: %w",
				status.ID.Producer, durable.ErrRetired,
			)
		}
	}
	return nil
}

// defaultOrNoLimit returns fallback for zero, and zero, which means no limit to a worker, for a
// negative limit.
func defaultOrNoLimit(limit, fallback time.Duration) time.Duration {
	if limit == 0 {
		return fallback
	}
	return max(limit, 0)
}

// Durable returns the queue below, such as for its Snapshot, or to retry and drop dead jobs. Never
// call its RetireThrough with the producer of a Submission, of [KeyID], or of [PeriodicID], because
// that is permanent, and [Open] or [Queue.Run] then refuses the store for good. Receipts of jobs go
// by their age.
func (q *Queue) Durable() *durable.Queue { return q.durable }

// ErrRunning identifies a call of [Queue.Run] while another one is active.
var ErrRunning = errors.New("another call of Run is active")

// Run runs jobs until ctx is canceled or [Queue.Close] is called, and then returns nil once all
// functions have returned. Otherwise, its results are those of worker.Run. While one call runs,
// another one returns [ErrRunning].
//
// Run also stores the runs of the schedules from [Queue.Schedule] and [Queue.SetSchedule], until
// the queue accepts no more records. Set those that are not in the source code before Run, because
// a stored run that comes due without its schedule finishes without a call. With schedules, it
// returns [durable.ErrInvalidInput] for a store with a MaxProducers below 3 or a ReceiptRetention
// below 1 hour, and [durable.ErrRetired] if RetireThrough gave the producer of the runs a floor. At
// its end, it can wait up to 10 seconds for a run that is being stored.
func (q *Queue) Run(ctx context.Context) error {
	ctx, end, err := q.begin(ctx, "Run")
	if err != nil {
		return err
	}
	defer end()
	if !q.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer q.running.Store(false)
	return q.runWithSchedules(ctx)
}

// begin returns a context that Close cancels. Close then waits for the call of end.
func (q *Queue) begin(ctx context.Context, name string) (context.Context, func(), error) {
	if ctx == nil {
		return nil, nil, fmt.Errorf("nil context: %w", durable.ErrInvalidInput)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil, nil, fmt.Errorf("the queue is closed: %w", durable.ErrStopped)
	}
	q.sealedBy = cmp.Or(q.sealedBy, name)
	ctx, stop := context.WithCancel(ctx)
	call := &activeCall{stop: stop, finished: make(chan struct{})}
	q.active[call] = struct{}{}
	return ctx, func() { q.end(call) }, nil
}

func (q *Queue) end(call *activeCall) {
	call.stop()
	q.mu.Lock()
	delete(q.active, call)
	q.mu.Unlock()
	close(call.finished)
}

// Close stops each [Queue.Run] and [Queue.RelayOutbox] that is active, waits for them, and closes
// the store. Running functions get Config.StopTimeout to finish, and a relay needs up to about 20
// seconds if its source and its OnProblem are slow. A function that ignores its canceled context
// blocks Close for as long as it runs, and so does a source or a callback that does. Storing a run
// of a schedule can take up to 10 seconds. Later calls return the same result.
//
// Do not call Close from a function of a job, from either OnFailure, OnProblem, or
// OnScheduleProblem, or from the source of a relay, because it would wait for itself.
func (q *Queue) Close() error {
	q.mu.Lock()
	q.closed = true
	q.sealedBy = cmp.Or(q.sealedBy, "Close")
	active := slices.Collect(maps.Keys(q.active))
	q.mu.Unlock()

	for _, call := range active {
		call.stop()
	}
	for _, call := range active {
		<-call.finished
	}
	return q.durable.Close(context.Background())
}

// LogFailures returns a function for Config.OnFailure. It logs a dead job as an error, one that is
// retried as a warning, and one that was canceled or that a stop interrupted as information. After
// a panic, it also logs the stack. LogFailures panics if logger is nil.
func LogFailures(logger *slog.Logger) func(context.Context, worker.Failure) {
	if logger == nil {
		panic("jobs: LogFailures with a nil logger")
	}
	return func(ctx context.Context, failure worker.Failure) {
		attributes := []any{
			"kind", failure.Delivery.Codec,
			"id", failure.Delivery.ID.String(),
			"attempt", failure.Delivery.Attempt,
			"err", failure.Err,
		}
		var panicked *worker.PanicError
		if errors.As(failure.Err, &panicked) {
			attributes = append(attributes, "stack", string(panicked.Stack))
		}
		switch {
		case failure.Canceled:
			logger.InfoContext(ctx, "job canceled", attributes...)
		case failure.Released:
			logger.InfoContext(ctx, "job interrupted by a stop", attributes...)
		case failure.Result.Dead:
			logger.ErrorContext(ctx, "job failed and is dead", append(attributes, "dead", true)...)
		default:
			retryAt := failure.Result.RetryAt
			logger.WarnContext(
				ctx, "job failed and runs again", append(attributes, "retry_at", retryAt)...,
			)
		}
	}
}

// Final marks err as final, so the job is dead even if attempts remain. Final(nil) returns nil.
func Final(err error) error { return worker.Final(err) }

// Snooze puts the job off without counting the attempt. A negative delay counts as zero.
func Snooze(delay time.Duration) error { return worker.Snooze(delay) }
