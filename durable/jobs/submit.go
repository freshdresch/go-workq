package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// answerTimeout is how long a submission waits for the queue after the caller's context ended.
const answerTimeout = 10 * time.Second

// The store holds these producers, so they must never change. Each producer counts toward
// MaxProducers, so all jobs share two, and the runs of all schedules a third.
var (
	generatedProducer = durable.ProducerID("go-workq/durable/jobs: generated")
	keyProducer       = durable.ProducerID("go-workq/durable/jobs: key")
	periodicProducer  = durable.ProducerID("go-workq/durable/jobs: periodic")
)

// generatedIDs starts at a random number in each session. It does not use the clock, so that jobs
// after the restore of a backup do not get the IDs of lost ones.
type generatedIDs struct{ last atomic.Uint64 }

func (g *generatedIDs) start() { g.last.Store(rand.Uint64()) }

func (g *generatedIDs) next() durable.ID {
	return durable.ID{Producer: generatedProducer, Sequence: g.last.Add(1)}
}

// KeyID returns the ID that a job of the kind with key as Options.Key has, such as for Lookup or
// Explain of [Queue.Durable]. It does not say whether the queue has such a job. For an empty
// key, no job has the result, because a job without a Key gets a generated ID.
//
// The ID is the same in every store. If the queues of several services give their IDs to one
// destination as idempotency keys, put the name of the service into the key.
func KeyID(kind, key string) durable.ID {
	// The length keeps a kind and a key apart from others that make the same text.
	named := binary.BigEndian.AppendUint64(nil, uint64(len(kind)))
	named = append(append(named, kind...), key...)
	hash := sha256.Sum256(named)
	return durable.ID{Producer: keyProducer, Sequence: binary.BigEndian.Uint64(hash[:8])}
}

// Options apply to one job. The zero value sets none. MaxAttempts, Priority, LimitName, and
// FreeSerialKeyWhenDead win over those of the kind, which apply if they are zero. See
// [KindOptions] for what a submission can therefore not do.
type Options struct {
	// Key makes a submission safe to repeat, because the ID is that of [KeyID]. While the queue has
	// the job or its receipt, a second submission of the kind with the key and the same arguments
	// changes nothing, and Submission.Existing names the job. One with other arguments returns
	// [durable.ErrConflict]. Use the name of a request, such as "order-123". Errors show the key, so
	// do not put a secret into it.
	//
	// Each kind has keys of its own. A batch with two jobs of a kind and the same key returns
	// [durable.ErrInvalidInput]. The ID is the same in every store, so add the name of the service if
	// the queues of several services share a destination.
	//
	// The key stays taken while the job is pending, also while it is dead, and for 7 days after its
	// end by default. A repeated submission does not revive a dead job. RetryNow of [Queue.Durable]
	// does.
	//
	// The other options keep the values of the first submission, except that another SerialKey
	// returns ErrConflict while the job is pending.
	//
	// A function that submits jobs needs a key, or each attempt submits them again. Make it from the
	// ID of the running job: job.ID.String() + "/invoice". If a new release changes the arguments
	// between two attempts, the second one gets ErrConflict. The example SubmitFromAJob shows how
	// to handle that.
	Key string
	// RunAt is the earliest time of the first attempt, as in [durable.Entry]. Job.ScheduledAt has it
	// in every attempt. With a SerialKey, the job holds back the later ones of the key until then. To
	// avoid that, submit a job without a SerialKey, whose function submits the real one.
	RunAt time.Time
	// MaxAttempts replaces the maximum of the kind or of the session, as in [durable.Entry]. Zero
	// means that of the kind.
	MaxAttempts durable.Count
	// Priority chooses among the ready jobs, as in [durable.Entry]. A larger value goes first, but a
	// smaller one still gets a share. PriorityNormal is zero, so it means the priority of the kind.
	Priority durable.Priority
	// SerialKey makes the jobs with the same key run one at a time and in order, as in
	// [durable.Entry].
	SerialKey string
	// FreeSerialKeyWhenDead lets the later jobs of the SerialKey run once this one is dead, as in
	// [durable.Entry]. Do not set it if they build on the result of this one. False means the
	// option of the kind.
	FreeSerialKeyWhenDead bool
	// LimitName names the entry of Config.Store.Limits that says how often and how many jobs with it
	// start, as in [durable.Entry]. Empty means the limit of the kind.
	LimitName string
	// SkipIfWaiting skips the job if an equal one waits, as in [durable.Entry]. Every attempt must
	// read the current state, and Job.ID is not an idempotency key for its effect.
	SkipIfWaiting bool
}

// Request is one job of a batch.
type Request struct {
	Args    Args
	Options Options
}

// Submission says what happened to one job.
type Submission struct {
	ID durable.ID
	// Decision is Applied if the queue has the job, from this submission or an earlier one with the
	// key, or if it skipped the job. It does not mean that the job will run, because the earlier one
	// can be finished or dead, as Existing says. NotApplied means that this submission stored nothing.
	//
	// Unknown means that the queue may have the job, because it stopped or did not answer within 10
	// seconds after the context ended. Submit Entry again with SubmitBatch of [Queue.Durable], after
	// the next start if the queue stopped. That changes nothing while the queue has the job or its
	// receipt.
	Decision durable.Decision
	// Existing is set if the queue had a job with the key already, so that this submission changed
	// nothing. Its Status says whether that job is pending, finished, or dead. A dead one does not run
	// again by itself, so call RetryNow of [Queue.Durable] for it.
	Existing *durable.ExistingEntry
	// Skipped is set if the queue skipped the job because of Options.SkipIfWaiting.
	Skipped *durable.SkippedEntry
	// Entry is what was submitted. It and ID are zero if an error came before that.
	Entry durable.Entry
}

// Submit stores a job for the function of its kind. The errors are those of durable.SubmitBatch
// for a full queue, for data that is too large, and for an unknown limit, [ErrUnknownKind] for a
// kind without a function, and [durable.ErrInvalidInput] for a type that differs from the
// registered one. After [Queue.Close], it is [durable.ErrStopped], and Submit stores nothing. args
// can be a pointer to that type, but not nil.
//
// If ctx has ended before the call, Submit stores nothing. If it ends later, Submit still waits
// for the answer of the queue, and returns nil if the job is stored. This normally takes some
// milliseconds, but up to 10 seconds if the queue is busy, also for a caller that waits for its
// turn.
func (q *Queue) Submit(ctx context.Context, args Args) (Submission, error) {
	return q.SubmitWith(ctx, args, Options{})
}

// SubmitWith is [Queue.Submit] with options.
func (q *Queue) SubmitWith(ctx context.Context, args Args, options Options) (Submission, error) {
	submissions, err := q.SubmitBatch(ctx, []Request{{Args: args, Options: options}})
	return submissions[0], err
}

// SubmitBatch stores all jobs or none. It returns one [Submission] for each request, also with an
// error, and all of them have the same decision. The limits are those of durable.BatchLimits, 256
// jobs and 2 MiB by default.
func (q *Queue) SubmitBatch(ctx context.Context, requests []Request) ([]Submission, error) {
	submissions := make([]Submission, len(requests))
	entries := make([]durable.Entry, len(requests))
	for index, request := range requests {
		entry, err := q.newEntry(request)
		if err != nil {
			setDecision(submissions, durable.NotApplied)
			if len(requests) > 1 {
				err = fmt.Errorf("job %d: %w", index, err)
			}
			return submissions, err
		}
		entries[index] = entry
	}

	result, err := q.submitEntries(ctx, entries)
	setDecision(submissions, result.Decision)
	existing, skipped := result.Existing, result.Skipped
	for index, entry := range entries {
		submissions[index].ID, submissions[index].Entry = entry.ID, entry
		// Both lists have the order of the batch.
		if len(existing) > 0 && existing[0].ID == entry.ID {
			submissions[index].Existing = &existing[0]
			existing = existing[1:]
		}
		if len(skipped) > 0 && skipped[0].ID == entry.ID {
			submissions[index].Skipped = &skipped[0]
			skipped = skipped[1:]
		}
	}
	return submissions, nameJob(err, requests, entries)
}

// nameJob adds the kind and the key to an error about a job with a key, because the ID in the
// error is only a hash of the key.
func nameJob(err error, requests []Request, entries []durable.Entry) error {
	var about *durable.RecordError
	if !errors.As(err, &about) {
		return err
	}
	index := slices.IndexFunc(entries, func(entry durable.Entry) bool {
		return entry.ID == about.ID
	})
	if index < 0 || requests[index].Options.Key == "" {
		return err
	}
	job := "job"
	if len(entries) > 1 {
		job = fmt.Sprintf("job %d", index)
	}
	return fmt.Errorf(
		"%s of kind %q with key %q: %w", job, entries[index].Codec, requests[index].Options.Key, err,
	)
}

func setDecision(submissions []Submission, decision durable.Decision) {
	for index := range submissions {
		submissions[index].Decision = decision
	}
}

// newEntry takes a new generated ID for a request without a key.
func (q *Queue) newEntry(request Request) (durable.Entry, error) {
	args, options := request.Args, request.Options
	kind, payload, err := Encode(args)
	if err != nil {
		return durable.Entry{}, err
	}
	found, err := q.registered(kind)
	if err != nil {
		return durable.Entry{}, err
	}
	// An embedded or copied Kind would send the job to a function for another type.
	if given := structType(args); given != found.argsType {
		return durable.Entry{}, fmt.Errorf(
			"kind %q is registered for %v, not for %v: %w",
			kind, found.argsType, given, durable.ErrInvalidInput,
		)
	}

	id := KeyID(kind, options.Key)
	if options.Key == "" {
		id = q.ids.next()
	}
	return found.options.entryWithDefaults(durable.Entry{
		ID:                    id,
		Codec:                 kind,
		Payload:               payload,
		MaxAttempts:           options.MaxAttempts,
		Priority:              options.Priority,
		SkipIfWaiting:         options.SkipIfWaiting,
		RunAt:                 options.RunAt,
		SerialKey:             options.SerialKey,
		FreeSerialKeyWhenDead: options.FreeSerialKeyWhenDead,
		LimitName:             options.LimitName,
	}), nil
}

func structType(args Args) reflect.Type {
	given := reflect.TypeOf(args)
	if given.Kind() == reflect.Pointer {
		return given.Elem()
	}
	return given
}

// submitEntries waits for the answer of the queue although ctx ends, because a canceled submission
// can still be stored. It does not submit again after a missing answer. The job can have finished
// by then, and once its receipt is gone too, it would run twice.
func (q *Queue) submitEntries(
	ctx context.Context,
	entries []durable.Entry,
) (durable.SubmitResult, error) {
	refused := durable.SubmitResult{Decision: durable.NotApplied}
	if ctx == nil {
		return refused, fmt.Errorf("nil context: %w", durable.ErrInvalidInput)
	}
	if ctx.Err() != nil {
		return refused, contextError(ctx)
	}

	waiting, stop := extendByAnswerTimeout(ctx)
	defer stop()
	result, err := q.durable.SubmitBatch(waiting, entries)
	if err != nil && ctx.Err() != nil {
		err = errors.Join(contextError(ctx), err)
	}
	return result, err
}

// extendByAnswerTimeout returns a context that ends answerTimeout after ctx. The caller must call
// stop.
func extendByAnswerTimeout(ctx context.Context) (extended context.Context, stop func()) {
	extended, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stopWaiting := context.AfterFunc(ctx, func() {
		select {
		case <-extended.Done():
		case <-time.After(answerTimeout):
			cancel(context.DeadlineExceeded)
		}
	})
	return extended, func() {
		stopWaiting()
		cancel(nil)
	}
}

// contextError returns why ctx ended, with its cause if that says more.
func contextError(ctx context.Context) error {
	cause := context.Cause(ctx)
	if errors.Is(cause, ctx.Err()) {
		return cause
	}
	return errors.Join(ctx.Err(), cause)
}

// Encode returns the kind and the JSON of args, for the codec and the payload of a row in an
// outbox table. The database gives the ID, and [Queue.RelayOutbox] stores the jobs with the options
// of their kinds. Encode cannot check that the kind has a function. A row of a kind that is
// not registered stops its table until a program registers it.
func Encode(args Args) (kind string, payload []byte, err error) {
	value := reflect.ValueOf(args)
	if !value.IsValid() || value.Kind() == reflect.Pointer && value.IsNil() {
		return "", nil, fmt.Errorf("nil args of type %T: %w", args, durable.ErrInvalidInput)
	}
	kind = args.Kind()
	if kind == "" {
		return "", nil, fmt.Errorf("the kind of %T is empty: %w", args, durable.ErrInvalidInput)
	}
	if value.Kind() != reflect.Pointer {
		// Without a pointer, encoding/json does not see a MarshalJSON of a pointer receiver.
		pointer := reflect.New(value.Type())
		pointer.Elem().Set(value)
		value = pointer
	}
	payload, err = json.Marshal(value.Interface())
	if err != nil {
		return "", nil, fmt.Errorf("encode job of kind %q: %w", kind, err)
	}
	if isNull(payload) {
		return "", nil, fmt.Errorf("encode job of kind %q: %w", kind, errNull)
	}
	return kind, payload, nil
}
