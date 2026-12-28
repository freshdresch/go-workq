package jobs

import (
	"bytes"
	"cmp"
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// ErrUnknownKind identifies a job whose kind has no function. Register it with [Handle] or
// [HandleWith].
var ErrUnknownKind = errors.New("unknown kind of job")

// Args is the data of a job. It is stored as JSON, which leaves out unexported fields.
type Args interface {
	// Kind names the type in the store, such as "welcome_email". It must not depend on the value.
	// Stored jobs keep the name that they were submitted with, so do not change it.
	Kind() string
}

// Job is one attempt to run a job.
type Job[T Args] struct {
	// ID is the same in every attempt, so ID.String is an idempotency key for the effect. The
	// exception is a job with Options.SkipIfWaiting, whose attempts can serve different changes. With
	// an Options.Key, the ID is the same in every store, so services that share a destination need
	// different keys.
	ID durable.ID
	// Attempt starts at 1.
	Attempt     durable.Count
	MaxAttempts durable.Count
	// ScheduledAt is the time of a run of a [Queue.Schedule], in time.Local. It is zero for any other
	// job, also for one with Options.RunAt. A run can come much later than that, such as after a
	// downtime.
	ScheduledAt time.Time
	Args        T
}

type registration struct {
	argsType reflect.Type
	choices  KindOptions
	run      func(ctx context.Context, delivery durable.Delivery) error
}

// KindOptions are the choices for all jobs of a kind, for [HandleWith]. The zero value has none.
//
// A field of [Options] or of an outbox row that is not zero wins. A zero one means the choice of
// the kind, so a single job cannot go back to the maximum of the session, to PriorityNormal, to no
// limit, or to stopping its key. To let some jobs past a limit, name one that is Unlimited.
//
// The choices apply when a job is stored, and older jobs keep their own. Leave an old limit in
// Config.Store.Limits until its jobs are gone. Jobs from before the first limit of a kind run
// without it. Options.SkipIfWaiting does not match older jobs with another MaxAttempts, LimitName,
// or LeaveKeyWhenDead, or with a lower priority. A submission through [Queue.Durable] knows no
// kinds.
type KindOptions struct {
	// MaxAttempts replaces the maximum of the session, as in [durable.Entry].
	MaxAttempts durable.Count
	// Priority chooses among the ready jobs, as in [durable.Entry].
	Priority durable.Priority
	// LimitName names an entry of Config.Store.Limits, as in [durable.Entry].
	LimitName string
	// LeaveKeyWhenDead lets the later jobs of a SerialKey run once one is dead, as in
	// [durable.Entry]. It means nothing for a job without a SerialKey. Kinds that share a SerialKey
	// need the same value. A stored job keeps its own, so an older dead one can still stop its key.
	LeaveKeyWhenDead bool
}

// fill is the only place that combines the choices of a kind with those of one job.
func (o KindOptions) fill(entry durable.Entry) durable.Entry {
	entry.MaxAttempts = cmp.Or(entry.MaxAttempts, o.MaxAttempts)
	entry.Priority = cmp.Or(entry.Priority, o.Priority)
	entry.LimitName = cmp.Or(entry.LimitName, o.LimitName)
	entry.LeaveKeyWhenDead = entry.LeaveKeyWhenDead || o.LeaveKeyWhenDead
	return entry
}

// Handle registers the function for the jobs of type T. The function can run again for the same
// job. Its results mean what those of a worker.Handler mean: nil finishes the job, and any other
// error fails the attempt, unless it wraps [Final] or [Snooze]. The function must return soon after
// its context is canceled, or it blocks [Queue.Close] and the end of [Queue.Run].
//
// Handle panics if the kind is empty, too long for the store, or already registered, if function is
// nil, and after Run, RelayOutbox, or Close. It also panics if T is a pointer, an interface, a
// struct of which JSON leaves out all fields, or one that embeds a pointer to an unexported struct,
// because encoding/json cannot decode the fields of that struct. A type that encodes itself is not
// checked for the last two.
func Handle[T Args](queue *Queue, function func(context.Context, Job[T]) error) {
	HandleWith(queue, function, KindOptions{})
}

// HandleWith is [Handle] with choices for all jobs of the kind. It also panics for a limit that is
// not in Config.Store.Limits and for a priority that does not exist.
func HandleWith[T Args](
	queue *Queue,
	function func(context.Context, Job[T]) error,
	options KindOptions,
) {
	argsType := reflect.TypeFor[T]()
	if argsType.Kind() == reflect.Pointer {
		panic(fmt.Sprintf(
			"jobs: Handle with the pointer %v, use %v, and declare Kind without a pointer receiver",
			argsType, argsType.Elem(),
		))
	}
	if argsType.Kind() == reflect.Interface {
		panic(fmt.Sprintf("jobs: Handle with the interface %v, use a struct type", argsType))
	}
	if argsType.Kind() == reflect.Struct && !encodesItself(new(T)) {
		if embedsHiddenPointer(argsType) {
			panic(fmt.Sprintf(
				"jobs: %v embeds a pointer to an unexported struct, whose fields JSON cannot decode, "+
					"so embed the struct itself",
				argsType,
			))
		}
		if hasFields(argsType) && encodesToNothing(new(T)) {
			panic(fmt.Sprintf(
				"jobs: JSON leaves out all fields of %v, because they are unexported or tagged with \"-\"",
				argsType,
			))
		}
	}
	if function == nil {
		panic(fmt.Sprintf("jobs: Handle with a nil function for %v", argsType))
	}
	kind := kindOf[T]()
	queue.register(kind, registration{
		argsType: argsType,
		choices:  options,
		run: func(ctx context.Context, delivery durable.Delivery) error {
			job := Job[T]{
				ID: delivery.ID, Attempt: delivery.Attempt, MaxAttempts: delivery.MaxAttempts,
			}
			if _, at, ok := splitPeriodicID(delivery.ID); ok {
				job.ScheduledAt = at
			}
			if err := decode(delivery.Payload, &job.Args); err != nil {
				return fmt.Errorf("decode job of kind %q: %w", kind, err)
			}
			return function(ctx, job)
		},
	})
}

func encodesItself(args any) bool {
	switch args.(type) {
	case json.Marshaler, encoding.TextMarshaler:
		return true
	}
	return false
}

func embedsHiddenPointer(argsType reflect.Type) bool {
	// VisibleFields also has the fields of embedded structs, as JSON does.
	return slices.ContainsFunc(reflect.VisibleFields(argsType), func(field reflect.StructField) bool {
		return field.Anonymous && !field.IsExported() && field.Tag.Get("json") != "-" &&
			field.Type.Kind() == reflect.Pointer && field.Type.Elem().Kind() == reflect.Struct
	})
}

// hasFields reports whether a struct has fields and none that JSON leaves out only while it is
// empty.
func hasFields(argsType reflect.Type) bool {
	found := false
	for _, field := range reflect.VisibleFields(argsType) {
		tag, kind := field.Tag.Get("json"), field.Type.Kind()
		stored := (field.IsExported() || field.Anonymous) && tag != "-"
		optional := strings.Contains(tag, ",omit") || field.Anonymous && kind == reflect.Pointer
		if stored && optional {
			return false
		}
		embedded := field.Anonymous && kind == reflect.Struct
		if field.Name != "_" && !embedded {
			found = true
		}
	}
	return found
}

// encodesToNothing is false if a field cannot encode this value, because it may encode others.
func encodesToNothing(args any) (nothing bool) {
	defer func() {
		if recover() != nil {
			nothing = false
		}
	}()
	encoded, err := json.Marshal(args)
	return err == nil && string(encoded) == "{}"
}

func kindOf[T Args]() string {
	var zero T
	defer func() {
		if value := recover(); value != nil {
			panic(fmt.Sprintf(
				"jobs: Kind of the zero %T panicked, such as through an embedded nil pointer: %v",
				zero, value,
			))
		}
	}()
	return zero.Kind()
}

func (q *Queue) register(kind string, added registration) {
	if kind == "" {
		panic(fmt.Sprintf("jobs: the kind of %v is empty", added.argsType))
	}
	if durable.Bytes(len(kind)) > q.maxKind {
		panic(fmt.Sprintf("jobs: kind %q is longer than MaxCodec of %d bytes", kind, q.maxKind))
	}
	if limit := added.choices.LimitName; limit != "" && !q.hasLimit(limit) {
		panic(fmt.Sprintf(
			"jobs: kind %q with limit %q, which Config.Store.Limits does not have", kind, limit,
		))
	}
	priority := added.choices.Priority
	if priority < durable.PriorityLow || priority > durable.PriorityHigh {
		panic(fmt.Sprintf("jobs: kind %q with unknown %v", kind, priority))
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sealed != "" {
		panic(fmt.Sprintf("jobs: Handle for kind %q after %s", kind, q.sealed))
	}
	if existing, found := q.kinds[kind]; found {
		panic(fmt.Sprintf(
			"jobs: kind %q of %v already has a function for %v",
			kind, added.argsType, existing.argsType,
		))
	}
	q.kinds[kind] = added
}

// Kinds returns the registered kinds, sorted.
func (q *Queue) Kinds() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Sorted(maps.Keys(q.kinds))
}

func (q *Queue) hasLimit(name string) bool {
	return slices.ContainsFunc(q.durable.Limits(), func(limit durable.LimitStats) bool {
		return limit.Configured && limit.Limit.Name == name
	})
}

func (q *Queue) registered(kind string) (registration, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	found, ok := q.kinds[kind]
	if !ok {
		return registration{}, fmt.Errorf("kind %q: %w", kind, ErrUnknownKind)
	}
	return found, nil
}

// Dispatch calls the function for a delivery. It is a worker.Handler, so you can wrap it and use
// worker.Run on [Queue.Durable] in place of [Queue.Run]. Let that Run return before you call
// Close, which does not know of it. A job of an unknown kind fails its attempt with
// [ErrUnknownKind], because a program that knows it can start before the last attempt.
//
// Only Queue.Run stores the runs of a [Queue.Schedule]. If Dispatch is called without it, it tells
// Config.OnScheduleProblem once.
func (q *Queue) Dispatch(ctx context.Context, delivery durable.Delivery) error {
	q.warnWithoutRun(ctx)
	if hash, at, ok := splitPeriodicID(delivery.ID); ok {
		return q.dispatchRun(ctx, delivery, hash, at)
	}
	found, err := q.registered(delivery.Codec)
	if err != nil {
		return err
	}
	return found.run(ctx, delivery)
}

var errNull = fmt.Errorf("the JSON of the job is null: %w", durable.ErrInvalidInput)

// decode refuses null, which json.Unmarshal ignores, so that the function would get a zero value.
func decode(payload []byte, args any) error {
	if isNull(payload) {
		return errNull
	}
	return json.Unmarshal(payload, args)
}

func isNull(payload []byte) bool { return bytes.Equal(bytes.TrimSpace(payload), []byte("null")) }
