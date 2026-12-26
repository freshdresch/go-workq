package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/freshdresch/go-workq/durable"
)

// ErrUnknownKind identifies a job whose kind has no function. Register it with [Handle].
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
	// exception is a job with Options.SkipIfWaiting, whose attempts can serve different changes.
	ID durable.ID
	// Attempt starts at 1.
	Attempt     durable.Count
	MaxAttempts durable.Count
	Args        T
}

type registration struct {
	argsType reflect.Type
	run      func(ctx context.Context, delivery durable.Delivery) error
}

// Handle registers the function for the jobs of type T. The function can run again for the same
// job. Its results mean what those of a worker.Handler mean: nil finishes the job, and any other
// error fails the attempt, unless it wraps [Final] or [Snooze].
//
// Handle panics if the kind is empty, too long for the store, or already registered, if function is
// nil, and after Run or Close. It also panics if T is a pointer, an interface, or a struct with
// only unexported fields that does not encode itself.
func Handle[T Args](queue *Queue, function func(context.Context, Job[T]) error) {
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
	if losesFields[T]() {
		panic(fmt.Sprintf("jobs: %v has only unexported fields, which JSON leaves out", argsType))
	}
	if function == nil {
		panic(fmt.Sprintf("jobs: Handle with a nil function for %v", argsType))
	}
	kind := kindOf[T]()
	queue.register(kind, registration{
		argsType: argsType,
		run: func(ctx context.Context, delivery durable.Delivery) error {
			job := Job[T]{
				ID: delivery.ID, Attempt: delivery.Attempt, MaxAttempts: delivery.MaxAttempts,
			}
			if err := decode(delivery.Payload, &job.Args); err != nil {
				return fmt.Errorf("decode job of kind %q: %w", kind, err)
			}
			return function(ctx, job)
		},
	})
}

// losesFields reports whether a struct has only unexported fields and does not encode them.
func losesFields[T Args]() bool {
	argsType := reflect.TypeFor[T]()
	if argsType.Kind() != reflect.Struct {
		return false
	}
	unexported := false
	// VisibleFields also has the fields of embedded structs, as JSON does.
	for _, field := range reflect.VisibleFields(argsType) {
		if field.IsExported() {
			return false
		}
		unexported = unexported || field.Name != "_"
	}
	return unexported && encodesToNothing(new(T))
}

// encodesToNothing is false if the type cannot encode this value, because it may encode others.
func encodesToNothing(args any) (nothing bool) {
	defer func() {
		if recover() != nil {
			nothing = false
		}
	}()
	if _, custom := args.(json.Marshaler); custom {
		return false // It can leave out fields that are empty.
	}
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
func (q *Queue) Dispatch(ctx context.Context, delivery durable.Delivery) error {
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
