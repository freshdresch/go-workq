package jobs

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/outbox"
)

// RelayOutbox is outbox.Run for this queue, with the options of the kinds. The codec of a row is
// its kind, and the options fill in what the row leaves at zero, as [KindOptions] says. Register
// the kinds first, because Handle panics afterward.
//
// A row of an unknown kind, such as after a rollback to an older program, waits together with the
// rows behind it. The relay reports it with its ID as an outbox.ProblemNoRoom that wraps
// [ErrUnknownKind], and tries again after PollInterval. If no program will register the kind, such
// as a misspelled one, mark the row as settled by hand, or it blocks the table for good. A row does
// not wait if the queue already has its job, or if the queue refuses it for another reason, such as
// its size. The relay settles it then, as outbox.Run does.
//
// The source and OnProblem must return soon after their context ends, or they block Close.
//
// Several calls can run at once, each with a table of its own. [Queue.Close] stops them, and
// RelayOutbox then returns what outbox.Run returns after the end of ctx. After Close, it returns
// [durable.ErrStopped].
func (q *Queue) RelayOutbox(ctx context.Context, config outbox.Config) error {
	ctx, end, err := q.begin(ctx, "RelayOutbox")
	if err != nil {
		return err
	}
	defer end()
	// Run refuses a config without one of them.
	if config.Source != nil && config.OnProblem != nil {
		source := &kindSource{Source: config.Source, queue: q, onProblem: config.OnProblem}
		config.Source, config.OnProblem = source, source.report
	}
	return outbox.Run(ctx, q.durable, config)
}

// kindSource adds the options of the kinds to the rows of a source. The relay calls all of its
// methods from one goroutine. It hides optional methods of the source, so if outbox gets one, add
// it here.
type kindSource struct {
	outbox.Source
	queue     *Queue
	onProblem func(ctx context.Context, problem outbox.Problem)
	// lastRows has the rows of the last call of Unsettled, as the relay got them.
	lastRows []durable.Entry
}

// unknownKindMarker is the name of the limit in a row of an unknown kind. It is too long for a
// limit, so the queue never has it, and the relay holds back the row and those behind.
var unknownKindMarker = strings.Repeat("unknown kind ", 8)

func (s *kindSource) Unsettled(ctx context.Context, limit int) ([]durable.Entry, error) {
	rows, err := s.Source.Unsettled(ctx, limit)
	if err != nil {
		return nil, err
	}
	s.lastRows = slices.Clone(rows)
	for index, row := range rows {
		found, err := s.queue.registered(row.Codec)
		if err != nil {
			s.lastRows[index].LimitName = unknownKindMarker
			continue
		}
		s.lastRows[index] = found.options.entryWithDefaults(row)
	}
	return s.lastRows, nil
}

// report replaces the ErrUnknownLimit that the marker causes by ErrUnknownKind.
func (s *kindSource) report(ctx context.Context, problem outbox.Problem) {
	index := slices.IndexFunc(s.lastRows, func(row durable.Entry) bool {
		return row.ID == problem.ID && row.LimitName == unknownKindMarker
	})
	if index >= 0 && errors.Is(problem.Err, durable.ErrUnknownLimit) {
		problem.Err = unknownKindError(s.lastRows[index].Codec)
	}
	s.onProblem(ctx, problem)
}
