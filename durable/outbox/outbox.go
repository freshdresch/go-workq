package outbox

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	defaultBatchItems   = 64
	defaultPollInterval = time.Second
)

// callTimeout limits each call of Source and of OnProblem.
const callTimeout = 10 * time.Second

// Source is the outbox table of the application. [Run] calls it from one goroutine and waits for
// each call, also when the queue stops, so its methods must return soon after their ctx ends.
type Source interface {
	// Unsettled returns up to limit rows that are not settled yet, in the order in which they must
	// be submitted. The entries must stay unchanged until the next call. Its ctx ends with Run's
	// context, and Run then returns. It also ends after 10 seconds, and Run then reports the error
	// and calls Unsettled again.
	Unsettled(ctx context.Context, limit int) ([]durable.Entry, error)

	// Settle records what happened to rows. It must store all results or return an error, and Run
	// then calls it again with the same ones. It can also get a row that it has settled before. Its
	// ctx carries the values of Run's context but does not end with it, and is limited to 10 seconds.
	// The source may keep results, but must not change what their pointers point to.
	Settle(ctx context.Context, results []Result) error
}

// Result says what happened to one row. Later releases can add fields.
type Result struct {
	ID durable.ID

	// Skipped is set if the queue left out the entry because of durable.Entry.SkipIfWaiting. The row
	// is done, because the waiting record will do its work.
	Skipped *durable.SkippedEntry

	// Refused is nil if the queue has the record or skipped it. Otherwise, it says why this submission
	// stored nothing. After [durable.ErrInvalidInput], remove the cause, such as a low MaxPayload, and
	// make the row unsettled again. After [durable.ErrConflict], the queue has or had a record with
	// this ID and other content, so find out which one before you use a new ID, or the work can run
	// twice. After [durable.ErrRetired], the queue never accepts the ID again. If the work is still
	// owed, add a row with a new ID whose payload carries the original effect key.
	Refused error
}

// Config configures [Run].
type Config struct {
	// Source is required.
	Source Source

	// OnProblem is told about everything that delays or refuses rows. It is required, because Run
	// otherwise goes on without a sign. Log each problem, and raise an alert. The relay waits for the
	// call. Its context carries the values of Run's context but does not end with it, and is limited
	// to 10 seconds.
	OnProblem func(ctx context.Context, problem Problem)

	// BatchItems is the most rows of one read and one submission. Zero means 64. If the queue refuses
	// a batch, such as one above durable.BatchLimits, Run submits it in smaller parts.
	BatchItems int

	// PollInterval is the wait after a pass that did not fill a batch, and after a problem. Zero
	// means 1 second. A refused row is a problem too, so a table with a bad row in every batch moves
	// at most BatchItems rows for each PollInterval.
	PollInterval time.Duration

	// Wake, if set, ends the wait after a pass without a problem, so that a record starts soon after
	// its transaction commits. Make a channel with room for one value, and after each commit, send
	// without blocking, in a select with an empty default.
	Wake <-chan struct{}
}

// ProblemKind says what went wrong.
type ProblemKind uint8

const (
	// ProblemUnknown is never reported.
	ProblemUnknown ProblemKind = iota
	// ProblemReading is an error of Source.Unsettled, or rows that it must not return: more than
	// asked for, two with one ID, or one that Settle has just confirmed. Run submits none of them and
	// reads again after Config.PollInterval. If a confirmed row is still there, Run then submits it,
	// and if it was skipped because of durable.Entry.SkipIfWaiting, its work can run once more.
	ProblemReading
	// ProblemSettling is an error of Source.Settle. Until it succeeds, Run reads and submits
	// nothing. It tries again after Config.PollInterval.
	ProblemSettling
	// ProblemNoRoom is a row that the queue cannot take now. Err matches [durable.ErrCapacity] and
	// names the limit that is reached, or it matches [durable.ErrUnknownLimit] and names the
	// durable.Entry.LimitName that durable.Config.Limits does not have. The row and those behind it
	// wait, and Run tries again after Config.PollInterval. Queue.RelayOutbox of durable/jobs also
	// reports a row of an unknown kind this way. Some causes do not end by themselves, such as a
	// payload that DatabaseLimit has no room for.
	ProblemNoRoom
	// ProblemRefused is a row that the queue refused. Run settles it with the reason and goes on.
	ProblemRefused
)

// String returns the kind's name, or ProblemKind(n) for an undeclared value n.
func (k ProblemKind) String() string {
	switch k {
	case ProblemUnknown:
		return "unknown"
	case ProblemReading:
		return "reading"
	case ProblemSettling:
		return "settling"
	case ProblemNoRoom:
		return "no room"
	case ProblemRefused:
		return "refused"
	default:
		return "ProblemKind(" + strconv.Itoa(int(k)) + ")"
	}
}

// Problem describes something that delays or refuses rows.
type Problem struct {
	Kind ProblemKind
	// ID is the row that is concerned. It is always set for ProblemNoRoom and ProblemRefused, and
	// never for ProblemSettling. For ProblemReading, it is set for a repeated or confirmed row, which
	// Err then says. The zero ID is also a valid one, so do not compare with it.
	ID  durable.ID
	Err error
}

// Run copies the rows of config.Source into queue until a stop. It returns nil after ctx is
// canceled and after StopAdmission, which it notices within Config.PollInterval. If the queue stops
// for another reason, such as Close, maintenance, or a fault, Run returns the queue's error. For
// typed jobs, use Queue.RelayOutbox of durable/jobs, because Run does not know their limits.
//
// At a stop, Run calls Source.Settle a last time if rows that the queue accepted are not settled
// yet, unless a call or the report of its failure was running when the stop came. A stop can take
// 10 seconds for a call of the source and 10 more for one of OnProblem.
//
// If the last call of Settle fails, Run returns its error, and the next Run submits the rows again.
// This changes nothing while the queue keeps their receipts. A row that was skipped because of
// durable.Entry.SkipIfWaiting has none, so the queue can accept it then, and its work runs once
// more.
//
// Run does not close the queue. It returns [durable.ErrInvalidInput] for an invalid argument and
// for a queue with [durable.ProcessCrash], because a power loss could remove a record whose row is
// already settled.
func Run(ctx context.Context, queue *durable.Queue, config Config) error {
	if err := validate(ctx, queue, config); err != nil {
		return err
	}
	if config.BatchItems == 0 {
		config.BatchItems = defaultBatchItems
	}
	if config.PollInterval == 0 {
		config.PollInterval = defaultPollInterval
	}

	r := &relay{queue: queue, config: config, confirmed: make(map[durable.ID]struct{})}
	for {
		if stopped, err := r.stopped(ctx); stopped {
			return err
		}
		next, err := r.pass(ctx)
		if err != nil {
			_, stopErr := r.stopped(ctx)
			return errors.Join(stopErr, err)
		}
		r.wait(ctx, next)
	}
}

func validate(ctx context.Context, queue *durable.Queue, config Config) error {
	if ctx == nil {
		return fmt.Errorf("nil context: %w", durable.ErrInvalidInput)
	}
	if queue == nil {
		return fmt.Errorf("nil queue: %w", durable.ErrInvalidInput)
	}
	if config.Source == nil {
		return fmt.Errorf("nil source: %w", durable.ErrInvalidInput)
	}
	if config.OnProblem == nil {
		return fmt.Errorf("nil OnProblem: %w", durable.ErrInvalidInput)
	}
	if config.BatchItems < 0 {
		return fmt.Errorf("%d batch items: %w", config.BatchItems, durable.ErrInvalidInput)
	}
	if config.PollInterval < 0 {
		return fmt.Errorf("poll interval %v: %w", config.PollInterval, durable.ErrInvalidInput)
	}
	if durability := queue.Snapshot().Store.Durability; durability != durable.Synchronized {
		return fmt.Errorf("outbox with %s: %w", durability, durable.ErrInvalidInput)
	}
	return nil
}
