package statuspage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// maxFormBytes holds a full page of selected records, each of which takes less than 100 bytes.
const maxFormBytes = 16 << 10

// outcome is what changes did. It travels in the query of the redirect after them.
type outcome struct {
	Retried, Dropped, Changed, Left uint64
	// Unknown is the only record whose change may still happen, or a zero ID without HasUnknown.
	Unknown    durable.ID
	HasUnknown bool
	Nothing    bool
}

func (o outcome) query() url.Values {
	query := url.Values{}
	for name, count := range map[string]uint64{
		"retried": o.Retried, "dropped": o.Dropped, "changed": o.Changed, "left": o.Left,
	} {
		if count > 0 {
			query.Set(name, strconv.FormatUint(count, 10))
		}
	}
	if o.HasUnknown {
		query.Set("unknown", o.Unknown.String())
	}
	if len(query) == 0 {
		query.Set("nothing", "1")
	}
	return query
}

// Each page reads only the outcomes that a change can leave there, because anyone can write a link.

func listOutcome(r *http.Request) outcome {
	if r.PathValue("list") != "dead" {
		return outcome{}
	}
	query := r.URL.Query()
	unknown, err := durable.ParseID(query.Get("unknown"))
	return outcome{
		Retried: countOf(query, "retried", pageRecords), Changed: countOf(query, "changed", pageRecords),
		Left: countOf(query, "left", pageRecords), Nothing: countOf(query, "nothing", 1) > 0,
		Unknown: unknown, HasUnknown: err == nil,
	}
}

func recordOutcome(r *http.Request, id durable.ID) outcome {
	query := r.URL.Query()
	return outcome{
		Retried: countOf(query, "retried", 1), Dropped: countOf(query, "dropped", 1),
		Changed: countOf(query, "changed", 1),
		Unknown: id, HasUnknown: query.Get("unknown") == id.String(),
	}
}

// countOf returns zero for anything but a number up to most.
func countOf(query url.Values, name string, most uint64) uint64 {
	count, err := strconv.ParseUint(query.Get(name), 10, 64)
	if err != nil || count > most {
		return 0
	}
	return count
}

// shownState is what a form carries, so that a change does nothing to a record that has moved on.
func shownState(record durable.Record) string {
	return fmt.Sprintf("%s %d", record.State, record.FailedAttempts)
}

type recordChange func(context.Context, durable.ID) (durable.CommitResult, error)

// changeShown returns ErrConflict without a change if the record is not as it was shown anymore. It
// checks this right before the change, so a change at the same moment can slip through.
func changeShown(
	ctx context.Context,
	queue *durable.Queue,
	id durable.ID,
	shown string,
	change recordChange,
) (durable.Decision, error) {
	record, err := queue.LookupRecord(ctx, id)
	if err != nil {
		return durable.NotApplied, err
	}
	if shownState(record) != shown {
		return durable.NotApplied, durable.ErrConflict
	}
	result, err := change(ctx, id)
	return result.Decision, err
}

// movedOn reports whether the queue refused a change because of the state of the record.
func movedOn(err error) bool {
	return errors.Is(err, durable.ErrConflict) || errors.Is(err, durable.ErrNotFound) ||
		errors.Is(err, durable.ErrRetired)
}

// withForm reads the form first, so that a slow client does not use up the time for the queue.
func withForm(pages site, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxFormBytes)
		err := r.ParseForm()
		if err == nil {
			next.ServeHTTP(w, r)
			return
		}
		found := problem{http.StatusBadRequest, "The form cannot be read", "Nothing was changed."}
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			found.status = http.StatusRequestEntityTooLarge
		}
		pages.problem(found).ServeHTTP(w, r)
	})
}

func refuseInMaintenance(line gate, next http.Handler) http.Handler {
	return answering(func(*http.Request) http.Handler {
		pages := line.currentPages()
		if pages.maintenance {
			return pages.problem(needsMaintenance)
		}
		return next
	})
}

func handleChange(line gate, change recordChange, applied outcome) http.Handler {
	return answering(func(r *http.Request) http.Handler {
		pages := line.currentPages()
		id, err := pathID(r)
		if err != nil {
			return pages.problem(noSuchPage)
		}
		return line.ask(r, pages, func(ctx context.Context) http.Handler {
			decision, err := changeShown(ctx, line.queue, id, r.PostForm.Get("shown"), change)
			var result outcome
			switch {
			case decision == durable.Applied:
				result = applied
			case decision == durable.Unknown:
				result = outcome{Unknown: id, HasUnknown: true}
			case movedOn(err):
				result = outcome{Changed: 1}
			default:
				return pages.problem(problemOf(err).withoutChange())
			}
			return redirect(pages.recordPath(id), result.query())
		})
	})
}

// handleDropQuestion asks for a confirmation, because the queue cannot undo a Drop.
func handleDropQuestion(line gate) http.Handler {
	return answering(func(r *http.Request) http.Handler {
		pages := line.currentPages()
		id, err := pathID(r)
		if err != nil {
			return pages.problem(noSuchPage)
		}
		return line.ask(r, pages, func(ctx context.Context) http.Handler {
			record, err := line.queue.LookupRecord(ctx, id)
			if record.Held || movedOn(err) {
				return redirect(pages.recordPath(id), outcome{Changed: 1}.query())
			}
			if err != nil {
				return pages.problem(problemOf(err))
			}
			return pages.page(http.StatusOK, "drop", "Drop this record?", record)
		})
	})
}

type selected struct {
	id    durable.ID
	shown string
}

func parseSelected(values []string) ([]selected, bool) {
	if len(values) > pageRecords {
		return nil, false
	}
	records := make([]selected, 0, len(values))
	for _, value := range values {
		text, shown, _ := strings.Cut(value, " ")
		id, err := durable.ParseID(text)
		if err != nil {
			return nil, false
		}
		records = append(records, selected{id: id, shown: shown})
	}
	return records, true
}

func handleRetrySelected(line gate) http.Handler {
	return answering(func(r *http.Request) http.Handler {
		pages := line.currentPages()
		records, ok := parseSelected(r.PostForm["record"])
		if !ok {
			return pages.problem(problem{
				http.StatusBadRequest, "The form cannot be read",
				fmt.Sprintf("It must name at most %d records. Nothing was changed.", pageRecords),
			})
		}
		return line.ask(r, pages, func(ctx context.Context) http.Handler {
			query := retrySelected(ctx, line.queue, records).query()
			// A form would change a kind that is not valid UTF-8 or that has a line break.
			for _, name := range []string{"kind", "after"} {
				if given := r.URL.Query().Get(name); given != "" {
					query.Set(name, given)
				}
			}
			return redirect(pages.listPath("dead"), query)
		})
	})
}

// retrySelected stops at the first error that is not about its record, because the rest would fail
// too. So at most one record is unknown.
func retrySelected(ctx context.Context, queue *durable.Queue, records []selected) outcome {
	var result outcome
	for index, record := range records {
		decision, err := changeShown(ctx, queue, record.id, record.shown, queue.RetryNow)
		switch {
		case decision == durable.Applied:
			result.Retried++
		case decision == durable.Unknown:
			result.Unknown, result.HasUnknown = record.id, true
			result.Left = uint64(len(records) - index - 1)
			return result
		case movedOn(err):
			result.Changed++
		default:
			result.Left = uint64(len(records) - index)
			return result
		}
	}
	return result
}
