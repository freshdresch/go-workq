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

// maxFormBytes holds a full page of records, all of them selected. Each one is there twice, with
// less than 100 bytes each time.
const maxFormBytes = 16 << 10

// outcome is what changes did. It travels in the query of the redirect after them.
type outcome struct {
	Retried, Dropped, Canceled, Changed, Left uint64
	// Unknown is the only record whose change may still happen, or a zero ID without HasUnknown.
	Unknown    durable.ID
	HasUnknown bool
	Nothing    bool
}

func (o outcome) query() url.Values {
	query := url.Values{}
	for name, count := range map[string]uint64{
		"retried": o.Retried, "dropped": o.Dropped, "canceled": o.Canceled,
		"changed": o.Changed, "left": o.Left,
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
	if r.PathValue("list") != names.Dead {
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
		Canceled: countOf(query, "canceled", 1), Changed: countOf(query, "changed", 1),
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

// Action is what someone asked the page to do with a record.
type Action uint8

const (
	// ActionUnknown is the zero value, which no Change has.
	ActionUnknown Action = iota
	// ActionRetry calls [durable.Queue.RetryNow].
	ActionRetry
	// ActionDrop calls [durable.Queue.Drop].
	ActionDrop
	// ActionCancel calls [durable.Queue.Cancel]. The record can still be pending after an Applied,
	// until its function returns.
	ActionCancel
)

// String returns the action name, or Action(n) for an undeclared value n.
func (a Action) String() string {
	switch a {
	case ActionUnknown:
		return "unknown"
	case ActionRetry:
		return "retry"
	case ActionDrop:
		return "drop"
	case ActionCancel:
		return "cancel"
	default:
		return "Action(" + strconv.Itoa(int(a)) + ")"
	}
}

// Change is one change that the page tried, and what came of it.
type Change struct {
	Action Action
	ID     durable.ID
	// Decision is Unknown if the queue did not confirm the change in time. It may still happen.
	Decision durable.Decision
	// Err says why Decision is not Applied. It wraps [durable.ErrConflict] if the record is no longer
	// as the page showed it, also if it has ended.
	Err error
}

type changeFunc func(context.Context, Change)

// changeShown reports ErrConflict without a change if the record is not as it was shown anymore. It
// checks this right before the change, so a change at the same moment can slip through.
func changeShown(
	ctx context.Context,
	queue *durable.Queue,
	action Action,
	record selected,
) Change {
	change := Change{Action: action, ID: record.id, Decision: durable.NotApplied}
	current, err := queue.LookupRecord(ctx, record.id)
	if err != nil {
		change.Err = asConflict(err)
		return change
	}
	if shownState(current) != record.shown {
		change.Err = durable.ErrConflict
		return change
	}

	change.Decision, err = action.run(ctx, queue, record.id)
	change.Err = asConflict(err)
	return change
}

func (a Action) run(
	ctx context.Context,
	queue *durable.Queue,
	id durable.ID,
) (durable.Decision, error) {
	switch a {
	case ActionCancel:
		result, err := queue.Cancel(ctx, id)
		return result.Decision, err
	case ActionDrop:
		result, err := queue.Drop(ctx, id)
		return result.Decision, err
	default:
		result, err := queue.RetryNow(ctx, id)
		return result.Decision, err
	}
}

func asConflict(err error) error {
	if movedOn(err) && !errors.Is(err, durable.ErrConflict) {
		return errors.Join(durable.ErrConflict, err)
	}
	return err
}

// reportThen puts the reports into the answer, because report can take long. A client that has left
// does not end the context, because the changes happened.
func reportThen(report changeFunc, changes []Change, next answer) answer {
	return func(w http.ResponseWriter, r *http.Request) {
		for _, change := range changes {
			report(context.WithoutCancel(r.Context()), change)
		}
		next(w, r)
	}
}

// movedOn reports whether the queue refused a change because of the state of the record.
func movedOn(err error) bool {
	return errors.Is(err, durable.ErrConflict) || errors.Is(err, durable.ErrNotFound) ||
		errors.Is(err, durable.ErrRetired)
}

// withForm reads the form first, so that a slow client does not use up the time for the queue.
func withForm(site siteInfo, next http.Handler) http.Handler {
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
		site.problem(found)(w, r)
	})
}

func refuseInMaintenance(turns queueTurns, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		site := turns.currentSite()
		if site.maintenanceStopsChanges {
			site.problem(needsMaintenance)(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func handleChange(turns queueTurns, action Action, report changeFunc) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		id, err := pathID(r)
		if err != nil {
			return site.problem(noSuchPage)
		}
		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			record := selected{id: id, shown: r.PostForm.Get("shown")}
			change := changeShown(ctx, queue, action, record)
			var result outcome
			switch {
			case change.Decision == durable.Applied && action == ActionDrop:
				result.Dropped = 1
			case change.Decision == durable.Applied && action == ActionCancel:
				result.Canceled = 1
			case change.Decision == durable.Applied:
				result.Retried = 1
			case change.Decision == durable.Unknown:
				result.Unknown, result.HasUnknown = id, true
			case movedOn(change.Err):
				result.Changed = 1
			default:
				failed := site.problem(problemOf(change.Err).withoutChange())
				return reportThen(report, []Change{change}, failed)
			}
			return reportThen(report, []Change{change}, redirect(site.recordPath(id), result.query()))
		})
	})
}

// handleConfirmation asks for a confirmation, because the queue cannot undo a Drop or a Cancel. The
// page offers a Cancel only for a held record, and a Drop only for any other.
func handleConfirmation(turns queueTurns, action Action, title string) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		id, err := pathID(r)
		if err != nil {
			return site.problem(noSuchPage)
		}
		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			record, err := queue.LookupRecord(ctx, id)
			offered := record.Held == (action == ActionCancel) && !record.Canceled
			if movedOn(err) || (err == nil && !offered) {
				return redirect(site.recordPath(id), outcome{Changed: 1}.query())
			}
			if err != nil {
				return site.problem(problemOf(err))
			}
			return site.page(http.StatusOK, action.String(), title, record)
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

func handleRetrySelected(turns queueTurns, report changeFunc) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		chosen := r.PostForm["record"]
		if r.PostForm.Get("scope") == "page" {
			chosen = r.PostForm["listed"]
		}
		records, ok := parseSelected(chosen)
		if !ok {
			return site.problem(problem{
				http.StatusBadRequest, "The form cannot be read",
				fmt.Sprintf("It must name at most %d records. Nothing was changed.", pageRecords),
			})
		}
		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			result, changes := retrySelected(ctx, queue, records)
			query := result.query()
			// A form would change a kind that is not valid UTF-8 or that has a line break.
			for _, name := range []string{"kind", "after"} {
				if given := r.URL.Query().Get(name); given != "" {
					query.Set(name, given)
				}
			}
			return reportThen(report, changes, redirect(site.listPath(names.Dead), query))
		})
	})
}

// retrySelected stops at the first error that is not about its record, because the rest would fail
// too. So at most one record is unknown.
func retrySelected(
	ctx context.Context,
	queue *durable.Queue,
	records []selected,
) (result outcome, changes []Change) {
	for index, record := range records {
		change := changeShown(ctx, queue, ActionRetry, record)
		changes = append(changes, change)
		switch {
		case change.Decision == durable.Applied:
			result.Retried++
		case change.Decision == durable.Unknown:
			result.Unknown, result.HasUnknown = record.id, true
			result.Left = uint64(len(records) - index - 1)
			return result, changes
		case movedOn(change.Err):
			result.Changed++
		default:
			result.Left = uint64(len(records) - index)
			return result, changes
		}
	}
	return result, changes
}
