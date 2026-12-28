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

// maxFormBytes holds a full page of records. A selected one is there twice, as "listed" and as
// "record", with less than 100 bytes each time.
const maxFormBytes = 16 << 10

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

// shownRecord is a record as the page showed it.
type shownRecord struct {
	id    durable.ID
	stamp string
}

// stateStamp returns the state and the failed attempts, such as "dead 3". While a record has the
// same stamp, the page takes it for unchanged.
func stateStamp(record durable.Record) string {
	return fmt.Sprintf("%s %d", record.State, record.FailedAttempts)
}

// changeIfAsShown reports ErrConflict without a change if the record has moved on. It checks this
// right before the change, so a change at the same moment can slip through.
func changeIfAsShown(
	ctx context.Context,
	queue *durable.Queue,
	action Action,
	record shownRecord,
) Change {
	change := Change{Action: action, ID: record.id, Decision: durable.NotApplied}
	current, err := queue.LookupRecord(ctx, record.id)
	if err != nil {
		change.Err = asConflict(err)
		return change
	}
	if stateStamp(current) != record.stamp {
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
	case ActionRetry:
		result, err := queue.RetryNow(ctx, id)
		return result.Decision, err
	case ActionDrop:
		result, err := queue.Drop(ctx, id)
		return result.Decision, err
	case ActionCancel:
		result, err := queue.Cancel(ctx, id)
		return result.Decision, err
	default:
		return durable.NotApplied, fmt.Errorf("run %v: %w", a, durable.ErrInvalidInput)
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

// movedOn reports whether err means that the record is not in the state that the page showed.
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

		record := shownRecord{id: id, stamp: r.PostForm.Get("shown")}
		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			change := changeIfAsShown(ctx, queue, action, record)
			changes := []Change{change}

			var result outcome
			if !result.add(change) {
				failed := problemOf(change.Err).withoutChange()
				return reportThen(report, changes, site.problem(failed))
			}
			return reportThen(report, changes, redirect(site.recordPath(id), result.query()))
		})
	})
}

// handleConfirmation asks for a confirmation, because the queue cannot undo a Drop or a Cancel.
func handleConfirmation(turns queueTurns, action Action, title string) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		id, err := pathID(r)
		if err != nil {
			return site.problem(noSuchPage)
		}

		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			record, err := queue.LookupRecord(ctx, id)
			if err != nil && !movedOn(err) {
				return site.problem(problemOf(err))
			}
			if err != nil || !canEnd(action, record) {
				return redirect(site.recordPath(id), outcome{MovedOn: 1}.query())
			}
			return site.page(http.StatusOK, action.String(), title, record)
		})
	})
}

// canEnd reports whether action can end the record now. A worker holds only some records, and
// those can only be canceled. All others can only be dropped.
func canEnd(action Action, record durable.Record) bool {
	if record.Canceled {
		return false
	}
	if record.Held {
		return action == ActionCancel
	}
	return action == ActionDrop
}

// chosenRecords returns false for a form that the page does not send. "Retry all on this page"
// takes each record that the page listed, and "Retry selected" only those with a check mark.
func chosenRecords(form url.Values) ([]shownRecord, bool) {
	chosen := form["record"]
	if form.Get("scope") == "page" {
		chosen = form["listed"]
	}
	if len(chosen) > recordsPerPage {
		return nil, false
	}

	records := make([]shownRecord, 0, len(chosen))
	for _, value := range chosen {
		text, stamp, _ := strings.Cut(value, " ")
		id, err := durable.ParseID(text)
		if err != nil {
			return nil, false
		}
		records = append(records, shownRecord{id: id, stamp: stamp})
	}
	return records, true
}

func handleRetrySelected(turns queueTurns, report changeFunc) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		records, ok := chosenRecords(r.PostForm)
		if !ok {
			return site.problem(problem{
				http.StatusBadRequest, "The form cannot be read",
				fmt.Sprintf("It must name at most %d records. Nothing was changed.", recordsPerPage),
			})
		}

		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			result, changes := retrySelected(ctx, queue, records)
			query := result.query()
			// These are in the address of the form, because a field of the form would change a kind that
			// is not valid UTF-8 or that has a line break.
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
// too. So at most one record is unconfirmed. Only OnChange gets the error. The operator sees how
// many records are left, on a list that asks the queue again and shows a problem that lasts.
func retrySelected(
	ctx context.Context,
	queue *durable.Queue,
	records []shownRecord,
) (result outcome, changes []Change) {
	left := len(records)
	for _, record := range records {
		change := changeIfAsShown(ctx, queue, ActionRetry, record)
		changes = append(changes, change)
		if !result.add(change) {
			break
		}
		left--
		if result.HasUnconfirmed {
			break
		}
	}

	result.NotRetried = uint64(left)
	result.NoneSelected = len(records) == 0
	return result, changes
}
