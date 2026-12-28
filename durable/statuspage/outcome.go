package statuspage

import (
	"net/http"
	"net/url"
	"strconv"

	"github.com/freshdresch/go-workq/durable"
)

// outcome is what a request changed. It travels in the query of the redirect after the request.
type outcome struct {
	Retried  uint64
	Dropped  uint64
	Canceled uint64
	// MovedOn counts the records that stay as they are, because they are not as the page showed them.
	MovedOn uint64
	// NotRetried counts the selected records that are left after an error ended the request.
	NotRetried uint64
	// NoneSelected means that the request had no records.
	NoneSelected bool
	// Unconfirmed is the only record whose change may still happen, if HasUnconfirmed is true.
	Unconfirmed    durable.ID
	HasUnconfirmed bool
}

// add returns false and adds nothing if the error of change is not about its record.
func (o *outcome) add(change Change) bool {
	switch {
	case change.Decision == durable.Applied:
		o.addApplied(change.Action)
	case change.Decision == durable.Unknown:
		o.Unconfirmed = change.ID
		o.HasUnconfirmed = true
	case movedOn(change.Err):
		o.MovedOn++
	default:
		return false
	}
	return true
}

func (o *outcome) addApplied(action Action) {
	switch action {
	case ActionRetry:
		o.Retried++
	case ActionDrop:
		o.Dropped++
	case ActionCancel:
		o.Canceled++
	}
}

func (o outcome) query() url.Values {
	query := url.Values{}
	for name, count := range map[string]uint64{
		"retried":  o.Retried,
		"dropped":  o.Dropped,
		"canceled": o.Canceled,
		"changed":  o.MovedOn,
		"left":     o.NotRetried,
	} {
		if count > 0 {
			query.Set(name, strconv.FormatUint(count, 10))
		}
	}
	if o.NoneSelected {
		query.Set("nothing", "1")
	}
	if o.HasUnconfirmed {
		query.Set("unknown", o.Unconfirmed.String())
	}
	return query
}

// listOutcome reads only what a retry of selected records can leave, because anyone can write a
// link to the page.
func listOutcome(r *http.Request) outcome {
	if r.PathValue("list") != names.Dead {
		return outcome{}
	}
	query := r.URL.Query()
	unconfirmed, err := durable.ParseID(query.Get("unknown"))
	return outcome{
		Retried:        countOf(query, "retried", recordsPerPage),
		MovedOn:        countOf(query, "changed", recordsPerPage),
		NotRetried:     countOf(query, "left", recordsPerPage),
		NoneSelected:   countOf(query, "nothing", 1) > 0,
		Unconfirmed:    unconfirmed,
		HasUnconfirmed: err == nil,
	}
}

// recordOutcome reads only what a change of the record can leave, like listOutcome.
func recordOutcome(r *http.Request, id durable.ID) outcome {
	query := r.URL.Query()
	return outcome{
		Retried:        countOf(query, "retried", 1),
		Dropped:        countOf(query, "dropped", 1),
		Canceled:       countOf(query, "canceled", 1),
		MovedOn:        countOf(query, "changed", 1),
		Unconfirmed:    id,
		HasUnconfirmed: query.Get("unknown") == id.String(),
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
