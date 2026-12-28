package statuspage

import (
	"context"
	"errors"
	"net/http"
	"unicode"
	"unicode/utf8"

	"github.com/freshdresch/go-workq/durable"
)

type recordPage struct {
	durable.Explanation
	Payload payloadText
}

// Sentence is that of Explain, which starts with the state.
func (p recordPage) Sentence() string {
	text := p.String()
	first, size := utf8.DecodeRuneInString(text)
	return string(unicode.ToUpper(first)) + text[size:] + "."
}

func (p recordPage) Dead() bool    { return p.Record.State == durable.RecordDead }
func (p recordPage) Blocked() bool { return p.Reason == durable.ReasonBlocked }

func (p recordPage) FreedKey() bool {
	return p.Dead() && p.Record.FreeSerialKeyWhenDead
}

// MayRetry leaves out the states in which RetryNow does nothing or is refused.
func (p recordPage) MayRetry() bool {
	return p.Record.State == durable.RecordScheduled || p.Dead()
}

// statusPage has methods for the template.
type statusPage struct{ durable.Status }

func (p statusPage) Finished() bool { return p.Kind == durable.StatusAcknowledged }
func (p statusPage) Dropped() bool  { return p.Kind == durable.StatusDropped }
func (p statusPage) Expired() bool  { return p.Kind == durable.StatusExpired }
func (p statusPage) Retired() bool  { return p.Kind == durable.StatusRetired }
func (p statusPage) Absent() bool   { return p.Kind == durable.StatusAbsent }

func pathID(r *http.Request) (durable.ID, error) {
	return durable.ParseID(r.PathValue("producer") + "/" + r.PathValue("sequence"))
}

func handleRecord(line gate, format formatFunc) http.Handler {
	return answering(func(r *http.Request) http.Handler {
		pages := line.currentPages()
		id, err := pathID(r)
		if err != nil {
			return pages.problem(noSuchPage)
		}
		pages.outcome = recordOutcome(r, id)
		return line.ask(r, pages, func(ctx context.Context) http.Handler {
			return readRecord(ctx, line.queue, pages, id, format)
		})
	})
}

func readRecord(
	ctx context.Context,
	queue *durable.Queue,
	pages site,
	id durable.ID,
	format formatFunc,
) http.Handler {
	explanation, err := queue.Explain(ctx, id)
	if errors.Is(err, durable.ErrNotFound) {
		return readStatus(ctx, queue, pages, id)
	}
	if err != nil {
		return pages.problem(problemOf(err))
	}
	page := recordPage{Explanation: explanation, Payload: payloadText{Hidden: true}}
	if format == nil {
		return pages.page(http.StatusOK, "record", "Record", page)
	}

	payload, err := queue.ReadPayload(ctx, id, readPayloadBytes)
	if errors.Is(err, durable.ErrNotFound) {
		page.Payload = payloadText{Problem: "The record finished while this page was read."}
		return pages.page(http.StatusOK, "record", "Record", page)
	}
	if err != nil {
		return pages.problem(problemOf(err))
	}
	return answering(func(r *http.Request) http.Handler {
		// The function of the application can take long, so it runs after the turn.
		page.Payload = newPayloadText(r.Context(), payload, format)
		return pages.page(http.StatusOK, "record", "Record", page)
	})
}

// readStatus says what became of a record that is not pending.
func readStatus(ctx context.Context, queue *durable.Queue, pages site, id durable.ID) http.Handler {
	statuses, err := queue.Lookup(ctx, []durable.ID{id})
	if err != nil {
		return pages.problem(problemOf(err))
	}
	page := statusPage{statuses[0]}
	code := http.StatusOK
	if page.Absent() {
		code = http.StatusNotFound
	}
	return pages.page(code, "status", "Record", page)
}
