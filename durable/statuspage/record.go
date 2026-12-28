package statuspage

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/freshdresch/go-workq/durable"
)

type recordPage struct {
	durable.Explanation
	Payload payloadText
}

// Sentence makes a sentence of the text of the embedded Explanation.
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

// notPendingPage says what became of a record, or that the queue does not know it.
type notPendingPage struct{ durable.Status }

func (p notPendingPage) Finished() bool { return p.Kind == durable.StatusAcknowledged }
func (p notPendingPage) Dropped() bool  { return p.Kind == durable.StatusDropped }
func (p notPendingPage) Expired() bool  { return p.Kind == durable.StatusExpired }
func (p notPendingPage) Retired() bool  { return p.Kind == durable.StatusRetired }
func (p notPendingPage) Absent() bool   { return p.Kind == durable.StatusAbsent }

func pathID(r *http.Request) (durable.ID, error) {
	return durable.ParseID(r.PathValue("producer") + "/" + r.PathValue("sequence"))
}

func handleRecord(turns queueTurns, format formatFunc) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		id, err := pathID(r)
		if err != nil {
			return site.problem(noSuchPage)
		}
		site.outcome = recordOutcome(r, id)

		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			return readRecord(ctx, queue, site, id, format)
		})
	})
}

func readRecord(
	ctx context.Context,
	queue *durable.Queue,
	site siteInfo,
	id durable.ID,
	format formatFunc,
) answer {
	explanation, err := queue.Explain(ctx, id)
	if errors.Is(err, durable.ErrNotFound) {
		return readNotPending(ctx, queue, site, id)
	}
	if err != nil {
		return site.problem(problemOf(err))
	}

	page := recordPage{Explanation: explanation, Payload: payloadText{Hidden: true}}
	if format == nil {
		return site.page(http.StatusOK, "record", "Record", page)
	}

	payload, err := queue.ReadPayload(ctx, id, maxReadBytes)
	if errors.Is(err, durable.ErrNotFound) {
		page.Payload = payloadText{Problem: "The record finished while this page was read."}
		return site.page(http.StatusOK, "record", "Record", page)
	}
	if err != nil {
		return site.problem(problemOf(err))
	}

	return func(w http.ResponseWriter, r *http.Request) {
		// The function of the application can take long, so it runs after the turn.
		page.Payload = newPayloadText(r.Context(), payload, format)
		site.page(http.StatusOK, "record", "Record", page)(w, r)
	}
}

func readNotPending(
	ctx context.Context,
	queue *durable.Queue,
	site siteInfo,
	id durable.ID,
) answer {
	statuses, err := queue.Lookup(ctx, []durable.ID{id})
	if err != nil {
		return site.problem(problemOf(err))
	}

	page := notPendingPage{statuses[0]}
	httpStatus := http.StatusOK
	if page.Absent() {
		httpStatus = http.StatusNotFound
	}
	return site.page(httpStatus, "notPending", "Record", page)
}

// refusedID is a text that is not an ID. The form for a lookup shows it again.
type refusedID string

func handleLookup(site siteInfo) http.Handler {
	return answerWith(func(r *http.Request) answer {
		text := strings.TrimSpace(r.URL.Query().Get("id"))
		id, err := durable.ParseID(text)
		if err != nil {
			return site.page(
				http.StatusBadRequest, "lookup", "Look up a record", refusedID(text),
			)
		}
		return redirect(site.recordPath(id), nil)
	})
}
