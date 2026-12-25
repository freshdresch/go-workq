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

func (p recordPage) Blocked() bool { return p.Reason == durable.ReasonBlocked }

func (p recordPage) LeftKey() bool {
	return p.Record.State == durable.RecordDead && p.Record.LeaveKeyWhenDead
}

// MayRetry leaves out the states in which RetryNow does nothing or is refused.
func (p recordPage) MayRetry() bool {
	return p.Record.State == durable.RecordScheduled || p.Record.State == durable.RecordDead
}

func pathID(r *http.Request) (durable.ID, error) {
	return durable.ParseID(r.PathValue("producer") + "/" + r.PathValue("sequence"))
}

type askIDFunc func(ctx context.Context, r *http.Request, pages site, id durable.ID) http.Handler

func withID(next askIDFunc) question {
	return func(r *http.Request, pages site) (http.Handler, askFunc) {
		id, err := pathID(r)
		if err != nil {
			return pages.problem(noSuchPage), nil
		}
		return nil, func(ctx context.Context) http.Handler { return next(ctx, r, pages, id) }
	}
}

func askRecord(queue *durable.Queue, format func(durable.Payload) string) question {
	return withID(func(
		ctx context.Context,
		_ *http.Request,
		pages site,
		id durable.ID,
	) http.Handler {
		explanation, err := queue.Explain(ctx, id)
		if errors.Is(err, durable.ErrNotFound) {
			return askStatus(ctx, queue, pages, id)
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
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// The function of the application can take long, so it runs after the turn.
			page.Payload = newPayloadText(payload, format)
			pages.page(http.StatusOK, "record", "Record", page).ServeHTTP(w, r)
		})
	})
}

// askStatus says what became of a record that is not pending.
func askStatus(ctx context.Context, queue *durable.Queue, pages site, id durable.ID) http.Handler {
	statuses, err := queue.Lookup(ctx, []durable.ID{id})
	if err != nil {
		return pages.problem(problemOf(err))
	}
	code := http.StatusOK
	if statuses[0].Kind == durable.StatusAbsent {
		code = http.StatusNotFound
	}
	return pages.page(code, "status", "Record", statuses[0])
}
