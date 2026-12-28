package statuspage

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	recordsPerPage = 50
	// Each call reads at most 1,024 rows, and other commands run between two calls.
	maxCallsPerPage = 32
)

// listNames are the names of the lists in the addresses of the page.
type listNames struct {
	Ready     string
	Held      string
	Scheduled string
	Retries   string
	Blocked   string
	Dead      string
}

var names = listNames{
	Ready:     "ready",
	Held:      "held",
	Scheduled: "scheduled",
	Retries:   "retries",
	Blocked:   "blocked",
	Dead:      "dead",
}

// list is one of the lists of the queue, with the time that matters for its state.
type list struct {
	Name     string
	Title    string
	Order    string
	TimeName string
	timeOf   func(durable.Record) time.Time
	query    durable.RecordQuery
}

var lists = []list{
	{
		Name: names.Ready, Title: "Ready", Order: "The most urgent come first, then the oldest.",
		TimeName: "Ready since",
		timeOf:   func(record durable.Record) time.Time { return record.ReadyAt },
		query:    durable.RecordQuery{List: durable.ListReady},
	},
	{
		Name: names.Held, Title: "Held", Order: "A worker holds these. The longest held come first.",
		TimeName: "Held since",
		timeOf:   func(record durable.Record) time.Time { return record.HeldSince },
		query:    durable.RecordQuery{List: durable.ListHeld},
	},
	{
		Name: names.Scheduled, Title: "Scheduled",
		Order:    "These wait for a time. The next due come first.",
		TimeName: "Due",
		timeOf:   func(record durable.Record) time.Time { return record.DueAt },
		query:    durable.RecordQuery{List: durable.ListScheduled},
	},
	{
		Name: names.Retries, Title: "Retries",
		Order:    "These failed before and wait for a time. The order is that of the IDs.",
		TimeName: "Due",
		timeOf:   func(record durable.Record) time.Time { return record.DueAt },
		query:    durable.RecordQuery{List: durable.ListRetrying},
	},
	{
		Name: names.Blocked, Title: "Blocked",
		Order:    "These wait for an earlier record of the same serial key. Each key is together.",
		TimeName: "Accepted",
		timeOf:   func(record durable.Record) time.Time { return record.AcceptedAt },
		query:    durable.RecordQuery{List: durable.ListBlocked},
	},
	{
		Name: names.Dead, Title: "Dead",
		Order:    "These run only if you retry them. The longest dead come first, and expire first.",
		TimeName: "Dead since",
		timeOf:   func(record durable.Record) time.Time { return record.DeadAt },
		query:    durable.RecordQuery{List: durable.ListDead},
	},
}

type listPage struct {
	list
	Rows []row
	Kind string
	// After is the cursor of this page, and Next that of the following one. Either can be empty.
	After durable.Cursor
	Next  durable.Cursor
}

type row struct {
	durable.Record
	Time time.Time
}

func (p listPage) NotFull() bool  { return len(p.Rows) < recordsPerPage }
func (p listPage) MayRetry() bool { return p.Name == names.Dead && len(p.Rows) > 0 }

// PagePath is one value, because html/template escapes the = in a query that follows a path.
func (v view) PagePath(name, kind string, after durable.Cursor) string {
	return withQuery(v.site.listPath(name), listQuery(kind, after))
}

func (v view) RetryPath(kind string, after durable.Cursor) string {
	return withQuery(v.site.retryPath(), listQuery(kind, after))
}

func listQuery(kind string, after durable.Cursor) url.Values {
	query := url.Values{}
	if kind != "" {
		query.Set("kind", kind)
	}
	if after != "" {
		query.Set("after", string(after))
	}
	return query
}

func handleList(turns queueTurns) http.Handler {
	return answerWith(func(r *http.Request) answer {
		site := turns.currentSite()
		site.outcome = listOutcome(r)
		index := slices.IndexFunc(lists, func(each list) bool { return each.Name == r.PathValue("list") })
		if index < 0 {
			return site.problem(noSuchPage)
		}

		given := r.URL.Query()
		page := listPage{
			list:  lists[index],
			Kind:  given.Get("kind"),
			After: durable.Cursor(given.Get("after")),
		}

		longest := turns.queue.Snapshot().Store.Policy.MaxCodec
		if durable.Bytes(len(page.Kind)) > longest {
			return site.problem(problem{
				http.StatusBadRequest, "No such kind",
				fmt.Sprintf("This kind is too long. The queue allows at most %d bytes.", longest),
			})
		}

		return turns.take(r, site, func(ctx context.Context, queue *durable.Queue) answer {
			return readList(ctx, r.Context(), queue, site, page)
		})
	})
}

// readList stops between two calls to the queue if the client has left, because nobody then reads
// the page. Only clientCtx says so, because ctx outlives the client.
func readList(
	ctx, clientCtx context.Context,
	queue *durable.Queue,
	site siteInfo,
	page listPage,
) answer {
	query := page.query
	query.Codec = page.Kind
	query.After = page.After

	// A page of the queue can be short, or empty, although more records follow.
	for call := range maxCallsPerPage {
		if clientCtx.Err() != nil {
			return site.problem(busy)
		}

		query.Limit = recordsPerPage - len(page.Rows)
		found, err := queue.ListRecords(ctx, query)
		cursorFromAddress := call == 0 && page.After != ""
		if cursorFromAddress && errors.Is(err, durable.ErrInvalidInput) {
			return site.problem(badCursor)
		}
		if err != nil {
			return site.problem(problemOf(err))
		}

		for _, record := range found.Records {
			page.Rows = append(page.Rows, row{Record: record, Time: page.timeOf(record)})
		}
		page.Next = found.Next
		query.After = found.Next
		if page.Next == "" || !page.NotFull() {
			break
		}
	}

	return site.page(http.StatusOK, "list", page.Title, page)
}
