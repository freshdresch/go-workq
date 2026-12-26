package statuspage

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	turnLimit = 2500 * time.Millisecond
	// askLimit starts with the turn. With one limit for both, each request that waits behind a stalled
	// queue would ask at the last moment, and leave a command there.
	askLimit = 2500 * time.Millisecond
)

// Config configures [NewHandler]. Its zero value is a page at the root of a server that changes
// nothing and hides the payloads.
type Config struct {
	// Prefix is the path at which the application mounts the handler, such as "/queue". Every link and
	// redirect starts with it. A slash at its end changes nothing.
	Prefix string
	// AllowChanges lets everyone who can open the page retry and drop records.
	AllowChanges bool
	// TrustedOrigins are other origins that may send changes, such as "https://ops.example.com". They
	// are only for a proxy that changes the host name of the requests.
	TrustedOrigins []string
	// FormatPayload returns the text that the page shows for a payload, such as [JSON]. Data has at
	// most the first 64 KiB, and it was cut if it is shorter than Size. The page shows at most 256 KiB
	// of the result. The function must support concurrent calls. If it is nil, the page shows no
	// payloads, because they can hold personal data.
	FormatPayload func(durable.Payload) string
}

// NewHandler returns the status page of queue. Mount it at Config.Prefix, behind the authentication
// of the application. The prefix can stay in the paths of the requests. It can also be missing,
// such as after http.StripPrefix, unless it starts with the name of a page, such as "/records".
//
// NewHandler returns [durable.ErrInvalidInput] for a prefix or an origin that is not valid, and
// [durable.ErrUnsupported] for a queue on sqlite-wal-v1.
func NewHandler(queue *durable.Queue, config Config) (http.Handler, error) {
	if queue == nil {
		return nil, fmt.Errorf("nil queue: %w", durable.ErrInvalidInput)
	}
	if format := queue.Snapshot().Store.Policy.Format; format != durable.FormatV2 {
		return nil, fmt.Errorf("status page on %s: %w", format, durable.ErrUnsupported)
	}
	prefix, err := parsePrefix(config.Prefix)
	if err != nil {
		return nil, err
	}
	pages := site{base: (&url.URL{Path: prefix}).EscapedPath(), changes: config.AllowChanges}
	protection := http.NewCrossOriginProtection()
	for _, origin := range config.TrustedOrigins {
		if err := protection.AddTrustedOrigin(origin); err != nil {
			return nil, fmt.Errorf("trusted origin %q: %w: %w", origin, durable.ErrInvalidInput, err)
		}
	}
	protection.SetDenyHandler(pages.problem(otherSite))

	mux := http.NewServeMux()
	addRoutes(mux, queue, pages, config.FormatPayload)
	return withHeaders(withPrefix(prefix, pages.base, protection.Handler(mux))), nil
}

func parsePrefix(prefix string) (string, error) {
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return "", nil
	}
	if trimmed[0] != '/' || path.Clean(trimmed) != trimmed {
		return "", fmt.Errorf(
			"prefix %q is not a clean path such as /queue: %w", prefix, durable.ErrInvalidInput,
		)
	}
	return trimmed, nil
}

func addRoutes(
	mux *http.ServeMux,
	queue *durable.Queue,
	pages site,
	format func(durable.Payload) string,
) {
	line := gate{queue: queue, pages: pages, turn: make(chan struct{}, 1)}
	record := pages.base + "/records/{producer}/{sequence}"
	mux.Handle("GET "+pages.base+"/{$}", handleOverview(queue, pages))
	mux.Handle("GET "+pages.base+"/lookup", handleLookup(pages))
	mux.Handle("GET "+pages.base+"/lists/{list}", line.handler(listOutcome, askList(queue)))
	mux.Handle("GET "+record, line.handler(recordOutcome, askRecord(queue, format)))

	change := func(method, path string, next question) {
		handler := pages.problem(changesOff)
		if pages.changes {
			handler = line.handler(noOutcome, refuseInMaintenance(next))
		}
		if pages.changes && method == http.MethodPost {
			handler = withForm(pages, handler)
		}
		mux.Handle(method+" "+path, handler)
	}
	drop := askChange(queue, queue.Drop, outcome{Dropped: 1})
	retry := askChange(queue, queue.RetryNow, outcome{Retried: 1})
	change(http.MethodGet, record+"/drop", askBeforeDrop(queue))
	change(http.MethodPost, record+"/drop", drop)
	change(http.MethodPost, record+"/retry", retry)
	change(http.MethodPost, pages.base+"/lists/dead/retry", askRetrySelected(queue))
}

// question checks a request without the queue. It returns either the answer to a request that it
// refuses, or a function that asks the queue. The answer of that function must not ask it again.
type question func(r *http.Request, pages site) (refusal http.Handler, ask askFunc)

type askFunc func(context.Context) http.Handler

// gate lets one request at a time ask the queue, because each read delays the commands of the
// application.
type gate struct {
	queue *durable.Queue
	pages site
	turn  chan struct{}
}

func (g gate) handler(outcomeOf func(*http.Request) outcome, next question) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages := g.pages.inState(g.queue.Snapshot().State)
		pages.outcome = outcomeOf(r)
		answer, ask := next(r, pages)
		if answer == nil {
			// The turn ends before the answer, because a slow client could otherwise hold it.
			answer = g.takeTurn(r, pages, ask)
		}
		answer.ServeHTTP(w, r)
	})
}

func (g gate) takeTurn(r *http.Request, pages site, ask askFunc) http.Handler {
	waiting, stopWaiting := context.WithTimeout(r.Context(), turnLimit)
	defer stopWaiting()
	select {
	case g.turn <- struct{}{}:
		defer func() { <-g.turn }()
	case <-waiting.Done():
	}
	if waiting.Err() != nil {
		if r.Method == http.MethodPost {
			return pages.problem(busy.withoutChange())
		}
		return pages.problem(busy)
	}

	// The queue still runs a command whose caller has left, so a client that hangs up keeps its turn.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), askLimit)
	defer cancel()
	return ask(ctx)
}

// withPrefix adds a missing prefix, because the redirects of ServeMux repeat the path of a request.
func withPrefix(prefix, escaped string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == prefix || strings.HasPrefix(r.URL.Path, prefix+"/") {
			next.ServeHTTP(w, r)
			return
		}
		target := *r.URL
		target.Path = prefix + target.Path
		if target.RawPath != "" {
			target.RawPath = escaped + target.RawPath
		}
		prefixed := *r
		prefixed.URL = &target
		next.ServeHTTP(w, &prefixed)
	})
}

func withHeaders(next http.Handler) http.Handler {
	policy := "default-src 'none'; style-src '" + styleHash() + "'; form-action 'self'; " +
		"frame-ancestors 'none'; base-uri 'none'"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Cache-Control", "no-store")
		header.Set("Content-Security-Policy", policy)
		header.Set("Referrer-Policy", "same-origin")
		header.Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}
