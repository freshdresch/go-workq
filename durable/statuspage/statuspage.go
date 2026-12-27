package statuspage

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"
	"unicode"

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
	// AllowChanges lets everyone who can open the page retry, drop, and cancel records.
	AllowChanges bool
	// TrustedOrigins are other origins that may send changes, such as "https://ops.example.com". They
	// are only for a proxy that changes the host name of the requests. Write them as browsers send
	// them, in lower case and without a default port.
	TrustedOrigins []string
	// FormatPayload returns the text that the page shows for a payload, such as [JSON]. It gets the
	// context of the request. Data has at most the first 64 KiB, and it was cut if it is shorter than
	// Size. The page shows at most 256 KiB of the result. The function must support concurrent calls.
	// If it is nil, the page shows no payloads, because they can hold personal data.
	FormatPayload func(context.Context, durable.Payload) string
	// OnChange, if set, gets each change that the page tried, also one that the queue refused, such
	// as for a log of who did what. It does not get a request that the page refused before that,
	// such as one from another site. It runs after the change and before the answer, once for each
	// record. The context has the values of the request, such as the user that the sign-in put
	// there. It has no deadline, and it does not end if the client leaves, so OnChange must limit
	// its own time. It must support concurrent calls.
	OnChange func(context.Context, Change)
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
		if err := checkOrigin(origin); err != nil {
			return nil, err
		}
		if err := protection.AddTrustedOrigin(origin); err != nil {
			return nil, fmt.Errorf("trusted origin %q: %w: %w", origin, durable.ErrInvalidInput, err)
		}
	}
	protection.SetDenyHandler(pages.problem(otherSite))

	mux := http.NewServeMux()
	addRoutes(mux, queue, pages, config)
	handler := refuseEmbedding(pages, protection.Handler(mux))
	return withHeaders(withPrefix(prefix, pages.base, handler)), nil
}

func parsePrefix(prefix string) (string, error) {
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return "", nil
	}
	clean := trimmed[0] == '/' && trimmed != "/" && path.Clean(trimmed) == trimmed
	if !clean {
		return "", fmt.Errorf(
			"prefix %q is not a clean path such as /queue: %w", prefix, durable.ErrInvalidInput,
		)
	}
	return trimmed, nil
}

// checkOrigin refuses what no browser sends, because such an origin would never match.
func checkOrigin(origin string) error {
	refused := func(reason string) error {
		return fmt.Errorf("trusted origin %q %s: %w", origin, reason, durable.ErrInvalidInput)
	}
	parsed, err := url.Parse(origin)
	if err != nil {
		return refused("is not a URL")
	}
	isASCII := !strings.ContainsFunc(origin, func(char rune) bool { return char > unicode.MaxASCII })
	defaultPorts := map[string]string{"http": "80", "https": "443"}
	switch port := parsed.Port(); {
	case origin != strings.ToLower(origin):
		return refused("has upper case letters, but browsers send lower case")
	case !isASCII:
		return refused("has other letters than ASCII, but browsers send them as xn--")
	case strings.HasSuffix(parsed.Host, ":"):
		return refused("has an empty port")
	case port != "" && port == defaultPorts[parsed.Scheme]:
		return refused("names the default port, which browsers leave out")
	default:
		return nil
	}
}

func addRoutes(
	mux *http.ServeMux,
	queue *durable.Queue,
	pages site,
	config Config,
) {
	line := gate{queue: queue, pages: pages, turn: make(chan struct{}, 1)}
	record := pages.base + "/records/{producer}/{sequence}"
	mux.Handle("GET "+pages.base+"/{$}", handleOverview(queue, pages))
	mux.Handle("GET "+pages.base+"/lookup", handleLookup(pages))
	mux.Handle("GET "+pages.base+"/lists/{list}", handleList(line))
	mux.Handle("GET "+record, handleRecord(line, config.FormatPayload))

	change := func(method, path string, next http.Handler) {
		handler := pages.problem(changesOff)
		if pages.changes {
			handler = refuseInMaintenance(line, next)
		}
		if pages.changes && method == http.MethodPost {
			handler = withForm(pages, handler)
		}
		mux.Handle(method+" "+path, handler)
	}
	change(http.MethodGet, record+"/drop", handleQuestion(line, ActionDrop, "Drop this record?"))
	change(http.MethodGet, record+"/cancel", handleQuestion(line, ActionCancel, "Cancel this job?"))
	report := config.OnChange
	if report == nil {
		report = func(context.Context, Change) {}
	}
	change(http.MethodPost, record+"/drop", handleChange(line, ActionDrop, report))
	change(http.MethodPost, record+"/cancel", handleChange(line, ActionCancel, report))
	change(http.MethodPost, record+"/retry", handleChange(line, ActionRetry, report))
	change(http.MethodPost, pages.retryPath(), handleRetrySelected(line, report))
}

// answering returns a handler that chooses the answer of each request.
func answering(choose func(*http.Request) http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		choose(r).ServeHTTP(w, r)
	})
}

// gate lets one request at a time ask the queue, because each read delays the commands of the
// application.
type gate struct {
	queue *durable.Queue
	pages site
	turn  chan struct{}
}

func (g gate) currentPages() site { return g.pages.inState(g.queue.Snapshot().State) }

// ask waits for the turn and then calls next. The turn ends before the answer of next, because a
// slow client could otherwise hold it. So that answer must not ask the queue.
func (g gate) ask(
	r *http.Request,
	pages site,
	next func(context.Context) http.Handler,
) http.Handler {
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
	return next(ctx)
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

// refuseEmbedding refuses reads that a page of another site makes with the sign-in of its visitor.
// A link to this page is a navigation, and old browsers and other clients do not send the headers.
func refuseEmbedding(pages site, next http.Handler) http.Handler {
	return answering(func(r *http.Request) http.Handler {
		origin, mode := r.Header.Get("Sec-Fetch-Site"), r.Header.Get("Sec-Fetch-Mode")
		fromOtherSite := origin == "cross-site" || origin == "same-site"
		isRead := r.Method == http.MethodGet || r.Method == http.MethodHead
		if isRead && fromOtherSite && mode != "" && mode != "navigate" {
			return pages.problem(embedded)
		}
		return next
	})
}

func withHeaders(next http.Handler) http.Handler {
	policy := "default-src 'none'; style-src '" + styleHash() + "'; form-action 'self'; " +
		"frame-ancestors 'none'; base-uri 'none'"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Cache-Control", "no-store")
		header.Set("Content-Security-Policy", policy)
		header.Set("Cross-Origin-Resource-Policy", "same-origin")
		header.Set("Referrer-Policy", "same-origin")
		header.Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}
