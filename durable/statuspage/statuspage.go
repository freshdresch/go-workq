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
	turnTimeout = 2500 * time.Millisecond
	// queueTimeout starts with the turn. With one timeout for both, each request that waits behind a
	// stalled queue would ask it at the last moment, and leave a command there.
	queueTimeout = 2500 * time.Millisecond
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
// NewHandler returns [durable.ErrInvalidInput] for a prefix or an origin that is not valid.
func NewHandler(queue *durable.Queue, config Config) (http.Handler, error) {
	if queue == nil {
		return nil, fmt.Errorf("nil queue: %w", durable.ErrInvalidInput)
	}
	prefix, err := parsePrefix(config.Prefix)
	if err != nil {
		return nil, err
	}
	site := siteInfo{base: (&url.URL{Path: prefix}).EscapedPath(), mayChange: config.AllowChanges}

	protection := http.NewCrossOriginProtection()
	for _, origin := range config.TrustedOrigins {
		if err := checkOrigin(origin); err != nil {
			return nil, err
		}
		if err := protection.AddTrustedOrigin(origin); err != nil {
			return nil, fmt.Errorf("trusted origin %q: %w: %w", origin, durable.ErrInvalidInput, err)
		}
	}
	protection.SetDenyHandler(site.problem(changeFromOtherSite))

	mux := http.NewServeMux()
	addRoutes(mux, queue, site, config)
	handler := refuseEmbedding(site, protection.Handler(mux))
	return withHeaders(addMissingPrefix(prefix, site.base, handler)), nil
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
	site siteInfo,
	config Config,
) {
	turns := queueTurns{queue: queue, site: site, taken: make(chan struct{}, 1)}
	record := site.base + "/records/{producer}/{sequence}"
	mux.Handle("GET "+site.base+"/{$}", handleOverview(queue, site))
	mux.Handle("GET "+site.base+"/lookup", handleLookup(site))
	mux.Handle("GET "+site.base+"/lists/{list}", handleList(turns))
	mux.Handle("GET "+record, handleRecord(turns, config.FormatPayload))

	handleIfAllowed := func(method, path string, next http.Handler) {
		if !site.mayChange {
			mux.Handle(method+" "+path, site.problem(changesOff))
			return
		}
		next = refuseInMaintenance(turns, next)
		if method == http.MethodPost {
			next = withForm(site, next)
		}
		mux.Handle(method+" "+path, next)
	}
	confirmDrop := handleConfirmation(turns, ActionDrop, "Drop this record?")
	confirmCancel := handleConfirmation(turns, ActionCancel, "Cancel this record?")
	handleIfAllowed(http.MethodGet, record+"/drop", confirmDrop)
	handleIfAllowed(http.MethodGet, record+"/cancel", confirmCancel)

	report := config.OnChange
	if report == nil {
		report = func(context.Context, Change) {}
	}
	handleIfAllowed(http.MethodPost, record+"/drop", handleChange(turns, ActionDrop, report))
	handleIfAllowed(http.MethodPost, record+"/cancel", handleChange(turns, ActionCancel, report))
	handleIfAllowed(http.MethodPost, record+"/retry", handleChange(turns, ActionRetry, report))
	handleIfAllowed(http.MethodPost, site.retryPath(), handleRetrySelected(turns, report))
}

// answer writes the response to a request after its turn, so that a slow client cannot hold the
// turn. So an answer must not use the queue.
type answer func(http.ResponseWriter, *http.Request)

func (a answer) ServeHTTP(w http.ResponseWriter, r *http.Request) { a(w, r) }

// answerWith returns a handler that first finds the answer to a request, and then writes it.
func answerWith(find func(*http.Request) answer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		find(r)(w, r)
	})
}

// queueTurns lets one request at a time use the queue, because each read delays the commands of the
// application.
type queueTurns struct {
	queue *durable.Queue
	site  siteInfo
	taken chan struct{}
}

func (t queueTurns) currentSite() siteInfo { return t.site.forState(t.queue.Snapshot().State) }

// take waits for the turn of a request and gives the queue to work, only until work returns.
func (t queueTurns) take(
	r *http.Request,
	site siteInfo,
	work func(context.Context, *durable.Queue) answer,
) answer {
	waiting, stopWaiting := context.WithTimeout(r.Context(), turnTimeout)
	defer stopWaiting()
	select {
	case t.taken <- struct{}{}:
		defer func() { <-t.taken }()
	case <-waiting.Done():
	}
	if waiting.Err() != nil {
		if r.Method == http.MethodPost {
			return site.problem(busy.withoutChange())
		}
		return site.problem(busy)
	}

	// The queue still runs a command whose caller has left, so a client that hangs up keeps its turn.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), queueTimeout)
	defer cancel()
	return work(ctx, t.queue)
}

// addMissingPrefix lets every path start with the prefix, because ServeMux redirects to the cleaned
// path of a request, and that must be a path of the application.
func addMissingPrefix(prefix, escaped string, next http.Handler) http.Handler {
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
func refuseEmbedding(site siteInfo, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetchSite := r.Header.Get("Sec-Fetch-Site")
		fetchMode := r.Header.Get("Sec-Fetch-Mode")
		fromOtherSite := fetchSite == "cross-site" || fetchSite == "same-site"
		isRead := r.Method == http.MethodGet || r.Method == http.MethodHead
		if isRead && fromOtherSite && fetchMode != "" && fetchMode != "navigate" {
			site.problem(embeddedInOtherSite)(w, r)
			return
		}
		next.ServeHTTP(w, r)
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
