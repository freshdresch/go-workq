package statuspage

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

//go:embed style.css
var style string

//go:embed page.html
var pageSource string

var pageTemplate = template.Must(template.New("").Funcs(template.FuncMap{
	"bytes":   bytesText,
	"count":   countText[durable.Count],
	"total":   countText[uint64],
	"display": display,
	"latency": roundLatency,
	"stamp":   stateStamp,
	"names":   func() listNames { return names },
	"when":    newWhen,
}).Parse(pageSource))

func styleHash() string {
	sum := sha256.Sum256([]byte(style))
	return "sha256-" + base64.StdEncoding.EncodeToString(sum[:])
}

// siteInfo is what all pages share.
type siteInfo struct {
	// base is the escaped prefix, and every link starts with it.
	base string
	// mayChange lets the page retry, drop, and cancel records.
	mayChange bool
	// inMaintenance means that the application must open the queue again.
	inMaintenance bool
	// maintenanceStopsChanges means that the application allows changes, but the queue refuses them.
	maintenanceStopsChanges bool
	outcome                 outcome
}

// forState turns changes off if the queue would refuse them in this state.
func (s siteInfo) forState(state durable.OperationalState) siteInfo {
	allowed := s.mayChange
	s.mayChange = allowed && state == durable.StateActive
	s.inMaintenance = state == durable.StateMaintenanceRequired
	s.maintenanceStopsChanges = allowed && s.inMaintenance
	return s
}

func (s siteInfo) listPath(name string) string     { return s.base + "/lists/" + name }
func (s siteInfo) retryPath() string               { return s.listPath(names.Dead) + "/retry" }
func (s siteInfo) recordPath(id durable.ID) string { return s.base + "/records/" + id.String() }

func withQuery(path string, query url.Values) string {
	if len(query) == 0 {
		return path
	}
	return path + "?" + query.Encode()
}

func redirect(path string, query url.Values) answer {
	return http.RedirectHandler(withQuery(path, query), http.StatusSeeOther).ServeHTTP
}

// view is the data of one page. Its methods are for the template.
type view struct {
	site  siteInfo
	Title string
	Now   time.Time
	Body  any
}

func (view) Style() template.CSS               { return template.CSS(style) }
func (view) Lists() []list                     { return lists }
func (v view) Base() string                    { return v.site.base }
func (v view) MayChange() bool                 { return v.site.mayChange }
func (v view) ListPath(name string) string     { return v.site.listPath(name) }
func (v view) RecordPath(id durable.ID) string { return v.site.recordPath(id) }

func (v view) InMaintenance() bool { return v.site.inMaintenance }

func (v view) MaintenanceStopsChanges() bool { return v.site.maintenanceStopsChanges }

// ShownOutcome leaves out a drop or a cancellation if the page shows the record in another state. A
// canceled record is dropped once it has ended.
func (v view) ShownOutcome() outcome {
	shown := v.site.outcome
	if v.IsProblem() {
		return shown
	}

	ended, _ := v.Body.(notPendingPage)
	pending, _ := v.Body.(recordPage)
	dropped := ended.Dropped()
	canceled := pending.Record.Canceled || dropped
	if !dropped {
		shown.Dropped = 0
	}
	if !canceled {
		shown.Canceled = 0
	}
	return shown
}

// IsProblem reports whether the page stands in place of the one that was asked for.
func (v view) IsProblem() bool {
	_, ok := v.Body.(problem)
	return ok
}

// Subject is the ID that the title of the browser window needs beside that of the page.
func (v view) Subject() string {
	switch body := v.Body.(type) {
	case recordPage:
		return body.Record.ID.String()
	case durable.Record:
		return body.ID.String()
	case notPendingPage:
		return body.ID.String()
	default:
		return ""
	}
}

func (v view) RefusedID() string {
	text, _ := v.Body.(refusedID)
	return string(text)
}

type recordLink struct {
	Path     string
	Producer string
	Sequence uint64
}

func (v view) Link(id durable.ID) recordLink {
	return recordLink{
		Path:     v.site.recordPath(id),
		Producer: fmt.Sprintf("%x", id.Producer),
		Sequence: id.Sequence,
	}
}

func (s siteInfo) page(status int, name, title string, body any) answer {
	return func(w http.ResponseWriter, _ *http.Request) {
		var rendered bytes.Buffer
		data := view{site: s, Title: title, Now: time.Now(), Body: body}
		if err := pageTemplate.ExecuteTemplate(&rendered, name, data); err != nil {
			http.Error(w, "render page: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(status)
		// An error means that the client has gone.
		_, _ = w.Write(rendered.Bytes())
	}
}

// problem is a page in place of the one that was asked for.
type problem struct {
	status int
	Title  string
	Text   string
}

func (p problem) withoutChange() problem {
	p.Text += " Nothing was changed."
	return p
}

var (
	changeFromOtherSite = problem{
		http.StatusForbidden, "Request from another site",
		"The browser sent this change from another site, so nothing was changed. Behind a proxy that " +
			"changes the host name, the application must set Config.TrustedOrigins.",
	}
	embeddedInOtherSite = problem{
		http.StatusForbidden, "Request from another site",
		"A page of another site asked for this one. Open it with a link or its address.",
	}
	changesOff = problem{
		http.StatusForbidden, "Changes are off",
		"This page only shows the queue. The application can set Config.AllowChanges.",
	}
	busy = problem{
		http.StatusServiceUnavailable, "The queue is too busy",
		"The queue did not answer in time, or other requests to this page kept this one " +
			"waiting. Try again later. The overview always works.",
	}
	stopped = problem{
		http.StatusServiceUnavailable, "The queue has stopped",
		"The records cannot be read or changed until the application opens the queue again. The " +
			"overview shows the cause.",
	}
	needsMaintenance = problem{
		http.StatusServiceUnavailable, "The queue needs maintenance",
		"The queue changes nothing until the application opens it again. The overview shows the cause.",
	}
	badCursor = problem{
		http.StatusBadRequest, "No such place in the list",
		"This address is damaged, or it belongs to another list. Start at the first page of the list.",
	}
	noSuchPage = problem{
		http.StatusNotFound, "No such page", "This address has no list and no record.",
	}
)

func problemOf(err error) problem {
	switch {
	case errors.Is(err, durable.ErrMaintenanceRequired):
		return needsMaintenance
	// A stopped queue also returns its cause, which can be an ended context.
	case errors.Is(err, durable.ErrStopped), errors.Is(err, durable.ErrStorage):
		return stopped
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return busy
	case errors.Is(err, durable.ErrInvalidInput):
		return problem{http.StatusBadRequest, "The queue refused the request", err.Error()}
	default:
		return problem{http.StatusInternalServerError, "The queue returned an error", err.Error()}
	}
}

func (s siteInfo) problem(found problem) answer {
	return s.page(found.status, "problem", found.Title, found)
}

// display makes text from outside valid, because a browser would guess at invalid bytes.
func display(text string) string { return strings.ToValidUTF8(text, "?") }

func roundLatency(duration time.Duration) string {
	return duration.Round(time.Microsecond).String()
}

type when struct {
	Exact   string
	Machine string
	Age     string
}

// newWhen returns an empty Exact for a time that the queue does not know.
func newWhen(now, at time.Time) when {
	if at.IsZero() {
		return when{}
	}
	at = at.UTC()
	age := ago(now, at)
	return when{
		Exact:   at.Format("2006-01-02 15:04:05 UTC"),
		Machine: at.Format(time.RFC3339),
		Age:     age,
	}
}

func ago(now, at time.Time) string {
	switch {
	case now.Sub(at).Abs() < time.Second:
		return "now"
	case now.Before(at):
		return "in " + roughly(secondsBetween(now, at))
	default:
		return roughly(secondsBetween(at, now)) + " ago"
	}
}

// secondsBetween is exact where a time.Duration, which ends after 292 years, is not.
func secondsBetween(earlier, later time.Time) int64 {
	seconds := later.Unix() - earlier.Unix()
	if later.Nanosecond() < earlier.Nanosecond() {
		seconds--
	}
	return seconds
}

// roughly returns the largest unit of a positive time, and the next one unless it is zero.
func roughly(seconds int64) string {
	units := []struct {
		seconds int64
		name    string
	}{{24 * 60 * 60, "d"}, {60 * 60, "h"}, {60, "min"}, {1, "s"}}
	for len(units) > 1 && seconds < units[0].seconds {
		units = units[1:]
	}
	text := fmt.Sprintf("%d %s", seconds/units[0].seconds, units[0].name)
	if len(units) == 1 {
		return text
	}
	if rest := seconds % units[0].seconds / units[1].seconds; rest > 0 {
		text += fmt.Sprintf(" %d %s", rest, units[1].name)
	}
	return text
}

func countText[T ~uint32 | ~uint64](count T) string {
	digits := fmt.Sprint(uint64(count))
	for index := len(digits) - 3; index > 0; index -= 3 {
		digits = digits[:index] + "," + digits[index:]
	}
	return digits
}

func bytesText(size durable.Bytes) string {
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	if size < 1024 {
		return fmt.Sprintf("%d bytes", size)
	}
	value := float64(size) / 1024
	for value >= 1024 {
		value /= 1024
		units = units[1:]
	}
	return strings.TrimSuffix(fmt.Sprintf("%.1f", value), ".0") + " " + units[0]
}
