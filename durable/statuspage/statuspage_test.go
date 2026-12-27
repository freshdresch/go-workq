package statuspage_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/statuspage"
)

// limit is that for the turn, and also that for the queue.
const limit = 2500 * time.Millisecond

// hostile tries to leave an element, an attribute, a URL, and valid UTF-8.
const hostile = "\"'><script>alert(1)</script>&after=x#%00\xff\u202e"

func open(t *testing.T, change func(*durable.Config)) *durable.Queue {
	t.Helper()
	return openIn(t, filepath.Join(t.TempDir(), "queue"), change)
}

func openIn(t *testing.T, directory string, change func(*durable.Config)) *durable.Queue {
	t.Helper()
	config := durable.Config{Durability: durable.ProcessCrash}
	if change != nil {
		change(&config)
	}
	queue, err := durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	return queue
}

func submit(t *testing.T, queue *durable.Queue, first, count uint64, entry durable.Entry) {
	t.Helper()
	for sequence := first; sequence < first+count; {
		var batch []durable.Entry
		for ; sequence < first+count && len(batch) < 256; sequence++ {
			entry.ID.Sequence = sequence
			batch = append(batch, entry)
		}
		_, err := queue.SubmitBatch(t.Context(), batch)
		require.NoError(t, err)
	}
}

func receive(t *testing.T, queue *durable.Queue) durable.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	deliveries, err := queue.Receive(ctx, 1)
	require.NoError(t, err)
	return deliveries[0]
}

func fail(t *testing.T, queue *durable.Queue, text string, final bool) {
	t.Helper()
	request := durable.FailRequest{
		Token: receive(t, queue).Token, Err: errors.New(text), Final: final,
	}
	_, err := queue.Fail(t.Context(), request)
	require.NoError(t, err)
}

// kill submits records that are then dead.
func kill(t *testing.T, queue *durable.Queue, first, count uint64, entry durable.Entry) {
	t.Helper()
	submit(t, queue, first, count, entry)
	for range count {
		fail(t, queue, hostile, true)
	}
}

func recordPath(sequence uint64) string {
	return "/records/" + durable.ID{Sequence: sequence}.String()
}

type client struct {
	t       *testing.T
	handler http.Handler
}

func newClient(t *testing.T, queue *durable.Queue, config statuspage.Config) client {
	t.Helper()
	handler, err := statuspage.NewHandler(queue, config)
	require.NoError(t, err)
	return client{t: t, handler: handler}
}

func (c client) do(request *http.Request) (*http.Response, string) {
	c.t.Helper()
	recorder := httptest.NewRecorder()
	c.handler.ServeHTTP(recorder, request)
	return recorder.Result(), recorder.Body.String()
}

func (c client) get(target string, status int) string {
	c.t.Helper()
	response, body := c.do(httptest.NewRequestWithContext(c.t.Context(), "GET", target, nil))
	require.Equal(c.t, status, response.StatusCode, "%s: %s", target, body)
	return body
}

func post(t *testing.T, target string, form url.Values) *http.Request {
	body := strings.NewReader(form.Encode())
	request := httptest.NewRequestWithContext(t.Context(), "POST", target, body)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return request
}

// change sends a form and returns the page to which the redirect leads.
func (c client) change(target string, form url.Values) string {
	c.t.Helper()
	response, body := c.do(post(c.t, target, form))
	require.Equal(c.t, http.StatusSeeOther, response.StatusCode, body)
	return c.get(response.Header.Get("Location"), http.StatusOK)
}

var linkPattern = regexp.MustCompile(`(?:href|action)="([^"]*)"`)

func linksOf(page string) (links []string) {
	for _, match := range linkPattern.FindAllStringSubmatch(page, -1) {
		links = append(links, html.UnescapeString(match[1]))
	}
	return links
}

var tagPattern = regexp.MustCompile(`(?s)<style>.*?</style>|<[^>]*>`)

// textOf returns what a visitor reads, with one space between the parts.
func textOf(page string) string {
	text := html.UnescapeString(tagPattern.ReplaceAllString(page, " "))
	return strings.Join(strings.Fields(text), " ")
}

func TestEveryLinkStaysUnderThePrefix(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 0, 60, durable.Entry{Codec: hostile, Payload: []byte(hostile)})
	fine := func(handler http.Handler) http.Handler { return handler }
	strip := func(handler http.Handler) http.Handler { return http.StripPrefix("/queue", handler) }
	for _, test := range []struct {
		name, prefix, start string
		mount               func(http.Handler) http.Handler
	}{
		{"root", "", "/", fine},
		{"prefix", "/queue", "/queue/", fine},
		{"slash", "/queue/", "/queue/", fine},
		{"stripped", "/queue", "/queue/", strip},
		{"escaped", "/a b/{c}", "/a%20b/%7Bc%7D/", fine},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			page := newClient(t, queue, statuspage.Config{
				Prefix: test.prefix, AllowChanges: true, FormatPayload: statuspage.JSON,
			})
			page.handler = test.mount(page.handler)
			base := strings.TrimSuffix(test.start, "/")
			waiting := []string{test.start, base + "/lists/dead?kind=" + url.QueryEscape(hostile)}
			seen := map[string]bool{}
			for len(waiting) > 0 {
				link := waiting[0]
				waiting = waiting[1:]
				if seen[link] {
					continue
				}
				seen[link] = true
				require.True(t, strings.HasPrefix(link, test.start), link)
				if strings.Contains(link, "/retry") || strings.HasSuffix(link, "/lookup") {
					continue
				}
				body := page.get(link, http.StatusOK)
				assert.NotContains(t, body, "<script", link)
				waiting = append(waiting, linksOf(body)...)
			}
			// The overview, 6 lists, 2 more pages with and without the filter, and each record with its
			// 2 forms are there, and the links for a retry and a lookup.
			assert.Greater(t, len(seen), 1+6+3+60*3)

			response, _ := page.do(post(t, base+recordPath(0)+"/retry", nil))
			assert.Equal(t, base+recordPath(0)+"?changed=1", response.Header.Get("Location"))
			lookup := base + "/lookup?id=+" + url.QueryEscape(durable.ID{Sequence: 9}.String())
			response, _ = page.do(httptest.NewRequest("GET", lookup, nil))
			assert.Equal(t, base+recordPath(9), response.Header.Get("Location"))
			if base != (&url.URL{Path: base}).EscapedPath() {
				return // ServeMux of Go 1.25 escapes such a prefix twice when it cleans a path.
			}
			response, _ = page.do(httptest.NewRequest("GET", base+"//evil.example/../lists/dead", nil))
			assert.Equal(t, base+"/lists/dead", response.Header.Get("Location"))
		})
	}
}

func TestViews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, func(config *durable.Config) {
			config.Retry.MaxAttempts = 3
			config.Retry.DeadRetention = 24 * time.Hour
		})
		page := newClient(t, queue, statuspage.Config{FormatPayload: statuspage.JSON})
		kill(t, queue, 1, 1, durable.Entry{}) // It expires below.
		submit(t, queue, 2, 1, durable.Entry{})
		_, err := queue.AckBatch(t.Context(), []durable.Token{receive(t, queue).Token})
		require.NoError(t, err)
		retired := durable.ID{Producer: durable.ProducerID("old"), Sequence: 5}
		_, err = queue.RetireThrough(t.Context(), retired.Producer, 7)
		require.NoError(t, err)
		time.Sleep(25 * time.Hour)

		kill(t, queue, 10, 1, durable.Entry{Codec: hostile, SerialKey: "a", Payload: []byte(`{"a":[1]}`)})
		submit(t, queue, 11, 1, durable.Entry{Codec: "blocked", SerialKey: "a"})
		submit(t, queue, 12, 1, durable.Entry{Codec: "scheduled", RunAt: time.Now().Add(26 * time.Hour)})
		submit(t, queue, 13, 1, durable.Entry{Codec: "failed"})
		fail(t, queue, "later", false)
		submit(t, queue, 14, 1, durable.Entry{Codec: "held"})
		receive(t, queue)
		submit(t, queue, 15, 1, durable.Entry{Codec: "ready", Priority: durable.PriorityLow})
		time.Sleep(200 * time.Millisecond)

		visible := strings.ToValidUTF8(hostile, "?")
		const midnight = "2000-01-02 01:00:00 UTC now"
		for target, wants := range map[string][]string{
			"/": {
				"Running", "Ready 1 ", "Held 1 ", "Scheduled 2 Retries: 1", "Blocked 1 ", "Dead 1 ",
				"6 of 100,000", "under 1%", "Expired 1 ", "Commit time, mean",
			},
			"/lists/ready": {" ready ", " low ", "0 of 3", "Ready since", midnight},
			"/lists/held":  {" held ", "Held since", midnight},
			"/lists/scheduled": {
				" failed ", "1 of 3", " scheduled ", "2000-01-03 03:00:00 UTC", "in 1 d 1 h",
			},
			"/lists/retries":         {" failed ", "1 of 3"},
			"/lists/blocked":         {" blocked ", "Accepted", midnight},
			"/lists/dead":            {visible, "Dead since", midnight},
			"/lists/dead?kind=other": {"No record of this kind."},
			recordPath(10): {
				"Dead since 01:00 UTC after 1 attempt, and expires at 2000-01-03 01:00 UTC.",
				"It stops its serial key.", "Kind " + visible, "Last error " + visible,
				"9 bytes", `{ "a": [ 1 ] }`,
			},
			recordPath(11):                 {"Blocked by " + durable.ID{Sequence: 10}.String()},
			recordPath(14):                 {"Held by a caller since 01:00 UTC."},
			recordPath(15):                 {"Ready since 01:00 UTC and loaded, and waits for a Receive"},
			recordPath(1):                  {"Expired.", "2000-01-02 00:00:00 UTC"},
			recordPath(2):                  {"Finished.", "2000-01-01 00:00:00 UTC", "1 d 1 h ago"},
			"/records/" + retired.String(): {"Retired.", "up to 7 again"},
		} {
			body := page.get(target, http.StatusOK)
			for _, want := range wants {
				assert.Contains(t, textOf(body), want, target)
			}
			assert.NotContains(t, body, "<script", target)
		}
		assert.Contains(t, linksOf(page.get(recordPath(11), http.StatusOK)), recordPath(10))
		assert.NotContains(t, page.get("/lists/dead", http.StatusOK), "<pre", "a list has no error texts")
		for target, status := range map[string]int{
			"/records/x/1": http.StatusNotFound, "/lists/other": http.StatusNotFound,
			"/lookup?id=" + url.QueryEscape(hostile): http.StatusBadRequest,
		} {
			assert.NotContains(t, page.get(target, status), "<script", target)
		}
		assert.Contains(t, textOf(page.get(recordPath(99), http.StatusNotFound)), "Not known.")
		for target, want := range map[string]string{
			"/lists/dead?after=x":                         "This address is damaged",
			"/lists/dead?kind=" + strings.Repeat("k", 65): "at most 64 bytes",
		} {
			assert.Contains(t, page.get(target, http.StatusBadRequest), want)
		}
		title := "<title>Record " + durable.ID{Sequence: 2}.String() + " "
		assert.Contains(t, page.get(recordPath(2), http.StatusOK), title)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestHeadersAllowOnlyTheInlineStyle(t *testing.T) {
	t.Parallel()
	page := newClient(t, open(t, nil), statuspage.Config{})
	for _, target := range []string{"/", "/lists/none", "/none"} {
		response, body := page.do(httptest.NewRequest("GET", target, nil))
		assert.Equal(t, "no-store", response.Header.Get("Cache-Control"))
		assert.Equal(t, "nosniff", response.Header.Get("X-Content-Type-Options"))
		assert.Equal(t, "same-origin", response.Header.Get("Referrer-Policy"))
		assert.Equal(t, "same-origin", response.Header.Get("Cross-Origin-Resource-Policy"))
		_, rest, styled := strings.Cut(body, "<style>")
		if !styled {
			continue
		}
		style, _, _ := strings.Cut(rest, "</style>")
		sum := sha256.Sum256([]byte(style))
		assert.Equal(t, "default-src 'none'; style-src 'sha256-"+
			base64.StdEncoding.EncodeToString(sum[:])+"'; form-action 'self'; "+
			"frame-ancestors 'none'; base-uri 'none'", response.Header.Get("Content-Security-Policy"))
		assert.NotContains(t, body, ` style="`)
	}
}

func TestOtherSitesCanOnlyLinkToThePage(t *testing.T) {
	t.Parallel()
	page := newClient(t, open(t, nil), statuspage.Config{})
	for _, test := range []struct {
		site, mode string
		status     int
	}{
		{"cross-site", "no-cors", http.StatusForbidden},
		{"same-site", "cors", http.StatusForbidden},
		{"cross-site", "navigate", http.StatusOK},
		{"cross-site", "", http.StatusOK},
		{"same-origin", "cors", http.StatusOK},
		{"none", "navigate", http.StatusOK},
		{"", "", http.StatusOK},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			request := httptest.NewRequest(method, "/", nil)
			request.Header.Set("Sec-Fetch-Site", test.site)
			request.Header.Set("Sec-Fetch-Mode", test.mode)
			response, _ := page.do(request)
			assert.Equal(t, test.status, response.StatusCode, "%s %+v", method, test)
		}
	}
}

func TestPagesOfAList(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	submit(t, queue, 0, 120, durable.Entry{Priority: durable.PriorityHigh, Codec: "first"})
	// 32 calls read 32,768 records.
	submit(t, queue, 1000, 32_768, durable.Entry{Codec: "other"})
	submit(t, queue, 50_000, 1, durable.Entry{Priority: durable.PriorityLow, Codec: "last"})
	page := newClient(t, queue, statuspage.Config{})
	next := func(body string) string {
		links := linksOf(body)
		require.Contains(t, body, "Next page")
		return links[len(links)-1]
	}

	seen := map[string]int{}
	target := "/lists/ready?kind=first"
	for _, want := range []int{50, 50, 20} {
		body := page.get(target, http.StatusOK)
		rows := regexp.MustCompile(`class="id" href="([^"]+)"`).FindAllStringSubmatch(body, -1)
		assert.Len(t, rows, want)
		for _, row := range rows {
			seen[row[1]]++
		}
		if want == 50 {
			target = next(body)
		}
	}
	assert.Len(t, seen, 120)

	body := page.get("/lists/ready?kind=last", http.StatusOK)
	assert.Contains(t, body, "Not all records were searched yet.")
	assert.NotContains(t, body, "No record of this kind.")
	assert.Contains(t, page.get(next(body), http.StatusOK), recordPath(50_000))
}

func TestPayloads(t *testing.T) {
	t.Parallel()
	queue := open(t, func(config *durable.Config) { config.Policy.MaxPayload = 1 << 20 })
	payload := []byte(strings.Repeat("s", 100<<10))
	submit(t, queue, 1, 1, durable.Entry{Codec: "large", Payload: payload})
	hidden := newClient(t, queue, statuspage.Config{}).get(recordPath(1), http.StatusOK)
	assert.Contains(t, hidden, "Payloads are hidden")
	assert.NotContains(t, hidden, "sss")

	for name, test := range map[string]struct {
		format func(context.Context, durable.Payload) string
		want   string
	}{
		"cut": {
			func(_ context.Context, payload durable.Payload) string {
				assert.Equal(t, "large", payload.Codec)
				assert.Len(t, payload.Data, 64<<10)
				assert.Equal(t, durable.Bytes(100<<10), payload.Size)
				return strings.Repeat("~", 1<<20)
			},
			"The first 64 KiB of 100 KiB. Only the beginning of the text is shown.",
		},
		"panic": {
			func(context.Context, durable.Payload) string { panic(hostile) },
			"Config.FormatPayload panicked: &#34;&#39;&gt;&lt;script&gt;",
		},
	} {
		t.Run(name, func(t *testing.T) {
			body := newClient(t, queue, statuspage.Config{FormatPayload: test.format}).
				get(recordPath(1), http.StatusOK)
			assert.Contains(t, body, test.want)
			assert.LessOrEqual(t, strings.Count(body, "~"), 256<<10)
		})
	}
}

func TestJSON(t *testing.T) {
	t.Parallel()
	format := func(data string) string {
		return statuspage.JSON(t.Context(), durable.Payload{Data: []byte(data)})
	}
	nested := func(depth int) string {
		return strings.Repeat("[", depth) + strings.Repeat("]", depth)
	}
	brackets := `["` + strings.Repeat(`[\"`, 80) + `"]`
	for payload, want := range map[string]string{
		`{"b":1,"a":"<"}`: "{\n  \"b\": 1,\n  \"a\": \"<\"\n}",
		brackets:          "[\n  " + brackets[1:len(brackets)-1] + "\n]",
		nested(33):        `"` + nested(33) + `"`,
		`{"a":`:           `"{\"a\":"`,
		"":                `""`,
		"\x00\xff\u202e":  `"\x00\xff\u202e"`,
	} {
		assert.Equal(t, want, format(payload))
	}
	assert.Contains(t, format(nested(32)), "\n")

	cut := func(data string) string {
		payload := durable.Payload{Data: []byte(data), Size: 100}
		return statuspage.JSON(t.Context(), payload)
	}
	assert.Equal(t, `{"a":"ü`, cut(`{"a":"ü`))
	assert.Equal(t, `{"a":"`, cut("{\"a\":\"\xc3"), "the cut split a character")
	assert.Equal(t, `"\xff{\"a\""`, cut("\xff{\"a\""))

	largest := strings.Replace(nested(32), "[]", "["+strings.Repeat("1,", 32<<10)+"1]", 1)
	assert.Less(t, len(format(largest)), 3<<20)
	assert.Less(t, len(format(strings.Repeat("[", 64<<10))), 1<<20)
}

func TestNewHandlerRefuses(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	for _, config := range []statuspage.Config{
		{Prefix: "queue"}, {Prefix: "//evil.example"}, {Prefix: "/a/../b"}, {Prefix: "/a//"},
		{Prefix: "//"},
		{TrustedOrigins: []string{"ops.example.com"}},
		{TrustedOrigins: []string{"https://Ops.example.com"}},
		{TrustedOrigins: []string{"https://ops.example.com:443"}},
		{TrustedOrigins: []string{"http://ops.example.com:80"}},
		{TrustedOrigins: []string{"https://ops.example.com:"}},
		{TrustedOrigins: []string{"https://öps.example.com"}},
	} {
		_, err := statuspage.NewHandler(queue, config)
		assert.ErrorIs(t, err, durable.ErrInvalidInput, "%+v", config)
	}
	_, err := statuspage.NewHandler(nil, statuspage.Config{})
	assert.ErrorIs(t, err, durable.ErrInvalidInput)
	old := open(t, func(config *durable.Config) {
		config.Policy = durable.Policy{
			Format: durable.FormatV1, MaxPayload: 1024, MaxPendingItems: 8, MaxPendingPayload: 1024,
			MaxReceipts: 8, MaxProducers: 1, DatabaseLimit: 1 << 20,
		}
	})
	_, err = statuspage.NewHandler(old, statuspage.Config{})
	assert.ErrorIs(t, err, durable.ErrUnsupported)
}

func shown(state string) url.Values { return url.Values{"shown": {state}} }

func selection(state string, sequences ...uint64) url.Values {
	form := url.Values{}
	for _, sequence := range sequences {
		form.Add("record", durable.ID{Sequence: sequence}.String()+" "+state)
	}
	return form
}

func stateOf(t *testing.T, queue *durable.Queue, sequence uint64) durable.StatusKind {
	t.Helper()
	statuses, err := queue.Lookup(t.Context(), []durable.ID{{Sequence: sequence}})
	require.NoError(t, err)
	return statuses[0].Kind
}

func TestChanges(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 5, durable.Entry{Codec: "a&b"})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})

	body := page.get(recordPath(1), http.StatusOK)
	assert.Contains(t, body, `name="shown" value="dead 1"`)
	assert.Contains(t, body, `aria-label="Retry now: record `+durable.ID{Sequence: 1}.String())
	body = page.change(recordPath(1)+"/retry", shown("dead 1"))
	assert.Contains(t, body, "1 record will run again.")
	assert.Equal(t, durable.StatusPending, stateOf(t, queue, 1))

	// The record failed again after someone else retried it, and then a worker holds it.
	fail(t, queue, "again", true)
	for _, form := range []url.Values{shown("dead 1"), nil} {
		for _, action := range []string{"/retry", "/drop"} {
			assert.Contains(t, page.change(recordPath(1)+action, form), "no longer as the page showed it")
			assert.Equal(t, durable.StatusDead, stateOf(t, queue, 1), action)
		}
	}
	page.change(recordPath(1)+"/retry", shown("dead 2"))
	held := receive(t, queue)
	assert.NotContains(t, page.get(recordPath(1), http.StatusOK), "Drop…")
	body = page.change(recordPath(1)+"/drop", shown("ready 2"))
	assert.Contains(t, body, "no longer as the page showed it")
	_, err := queue.AckBatch(t.Context(), []durable.Token{held.Token})
	require.NoError(t, err)

	question := page.get(recordPath(2)+"/drop", http.StatusOK)
	assert.Contains(t, question, "This cannot be undone.")
	assert.Contains(t, question, `value="dead 1"`)
	assert.Equal(t, durable.StatusDead, stateOf(t, queue, 2))
	assert.Contains(t, page.change(recordPath(2)+"/drop", shown("dead 1")), "The record was dropped.")
	assert.Equal(t, durable.StatusDropped, stateOf(t, queue, 2))

	const retry = "/lists/dead/retry?kind=a%26b"
	list := page.get("/lists/dead?kind=a%26b", http.StatusOK)
	assert.Contains(t, linksOf(list), retry)
	assert.Contains(t, list, `value="`+durable.ID{Sequence: 3}.String()+` dead 1"`)
	assert.Contains(t, page.change(retry, selection("dead 1")), "No record was selected.")
	form := selection("dead 1", 1, 3, 4)
	form.Set("record", durable.ID{Sequence: 5}.String()+" dead 7")
	form["record"] = append(form["record"], selection("dead 1", 1, 3, 4)["record"]...)
	body = page.change(retry, form)
	assert.Contains(t, body, "2 records will run again.")
	assert.Contains(t, body, "2 records are no longer as the page showed them")
	assert.Contains(t, body, `value="a&amp;b"`, "the filter stays")
	assert.Equal(t, durable.StatusDead, stateOf(t, queue, 5))

	many := selection("dead 1", make([]uint64, 51)...)
	response, _ := page.do(post(t, retry, many))
	assert.Equal(t, http.StatusBadRequest, response.StatusCode)
	many.Set("other", strings.Repeat("k", 20<<10))
	response, _ = page.do(post(t, retry, many))
	assert.Equal(t, http.StatusRequestEntityTooLarge, response.StatusCode)
	page.get(recordPath(5)+"/retry?shown=dead+1", http.StatusMethodNotAllowed)
	body = page.change(recordPath(5)+"/retry?shown=dead+1", nil)
	assert.Contains(t, body, "no longer as the page showed it")
	assert.Equal(t, durable.StatusDead, stateOf(t, queue, 5))
}

func TestCancelOfAHeldRecord(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	submit(t, queue, 1, 1, durable.Entry{})
	var changes []statuspage.Change
	page := newClient(t, queue, statuspage.Config{
		AllowChanges: true,
		OnChange: func(_ context.Context, change statuspage.Change) {
			changes = append(changes, change)
		},
	})
	const button, state = "Cancel this job…", "canceled, ends when its function returns"
	target := recordPath(1) + "/cancel"
	assert.NotContains(t, page.get(recordPath(1), http.StatusOK), button)
	page.get(target, http.StatusSeeOther)

	held := receive(t, queue)
	page.get(recordPath(1)+"/drop", http.StatusSeeOther)
	body := page.get(recordPath(1), http.StatusOK)
	assert.Contains(t, body, button)
	assert.Contains(t, linksOf(body), target)
	newClient(t, queue, statuspage.Config{}).get(target, http.StatusForbidden)
	question := page.get(target, http.StatusOK)
	assert.Contains(t, question, "The function can still finish its work")
	assert.Contains(t, question, `value="ready 0"`)

	body = page.change(target, shown("ready 0"))
	assert.Contains(t, body, "The job was canceled.")
	assert.Contains(t, body, state)
	assert.NotContains(t, body, button)
	assert.NotContains(t, body, "Drop…")
	assert.Contains(t, page.get("/lists/held", http.StatusOK), state)
	assert.Equal(t, durable.StatusPending, stateOf(t, queue, 1))
	page.get(target, http.StatusSeeOther)

	_, err := queue.Release(t.Context(), held.Token)
	require.NoError(t, err)
	body = page.get(recordPath(1)+"?canceled=1", http.StatusOK)
	assert.Contains(t, body, "The job was canceled.")
	assert.Contains(t, body, "Dropped.")
	assert.Contains(t, page.change(target, shown("ready 0")), "no longer as the page showed it")
	require.Len(t, changes, 2)
	assert.Equal(t, "cancel", changes[0].Action.String())
	assert.Equal(t, durable.Applied, changes[0].Decision)
	assert.ErrorIs(t, changes[1].Err, durable.ErrConflict)

	submit(t, queue, 2, 1, durable.Entry{})
	_, err = queue.AckBatch(t.Context(), []durable.Token{receive(t, queue).Token})
	require.NoError(t, err)
	body = page.get(recordPath(2)+"?canceled=1", http.StatusOK)
	assert.NotContains(t, body, "The job was canceled.", "the function finished its work")
}

type unreadForm struct{ t *testing.T }

func (u unreadForm) Read([]byte) (int, error) {
	assert.Fail(u.t, "the form was read")
	return 0, io.EOF
}

func TestRefusedChanges(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 2, durable.Entry{})
	const proxy = "https://ops.example.com"
	off := newClient(t, queue, statuspage.Config{})
	on := newClient(t, queue, statuspage.Config{AllowChanges: true, TrustedOrigins: []string{proxy}})
	off.get(recordPath(1)+"/drop", http.StatusForbidden)
	assert.Contains(t, off.get("/", http.StatusOK), "run only if they are retried")
	for _, target := range []string{"/", "/lists/dead", recordPath(1)} {
		body := off.get(target, http.StatusOK)
		assert.NotContains(t, body, `method="post"`, target)
		assert.NotContains(t, body, "/drop", target)
	}
	for target, form := range map[string]url.Values{
		recordPath(1) + "/retry": shown("dead 1"), recordPath(1) + "/drop": shown("dead 1"),
		"/lists/dead/retry": selection("dead 1", 1),
	} {
		request := post(t, target, form)
		request.Body = io.NopCloser(unreadForm{t})
		response, body := off.do(request)
		assert.Equal(t, http.StatusForbidden, response.StatusCode, target)
		assert.Contains(t, body, "Changes are off")
		for _, header := range [][2]string{
			{"Sec-Fetch-Site", "cross-site"}, {"Sec-Fetch-Site", "same-site"},
			{"Origin", "https://x.example"},
		} {
			request := post(t, target, form)
			request.Header.Set(header[0], header[1])
			response, _ := on.do(request)
			assert.Equal(t, http.StatusForbidden, response.StatusCode, "%s %v", target, header)
		}
	}
	assert.Equal(t, durable.Count(2), queue.Snapshot().Store.Retries.Dead)

	request := post(t, recordPath(1)+"/retry", shown("dead 1"))
	request.Header.Set("Origin", proxy)
	response, _ := on.do(request)
	assert.Equal(t, http.StatusSeeOther, response.StatusCode)
	assert.Equal(t, durable.Count(1), queue.Snapshot().Store.Retries.Dead)
}

// busyConfig makes each commit wait for a minute, and it holds the only place meanwhile.
func busyConfig(t *testing.T) func(*durable.Config) {
	t.Helper()
	return func(config *durable.Config) {
		runtime, err := durable.DefaultRuntime(config.Policy)
		require.NoError(t, err)
		runtime.Group.MaxDelay = time.Minute
		runtime.Ordinary.Commands = 1
		config.Runtime = runtime
	}
}

func TestBusyQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, busyConfig(t))
		kill(t, queue, 1, 3, durable.Entry{})
		var changes []statuspage.Change
		page := newClient(t, queue, statuspage.Config{
			AllowChanges: true,
			OnChange: func(_ context.Context, change statuspage.Change) {
				changes = append(changes, change)
			},
		})
		started := time.Now()
		form := selection("dead 1", 1, 2, 3)
		form["record"][0] = durable.ID{Sequence: 9}.String() + " dead 1"
		response, _ := page.do(post(t, "/lists/dead/retry", form))
		require.Len(t, changes, 2, "the last one was not tried")
		assert.Equal(t, durable.NotApplied, changes[0].Decision)
		assert.ErrorIs(t, changes[0].Err, durable.ErrNotFound)
		assert.ErrorIs(t, changes[0].Err, durable.ErrConflict)
		assert.Equal(t, durable.Unknown, changes[1].Decision)
		assert.ErrorIs(t, changes[1].Err, context.DeadlineExceeded)
		assert.Equal(t, limit, time.Since(started))

		for _, target := range []string{recordPath(1), recordPath(1) + "/drop", "/lists/dead"} {
			started = time.Now()
			body := page.get(target, http.StatusServiceUnavailable)
			assert.Contains(t, body, "The queue is too busy")
			assert.Equal(t, limit, time.Since(started))
		}
		body := page.get(response.Header.Get("Location"), http.StatusServiceUnavailable)
		assert.Contains(t, body, "Unknown result.")
		assert.Contains(t, body, `href="`+recordPath(2)+`"`)
		assert.Contains(t, body, "1 record was not tried")
		started = time.Now()
		page.get("/", http.StatusOK)
		assert.Zero(t, time.Since(started))

		time.Sleep(time.Minute)
		response, _ = page.do(post(t, recordPath(3)+"/retry", shown("dead 1")))
		time.Sleep(time.Minute)
		assert.Contains(t, page.get(response.Header.Get("Location"), http.StatusOK), "Unknown result.")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestQueueThatNeedsMaintenance(t *testing.T) {
	t.Parallel()
	queue := open(t, func(config *durable.Config) {
		runtime, err := durable.DefaultRuntime(config.Policy)
		require.NoError(t, err)
		runtime.SQLite.CheckpointTrigger, runtime.SQLite.WALRefusal = 256<<10, 512<<10
		config.Runtime = runtime
	})
	kill(t, queue, 1, 1, durable.Entry{})
	submit(t, queue, 30, 1, durable.Entry{})
	_, err := queue.Cancel(t.Context(), receive(t, queue).ID)
	require.NoError(t, err)
	submit(t, queue, 2, 20, durable.Entry{Payload: make([]byte, 64<<10)})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	response, body := page.do(post(t, recordPath(1)+"/retry", shown("dead 1")))
	assert.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	assert.Contains(t, body, "The queue needs maintenance")
	assert.Contains(t, body, "changes nothing")
	page.get(recordPath(1)+"/drop", http.StatusServiceUnavailable)
	overview := page.get("/", http.StatusOK)
	assert.Contains(t, overview, "Needs maintenance")
	assert.Contains(t, overview, "The application must open the queue again.")
	assert.NotContains(t, overview, "retry or drop them")
	for _, target := range []string{"/lists/dead", recordPath(1)} {
		body := page.get(target, http.StatusOK)
		assert.Contains(t, body, "because the queue needs maintenance")
		assert.NotContains(t, body, `method="post"`)
		assert.NotContains(t, body, "/drop")
	}
	const state = "canceled, ends when the application opens the queue again"
	assert.Contains(t, page.get(recordPath(30), http.StatusOK), state)
	assert.Contains(t, page.get("/lists/held", http.StatusOK), state)
}

func TestRetryOfAScheduledRecord(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	submit(t, queue, 1, 1, durable.Entry{RunAt: time.Now().Add(time.Hour)})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	body := page.get(recordPath(1), http.StatusOK)
	require.Contains(t, linksOf(body), recordPath(1)+"/retry")
	page.change(recordPath(1)+"/retry", shown("scheduled 0"))
	assert.Equal(t, uint64(1), receive(t, queue).ID.Sequence)
}

var fieldPattern = regexp.MustCompile(`name="(listed|scope)" value="([^"]*)"`)

func TestRetryAllOnThisPage(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 60, durable.Entry{Codec: "a"})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	formOf := func(target string) url.Values {
		form := url.Values{}
		for _, field := range fieldPattern.FindAllStringSubmatch(page.get(target, 200), -1) {
			form.Add(field[1], html.UnescapeString(field[2]))
		}
		return form
	}
	form := formOf("/lists/dead")
	form["record"] = form["listed"]
	body := page.change("/lists/dead/retry", form)
	assert.Contains(t, body, "50 records will run again.")
	assert.Equal(t, durable.Count(10), queue.Snapshot().Store.Retries.Dead)
	assert.Contains(t, page.change("/lists/dead/retry", form), "50 records are no longer as")

	form = formOf("/lists/dead")
	form.Del("scope")
	assert.Contains(t, page.change("/lists/dead/retry", form), "No record was selected.")
}

func TestRetrySelectedKeepsAnyKind(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	kinds := []string{"\xff\xfe", "a\nb", "a\r\nb"}
	for sequence, kind := range kinds {
		kill(t, queue, uint64(sequence), 1, durable.Entry{Codec: kind})
	}
	for sequence, kind := range kinds {
		list := "/lists/dead?kind=" + url.QueryEscape(kind)
		var action string
		for _, link := range linksOf(page.get(list, http.StatusOK)) {
			if strings.Contains(link, "/retry") {
				action = link
			}
		}
		response, _ := page.do(post(t, action, selection("dead 1", uint64(sequence))))
		assert.Equal(t, list+"&retried=1", response.Header.Get("Location"), "%q", kind)
	}
}

func TestOutcomesShowOnlyWhereAChangeLeavesThem(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 1, durable.Entry{})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	query := "?retried=1&dropped=1&canceled=1&changed=1&left=1&nothing=1&unknown=" +
		url.QueryEscape(durable.ID{Sequence: 9}.String())
	notice := func(target string, status int) string {
		_, rest, _ := strings.Cut(page.get(target+query, status), `<div class="notice" role="status">`)
		text, _, _ := strings.Cut(rest, "</div>")
		return text
	}
	for target, status := range map[string]int{
		"/": 200, "/lists/ready": 200, "/lists/none": 404, recordPath(1) + "/drop": 200,
		"/records/x/1": 404, "/lookup": 400,
	} {
		assert.Empty(t, notice(target, status), target)
	}
	record := notice(recordPath(1), http.StatusOK)
	assert.Contains(t, record, "will run again")
	assert.Contains(t, record, "no longer as")
	for _, text := range []string{"dropped", "canceled", "not tried", "selected", "Unknown"} {
		assert.NotContains(t, record, text)
	}
	list := notice("/lists/dead", http.StatusOK)
	assert.Contains(t, list, "not tried")
	assert.Contains(t, list, "Unknown")
	assert.NotContains(t, list, "dropped")
	assert.NotContains(t, list, "canceled")
}

func TestStoppedDelivery(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	queue.StopDelivery()
	body := newClient(t, queue, statuspage.Config{}).get("/", http.StatusOK)
	assert.Contains(t, body, `<section class="state alert">`)
	assert.Contains(t, body, `<p class="big">Delivery has stopped</p>`)
	assert.Contains(t, body, "No more records start")
}

// smallPages makes the queue return one record in each page.
func smallPages(t *testing.T) func(*durable.Config) {
	t.Helper()
	return func(config *durable.Config) {
		config.Policy.MaxPayload, config.Policy.MaxCodec = 1, 128<<10
		runtime, err := durable.DefaultRuntime(config.Policy)
		require.NoError(t, err)
		runtime.Batches.SubmitItems, runtime.Ordinary.Retained = 1, 1<<20
		config.Runtime = runtime
	}
}

func TestSmallPagesOfAList(t *testing.T) {
	t.Parallel()
	queue := open(t, smallPages(t))
	for sequence := range uint64(66) {
		submit(t, queue, sequence, 1, durable.Entry{Codec: fmt.Sprint(sequence % 2)})
	}
	page := newClient(t, queue, statuspage.Config{})
	target := "/lists/ready?kind=1"
	for _, want := range []int{32, 1} {
		body := page.get(target, http.StatusOK)
		assert.Equal(t, want, strings.Count(body, `class="id"`))
		links := linksOf(body)
		target = links[len(links)-1]
		assert.Equal(t, want == 32, strings.Contains(body, "Not all records were searched yet."))
	}
}

func TestOneRequestAtATimeAsksTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, busyConfig(t))
		kill(t, queue, 1, 1, durable.Entry{})
		page := newClient(t, queue, statuspage.Config{AllowChanges: true})
		submitted := make(chan error, 1)
		go func() {
			_, err := queue.SubmitBatch(t.Context(), []durable.Entry{{ID: durable.ID{Sequence: 2}}})
			submitted <- err
		}()
		synctest.Wait()

		started := time.Now()
		var requests sync.WaitGroup
		for range 5 {
			requests.Go(func() {
				response, body := page.do(httptest.NewRequest("GET", "/lists/dead", nil))
				assert.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				assert.Contains(t, body, "The queue is too busy")
			})
			requests.Go(func() {
				response, body := page.do(post(t, recordPath(1)+"/retry", shown("dead 1")))
				assert.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				assert.Contains(t, body, "Nothing was changed.")
			})
		}
		synctest.Wait()
		assert.Equal(t, uint64(1), queue.Snapshot().Ordinary.Waiters)
		page.get("/", http.StatusOK)
		page.get("/lists/none", http.StatusNotFound)
		page.get("/records/x/1", http.StatusNotFound)
		page.get("/lists/dead?kind="+strings.Repeat("k", 65), http.StatusBadRequest)
		assert.Zero(t, time.Since(started))
		requests.Wait()
		// One of the others can still get the turn at the last moment.
		assert.LessOrEqual(t, time.Since(started), 2*limit)
		require.NoError(t, <-submitted)
		page.get("/lists/dead", http.StatusOK)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestClientsThatHangUpLeaveOneCommand(t *testing.T) {
	// The clock of the bubble stands still while SQLite waits for the lock, so no time limit ends.
	synctest.Test(t, func(t *testing.T) {
		directory := filepath.Join(t.TempDir(), "queue")
		queue := openIn(t, directory, func(config *durable.Config) {
			smallPages(t)(config)
			config.Runtime.SQLite.BusyTimeout = 10 * time.Minute
		})
		submit(t, queue, 1, 1, durable.Entry{})
		token := receive(t, queue).Token
		submit(t, queue, 2, 1, durable.Entry{})
		submit(t, queue, 3, 1, durable.Entry{})
		db, err := sql.Open("sqlite3", filepath.Join(directory, "queue.sqlite3"))
		require.NoError(t, err)
		lock, err := db.Conn(t.Context())
		require.NoError(t, err)
		_, err = lock.ExecContext(t.Context(), "BEGIN IMMEDIATE")
		require.NoError(t, err)
		acknowledged := make(chan error, 1)
		go func() {
			_, err := queue.AckBatch(t.Context(), []durable.Token{token})
			acknowledged <- err
		}()
		for queue.Snapshot().CurrentGroup.Commands == 0 {
			runtime.Gosched()
		}

		page := newClient(t, queue, statuspage.Config{})
		commands := func() durable.Count { return queue.Snapshot().Ordinary.Commands }
		var clients sync.WaitGroup
		for range 10 {
			before := commands()
			ctx, hangUp := context.WithCancel(t.Context())
			request := httptest.NewRequestWithContext(ctx, "GET", "/lists/ready", nil)
			clients.Go(func() {
				response, _ := page.do(request)
				// The list has two pages, but nobody waits for the second one.
				assert.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
			})
			// Only the first client can add a command, and the others get the time to do so.
			for turn := 0; commands() == before && (before == 0 || turn < 10_000); turn++ {
				runtime.Gosched()
			}
			hangUp()
		}
		assert.Equal(t, durable.Count(1), commands())

		_, err = lock.ExecContext(t.Context(), "ROLLBACK")
		require.NoError(t, err)
		require.NoError(t, errors.Join(lock.Close(), db.Close()))
		clients.Wait()
		require.NoError(t, <-acknowledged)
		assert.Zero(t, commands())
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestStalledQueueGetsOneCommandInEachLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, busyConfig(t))
		page := newClient(t, queue, statuspage.Config{})
		submitted := make(chan error, 1)
		go func() {
			_, err := queue.SubmitBatch(t.Context(), []durable.Entry{{}})
			submitted <- err
		}()
		synctest.Wait()

		var asked atomic.Int32
		var requests sync.WaitGroup
		started := time.Now()
		for range 90 {
			requests.Go(func() {
				arrived := time.Now()
				page.do(httptest.NewRequest("GET", "/lists/dead", nil))
				// Without a turn, a request ends after the limit. With one, it also waits for the queue.
				if arrived.Equal(started) || time.Since(arrived) > limit {
					asked.Add(1)
				}
			})
			time.Sleep(100 * time.Millisecond)
		}
		requests.Wait()
		assert.Greater(t, asked.Load(), int32(1))
		assert.LessOrEqual(t, asked.Load(), int32(time.Since(started)/limit))
		require.NoError(t, <-submitted)
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestHangingUpDoesNotCutChangesShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, func(config *durable.Config) {
			busyConfig(t)(config)
			config.Runtime.Group.MaxDelay = 500 * time.Millisecond
		})
		kill(t, queue, 1, 3, durable.Entry{})
		var changes []statuspage.Change
		page := newClient(t, queue, statuspage.Config{
			AllowChanges: true,
			OnChange: func(ctx context.Context, change statuspage.Change) {
				assert.NoError(t, ctx.Err())
				changes = append(changes, change)
			},
		})
		ctx, hangUp := context.WithCancel(t.Context())
		location := make(chan string, 1)
		go func() {
			request := post(t, "/lists/dead/retry", selection("dead 1", 1, 2, 3)).WithContext(ctx)
			response, _ := page.do(request)
			location <- response.Header.Get("Location")
		}()
		synctest.Wait()
		hangUp()
		assert.Equal(t, "/lists/dead?retried=3", <-location)
		for index, change := range changes {
			assert.Equal(t, statuspage.Change{
				Action:   statuspage.ActionRetry,
				ID:       durable.ID{Sequence: uint64(index + 1)},
				Decision: durable.Applied,
			}, change)
		}
		assert.Len(t, changes, 3)
		assert.Zero(t, queue.Snapshot().Outcomes.UnknownResponses)
		require.NoError(t, queue.Close(t.Context()))
	})
}

// slowForm is a client that needs longer for its form than the queue may take.
type slowForm struct{ io.Reader }

func (s slowForm) Read(buffer []byte) (int, error) {
	time.Sleep(6 * time.Second)
	return s.Reader.Read(buffer)
}

func TestSlowClientsAndFormatsTakeNoTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue := open(t, nil)
		kill(t, queue, 1, 1, durable.Entry{})
		page := newClient(t, queue, statuspage.Config{
			AllowChanges: true,
			FormatPayload: func(context.Context, durable.Payload) string {
				time.Sleep(time.Minute)
				return "formatted"
			},
		})
		formatted := make(chan string, 1)
		go func() {
			_, body := page.do(httptest.NewRequest("GET", recordPath(1), nil))
			formatted <- body
		}()
		synctest.Wait()

		request := post(t, recordPath(1)+"/retry", shown("dead 1"))
		request.Body = io.NopCloser(slowForm{request.Body})
		response, _ := page.do(request)
		assert.Equal(t, recordPath(1)+"?retried=1", response.Header.Get("Location"))
		assert.Contains(t, <-formatted, "formatted")
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestRecordsWithALimit(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	queue := openIn(t, directory, func(config *durable.Config) {
		config.Limits = []durable.Limit{{Name: "api<", MaxRunning: 1}}
	})
	submit(t, queue, 1, 2, durable.Entry{LimitName: "api<"})
	receive(t, queue)
	page := newClient(t, queue, statuspage.Config{})
	body := page.get(recordPath(2), http.StatusOK)
	assert.Contains(t, body, "The record of the limit that has been held the longest")
	assert.Contains(t, linksOf(body), recordPath(1))
	assert.Contains(t, body, "<dt>Limit</dt><dd><bdi>api&lt;</bdi></dd>")
	assert.NotContains(t, page.get(recordPath(1), http.StatusOK), "held the longest")
	overview := page.get("/", http.StatusOK)
	assert.Contains(t, overview, "and neither do those with a limit")
	assert.NotContains(t, overview, "not configured")
	numbers := `<td role="cell" data-label="Ready" class="number">%s</td>` +
		`<td role="cell" data-label="Held" class="number">%s</td>`
	assert.Contains(t, overview, fmt.Sprintf(numbers, "1", "1 of 1"))
	require.NoError(t, queue.Close(t.Context()))
	assert.Contains(t, page.get("/", http.StatusOK), fmt.Sprintf(numbers, "2", "0 of 1"))

	queue = openIn(t, directory, nil)
	overview = newClient(t, queue, statuspage.Config{}).get("/", http.StatusOK)
	assert.Contains(t, overview, "<bdi>api&lt;</bdi> <strong>not configured")
}

func TestStoppedQueue(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 1, durable.Entry{})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	// An ended context as the cause must not look like a busy queue.
	queue.Abort(fmt.Errorf("%s: %w", hostile, context.DeadlineExceeded))
	assert.Error(t, queue.Wait())

	body := page.get("/", http.StatusOK)
	assert.Contains(t, body, `<p class="big">Stopped</p>`)
	assert.Contains(t, body, "Cause: <bdi>&#34;&#39;&gt;&lt;script&gt;")
	assert.Contains(t, body, "This session accepts no more records.")
	assert.Contains(t, body, `<span>Dead</span><strong>1<`)
	for _, target := range []string{recordPath(1), recordPath(1) + "/drop", "/lists/dead"} {
		assert.Contains(t, page.get(target, http.StatusServiceUnavailable), "The queue has stopped")
	}
	body = page.get(recordPath(1)+"?dropped=1", http.StatusServiceUnavailable)
	assert.Contains(t, body, "The queue confirmed the drop, but this page cannot show the record.")
	response, body := page.do(post(t, recordPath(1)+"/retry", shown("dead 1")))
	assert.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	assert.Contains(t, body, "The queue has stopped")
	assert.Contains(t, body, "Nothing was changed.")
}

func TestDeadRecordThatLeftItsKey(t *testing.T) {
	t.Parallel()
	queue := open(t, nil)
	kill(t, queue, 1, 1, durable.Entry{SerialKey: "a", LeaveKeyWhenDead: true})
	kill(t, queue, 3, 1, durable.Entry{SerialKey: "alone"})
	kill(t, queue, 4, 1, durable.Entry{SerialKey: "b", LeaveKeyWhenDead: true})
	kill(t, queue, 6, 1, durable.Entry{})
	submit(t, queue, 2, 1, durable.Entry{SerialKey: "a"})
	submit(t, queue, 5, 1, durable.Entry{SerialKey: "b"})
	page := newClient(t, queue, statuspage.Config{AllowChanges: true})
	list := page.get("/lists/dead", http.StatusOK)
	assert.Equal(t, 1, strings.Count(list, "stops its serial key"))
	assert.NotContains(t, list, "ready at once")
	assert.Contains(t, page.get(recordPath(3), http.StatusOK), "It stops its serial key.")
	assert.Contains(t, page.get("/", http.StatusOK), "Stopped keys: 1")
	const left = "It has left its serial key"
	assert.Contains(t, page.get(recordPath(1), http.StatusOK), left)
	assert.NotContains(t, page.get(recordPath(2), http.StatusOK), "serial key")
	bodies := []string{
		page.change(recordPath(1)+"/retry", shown("dead 1")),
		page.change("/lists/dead/retry", selection("dead 1", 4)),
	}
	for index, sequence := range []uint64{1, 4} {
		assert.Contains(t, bodies[index], "1 record will run again.")
		body := page.get(recordPath(sequence), http.StatusOK)
		assert.Contains(t, body, "Blocked by")
		assert.NotContains(t, body, left)
	}
}
