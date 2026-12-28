package main

import (
	"bufio"
	"context"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
)

const testPassword = "correct horse"

// visitor uses one run of the program through its pages.
type visitor struct {
	t       *testing.T
	address string
	started time.Time
	stop    func()
}

func openShop(t *testing.T, directory string) visitor {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	reader, writer := io.Pipe()
	finished := make(chan error, 1)
	started := time.Now()
	args := []string{"shop", "-directory", directory, "-address", "127.0.0.1:0"}
	getenv := func(name string) string {
		return map[string]string{"SHOP_PASSWORD": testPassword}[name]
	}
	go func() {
		err := run(ctx, args, getenv, writer, io.Discard)
		// This ends the read below if the program fails early.
		_ = writer.Close()
		finished <- err
	}()
	line, _ := bufio.NewReader(reader).ReadString('\n')
	go func() { _, _ = io.Copy(io.Discard, reader) }()
	address := strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(line, "shop:")), "/")
	stop := func() {
		cancel()
		require.NoError(t, <-finished)
	}
	require.NotEmpty(t, address)
	return visitor{t: t, address: address, started: started, stop: stop}
}

func (v visitor) request(method, path string, form url.Values, status int) string {
	v.t.Helper()
	request, err := http.NewRequestWithContext(
		v.t.Context(), method, v.address+path, strings.NewReader(form.Encode()),
	)
	require.NoError(v.t, err)
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if strings.HasPrefix(path, "/queue/") || path == "/metrics" {
		request.SetBasicAuth("operator", testPassword)
	}
	// The default transport would share its connections with the tests that run in parallel.
	transport := &http.Transport{DisableKeepAlives: true}
	client := &http.Client{Timeout: time.Minute, Transport: transport}
	response, err := client.Do(request)
	require.NoError(v.t, err)
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	require.NoError(v.t, err)
	require.Equal(v.t, status, response.StatusCode, "%s", body)
	return string(body)
}

// order returns the page that answers it. After a success, that is the shop with the order.
func (v visitor) order(number, customer, card string, status int) string {
	v.t.Helper()
	form := url.Values{
		"number": {number}, "customer": {customer}, "card": {card}, "item": {"mug"},
	}
	return v.request(http.MethodPost, "/orders", form, status)
}

var (
	rowPattern   = regexp.MustCompile(`<tr>(<td><code>.*)</tr>`)
	tagPattern   = regexp.MustCompile(`(<[^>]*>)+`)
	callsPattern = regexp.MustCompile(`Calls since the start</span><strong>(\d+)<`)
	mostPattern  = regexp.MustCompile(`Calls at the same time.*at most (\d+) so far`)
)

// rows returns the customer, payment, charges, and receipt of each order by its number.
func (v visitor) rows() map[string]string {
	v.t.Helper()
	rows := map[string]string{}
	for _, match := range rowPattern.FindAllStringSubmatch(v.request("GET", "/", nil, 200), -1) {
		cells := strings.Split(tagPattern.ReplaceAllString(match[1], "|"), "|")
		require.Len(v.t, cells, 8, "%q", cells)
		require.NotContains(v.t, rows, cells[1], "an order is there twice")
		rows[cells[1]] = strings.Join([]string{cells[2], cells[4], cells[5], cells[6]}, " ")
	}
	return rows
}

func (v visitor) waitFor(condition func(rows map[string]string) bool) {
	v.t.Helper()
	var rows map[string]string
	require.Eventually(v.t, func() bool {
		rows = v.rows()
		return condition(rows)
	}, 2*time.Minute, 20*time.Millisecond, "%v", &rows)
}

// checkCalls holds however slow the machine is, because it uses the whole time of the run.
func (v visitor) checkCalls() {
	v.t.Helper()
	page := v.request("GET", "/", nil, 200)
	number := func(pattern *regexp.Regexp) float64 {
		match := pattern.FindStringSubmatch(page)
		require.NotNil(v.t, match, "%v", pattern)
		value, err := strconv.ParseFloat(match[1], 64)
		require.NoError(v.t, err)
		return value
	}
	const burst = 2
	assert.LessOrEqual(
		v.t, number(callsPattern), burst+startsPerSecond*time.Since(v.started).Seconds(),
	)
	assert.LessOrEqual(v.t, number(mostPattern), float64(maxRunning))
}

func TestShop(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "shop?")
	shop := openShop(t, directory)
	refused, later, repeated := newOrderNumber(), newOrderNumber(), newOrderNumber()
	shop.order(refused, "mallory", refusedCard, http.StatusOK)
	want := map[string]string{
		refused: "mallory refused no –", later: "mallory paid 1× sent",
		repeated: "ada paid 1× sent",
	}
	for index := range 11 {
		number, customer := newOrderNumber(), fmt.Sprintf("customer-%d", index)
		assert.Contains(t, shop.order(number, customer, goodCard, http.StatusOK), number)
		want[number] = customer + " paid 1× sent"
	}
	shop.order(later, "mallory", goodCard, http.StatusOK)
	shop.order(repeated, "ada", goodCard, http.StatusOK)
	shop.order(repeated, "ada", goodCard, http.StatusOK) // The visitor clicked twice.
	shop.order(repeated, "ada", refusedCard, http.StatusConflict)
	shop.waitFor(func(rows map[string]string) bool {
		return strings.Contains(fmt.Sprint(rows), "paid 1× sent")
	})
	shop.checkCalls()
	shop.stop()

	shop = openShop(t, directory)
	shop.order(repeated, "ada", goodCard, http.StatusOK) // Also after a restart, it is the same.
	shop.waitFor(func(rows map[string]string) bool { return maps.Equal(rows, want) })
	require.Eventually(t, func() bool {
		page := shop.request("GET", "/", nil, 200)
		return strings.Contains(page, "€156.00</strong><span class=\"quiet\">from 13 paid orders")
	}, time.Minute, 20*time.Millisecond)
	info, err := os.Stat(filepath.Join(directory, "shop.sqlite3"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode())
	assert.Positive(t, info.Size(), "the data is in another file")

	reported := regexp.MustCompile(`kind="rebuild_report",outcome="acknowledged"} [1-9]`)
	require.Eventually(t, func() bool {
		return reported.MatchString(shop.request("GET", "/metrics", nil, 200))
	}, time.Minute, 20*time.Millisecond, "each start makes a report")
	assert.Contains(t, shop.request("GET", shop.job(repeated), nil, 200), "Finished.")
	assert.Contains(t, shop.request("GET", shop.job(refused), nil, 200), "Finished.")
	shop.checkCalls()
	shop.stop()
}

func (v visitor) job(number string) string {
	v.t.Helper()
	link := regexp.MustCompile("<code>" + number + `</code>.*?href="(/queue/records/[^"]+)"`)
	match := link.FindStringSubmatch(v.request("GET", "/", nil, 200))
	require.NotNil(v.t, match, number)
	return match[1]
}

// change runs statements in the database of the shop, as a repair by hand would.
func change(t *testing.T, directory, statements string, arguments ...any) {
	t.Helper()
	database, err := openDatabase(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, database.Close()) }()
	_, err = database.Exec("BEGIN IMMEDIATE;"+statements+";COMMIT", arguments...)
	require.NoError(t, err)
}

func TestShopWithFailedCharges(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "shop")
	shop := openShop(t, directory)
	change(t, directory, `CREATE TRIGGER broken BEFORE UPDATE ON orders
 BEGIN SELECT RAISE(ABORT,'broken'); END`)
	paid, late, missed := newOrderNumber(), newOrderNumber(), newOrderNumber()
	dropped := newOrderNumber()
	shop.order(paid, "ada", goodCard, http.StatusOK)
	shop.order(late, "alan", goodCard, http.StatusOK)
	shop.order(missed, "barbara", goodCard, http.StatusOK)
	paidJob, missedJob := shop.job(paid), shop.job(missed)
	for _, job := range []string{paidJob, shop.job(late), missedJob} {
		shop.waitForPage(job, "broken")
	}

	// One order was paid before its job could finish, and the keys of the other two have expired. The
	// shop learns that the last one is dead and then dropped, but cannot store it.
	change(t, directory, `DROP TRIGGER broken; UPDATE orders SET status='paid' WHERE number=?;
 UPDATE orders SET first_charge=1 WHERE number<>?;
 CREATE TRIGGER unflagged BEFORE UPDATE ON orders
 WHEN NEW.status='needs attention' AND NEW.customer='barbara'
 BEGIN SELECT RAISE(ABORT,'unflagged'); END`, paid, paid)
	shop.waitForPage(paidJob, "Finished.")
	shop.waitForPage("/queue/lists/dead", missedJob)
	shop.drop(missedJob)

	// This card is charged, but the shop cannot store that, and an operator drops the job.
	change(t, directory, `CREATE TRIGGER unpaid BEFORE UPDATE ON orders WHEN NEW.status='paid'
 BEGIN SELECT RAISE(ABORT,'unpaid'); END`)
	shop.order(dropped, "grace", goodCard, http.StatusOK)
	droppedJob := shop.job(dropped)
	shop.waitForPage(droppedJob, "unpaid")
	shop.drop(droppedJob)
	want := map[string]string{
		dropped: "grace needs attention 1× –",
		paid:    "ada paid no –", late: "alan needs attention no –", missed: "barbara open no –",
	}
	shop.waitFor(func(rows map[string]string) bool { return maps.Equal(rows, want) })
	shop.stop()

	// As after a crash, the shop also did not learn that the queue has the jobs.
	change(t, directory, "DROP TRIGGER unflagged; UPDATE outbox SET settled_at=NULL")
	shop = openShop(t, directory)
	assert.Equal(t, "barbara needs attention no –", shop.rows()[missed])
	shop.stop()
}

// drop tries again while the job runs, because only a waiting one can be dropped.
func (v visitor) drop(job string) {
	v.t.Helper()
	shown := regexp.MustCompile(`name="shown" value="(.*?)"`)
	require.Eventually(v.t, func() bool {
		match := shown.FindStringSubmatch(v.request("GET", job+"/drop", nil, 200))
		if match == nil {
			return false
		}
		page := v.request("POST", job+"/drop", url.Values{"shown": match[1:]}, 200)
		return strings.Contains(page, "Dropped")
	}, time.Minute, 20*time.Millisecond, job)
}

func (v visitor) waitForPage(path, text string) {
	v.t.Helper()
	require.Eventually(v.t, func() bool {
		return strings.Contains(v.request("GET", path, nil, 200), text)
	}, time.Minute, 20*time.Millisecond, "%s: %s", path, text)
}

func TestShopTakesAnOrderAgainAfterAnError(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "shop")
	shop := openShop(t, directory)
	defer shop.stop()
	change(t, directory, `CREATE TRIGGER broken BEFORE INSERT ON orders
 BEGIN SELECT RAISE(ABORT,'broken'); END`)
	number := newOrderNumber()
	page := shop.order(number, `"ada"`, goodCard, http.StatusServiceUnavailable)
	form := url.Values{}
	hidden := regexp.MustCompile(`<input type="hidden" name="(.*?)" value="(.*?)">`)
	for _, match := range hidden.FindAllStringSubmatch(page, -1) {
		form.Set(match[1], html.UnescapeString(match[2]))
	}
	change(t, directory, "DROP TRIGGER broken")
	assert.Contains(t, shop.request("POST", "/orders", form, http.StatusOK), number)
	shop.order(number, `"ada"`, goodCard, http.StatusOK) // It is the same order.
}

func TestShopWithAFullQueue(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "shop")
	require.NoError(t, os.Mkdir(directory, 0o700))
	queue, err := durable.Open(t.Context(), filepath.Join(directory, "queue"), durable.Config{
		Policy: durable.Policy{MaxPendingItems: 2},
	})
	require.NoError(t, err)
	require.NoError(t, queue.Close(t.Context()))
	shop := openShop(t, directory)
	defer shop.stop()
	want := map[string]string{}
	for range 5 {
		number := newOrderNumber()
		assert.Contains(t, shop.order(number, "ada", goodCard, http.StatusOK), number)
		want[number] = "ada paid 1× sent"
	}
	shop.waitFor(func(rows map[string]string) bool { return maps.Equal(rows, want) })
}

func TestShopRefusesBadRequests(t *testing.T) {
	t.Parallel()
	shop := openShop(t, filepath.Join(t.TempDir(), "shop"))
	defer shop.stop()
	shop.order("A/reminder", "ada", goodCard, http.StatusBadRequest)
	shop.order(newOrderNumber(), "\xff", goodCard, http.StatusBadRequest)
	shop.order(newOrderNumber(), " ", goodCard, http.StatusBadRequest)
	shop.order(newOrderNumber(), "ada", "\xff", http.StatusBadRequest)
	shop.order(newOrderNumber(), strings.Repeat("é", 41), goodCard, http.StatusBadRequest)
	shop.order(newOrderNumber(), strings.Repeat("a", 5000), goodCard, 413)
	for _, test := range []struct {
		method, path, site string
		status             int
	}{
		{"POST", "/orders", "cross-site", http.StatusForbidden},
		{"GET", "/queue/", "same-origin", http.StatusUnauthorized},
		{"GET", "/metrics", "same-origin", http.StatusUnauthorized},
	} {
		request, err := http.NewRequest(test.method, shop.address+test.path, nil)
		require.NoError(t, err)
		request.Header.Set("Sec-Fetch-Site", test.site)
		request.SetBasicAuth("other", testPassword)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		assert.Equal(t, test.status, response.StatusCode)
	}
}
