package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	args := []string{
		"shop", "-directory", directory, "-address", "127.0.0.1:0", "-password", testPassword,
	}
	go func() {
		err := run(ctx, args, writer, io.Discard)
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
	if strings.HasPrefix(path, "/queue/") {
		request.SetBasicAuth("operator", testPassword)
	}
	client := &http.Client{Timeout: time.Minute}
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	require.NoError(v.t, err)
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	require.NoError(v.t, err)
	require.Equal(v.t, status, response.StatusCode, "%s", body)
	return string(body)
}

func (v visitor) order(number, customer, card string) {
	v.t.Helper()
	form := url.Values{
		"number": {number}, "customer": {customer}, "card": {card}, "item": {"mug"},
	}
	v.request(http.MethodPost, "/orders", form, http.StatusOK)
}

var (
	rowPattern   = regexp.MustCompile(`<tr>(<td.*)</tr>`)
	tagPattern   = regexp.MustCompile(`(<[^>]*>)+`)
	callsPattern = regexp.MustCompile(`Calls since the start</span><strong>(\d+)<`)
	mostPattern  = regexp.MustCompile(`Calls at the same time.*at most (\d+) so far`)
)

// rows returns the customer, the payment, the charges, and the receipt of each order by its number.
func (v visitor) rows() map[string]string {
	v.t.Helper()
	rows := map[string]string{}
	for _, match := range rowPattern.FindAllStringSubmatch(v.request("GET", "/", nil, 200), -1) {
		cells := strings.Split(tagPattern.ReplaceAllString(match[1], "|"), "|")
		require.Len(v.t, cells, 9, "%q", cells)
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
	directory := filepath.Join(t.TempDir(), "shop")
	shop := openShop(t, directory)
	shop.order("refused", "mallory", refusedCard)
	want := map[string]string{"refused": "mallory refused no –", "blocked": "mallory open no –"}
	for index := range 12 {
		number, customer := fmt.Sprintf("order-%d", index), fmt.Sprintf("customer-%d", index)
		shop.order(number, customer, "card_good")
		want[number] = customer + " paid 1× sent"
	}
	shop.order("blocked", "mallory", "card_good")
	shop.order("order-3", "customer-3", "card_good") // The visitor clicked twice.
	shop.waitFor(func(rows map[string]string) bool {
		return strings.Contains(fmt.Sprint(rows), "paid 1× sent")
	})
	shop.checkCalls()
	shop.stop()

	shop = openShop(t, directory)
	shop.waitFor(func(rows map[string]string) bool {
		return strings.Count(fmt.Sprint(rows), "sent") == 12 && rows["refused"] == want["refused"]
	})
	shop.order("order-3", "customer-3", "card_good") // Also after a restart, this is the same order.
	assert.Equal(t, want, shop.rows())
	require.Eventually(t, func() bool {
		page := shop.request("GET", "/", nil, 200)
		return strings.Contains(page, "€144.00</strong><span class=\"quiet\">from 12 paid orders")
	}, time.Minute, 20*time.Millisecond)

	response, err := http.Get(shop.address + "/queue/")
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	assert.Equal(t, http.StatusUnauthorized, response.StatusCode)
	job := func(number string) string {
		link := regexp.MustCompile("<code>" + number + `</code>.*?href="(/queue/records/[^"]+)"`)
		match := link.FindStringSubmatch(shop.request("GET", "/", nil, 200))
		require.NotNil(t, match, number)
		return match[1]
	}
	assert.Contains(t, shop.request("GET", job("order-3"), nil, 200), "Finished.")
	refused := job("refused")
	assert.Contains(t, shop.request("GET", "/queue/lists/dead", nil, 200), refused)
	record := shop.request("GET", refused, nil, 200)
	assert.Contains(t, record, "the card was refused")
	assert.Contains(t, record, "<dt>Limit</dt><dd><bdi>"+paymentLimit)

	// The operator drops the refused job, and the next order of its customer goes on.
	shop.request("POST", refused+"/drop", url.Values{"shown": {"dead 1"}}, 200)
	shop.waitFor(func(rows map[string]string) bool {
		return rows["blocked"] == "mallory paid 1× sent"
	})
	shop.checkCalls()
	shop.stop()
}
