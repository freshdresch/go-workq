package metrics_test

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/metrics"
	"github.com/freshdresch/go-workq/durable/worker"
)

var (
	commentPattern = regexp.MustCompile(
		`^# HELP (\w+) [^\\]+\n# TYPE (\w+) (gauge|counter|summary|histogram)$`)
	samplePattern = regexp.MustCompile(
		`^([a-z][a-z0-9_]*)(\{[a-z]+="(?:[^"\\]|\\[\\"n])*"(?:,[a-z]+="(?:[^"\\]|\\[\\"n])*")*\}) (\S+)$`)
	labelPattern = regexp.MustCompile(`([a-z]+)="((?:[^"\\]|\\[\\"n])*)"`)
)

// samples has the value of each series, whose key is its text on the page.
type samples map[string]float64

// scrape checks the page against the grammar of the format.
func scrape(t *testing.T, sources ...metrics.Source) samples {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	request.Header.Set("Accept", "application/openmetrics-text;version=1.0.0")
	recorder := httptest.NewRecorder()
	metrics.NewHandler(sources...).ServeHTTP(recorder, request)
	assert.Equal(t, "text/plain; version=0.0.4; charset=utf-8",
		recorder.Header().Get("Content-Type"))
	page := recorder.Body.String()
	require.True(t, strings.HasSuffix(page, "\n"))

	found := samples{}
	seen := map[string]bool{}
	for _, family := range strings.Split(strings.TrimSuffix(page, "\n"), "# HELP ")[1:] {
		lines := strings.Split("# HELP "+strings.TrimSuffix(family, "\n"), "\n")
		comment := commentPattern.FindStringSubmatch(strings.Join(lines[:2], "\n"))
		require.NotNil(t, comment, "%q", lines[:2])
		name := comment[1]
		require.Equal(t, name, comment[2])
		require.False(t, seen[name], "%s has two groups", name)
		seen[name] = true
		require.NotEmpty(t, lines[2:], name)
		for _, line := range lines[2:] {
			sample := samplePattern.FindStringSubmatch(line)
			require.NotNil(t, sample, "%q", line)
			suffix := strings.TrimPrefix(sample[1], name)
			composed := comment[3] == "summary" || comment[3] == "histogram"
			require.Equal(t, composed, slices.Contains([]string{"_bucket", "_sum", "_count"}, suffix))
			value, err := strconv.ParseFloat(sample[3], 64)
			require.NoError(t, err)
			series := sample[1] + sample[2]
			require.NotContains(t, found, series)
			found[series] = value
		}
	}
	return found
}

// of returns the samples of one metric without the label queue.
func (s samples) of(name string) samples {
	found := samples{}
	for series, value := range s {
		labels, ok := strings.CutPrefix(series, name+`{queue="shop"`)
		if ok {
			found[strings.Trim(labels, ",}")] = value
		}
	}
	return found
}

func (s samples) names() []string {
	names := map[string]bool{}
	for series := range s {
		name, _, _ := strings.Cut(series, "{")
		names[name] = true
	}
	return slices.Sorted(maps.Keys(names))
}

func open(t *testing.T, directory string, config durable.Config) *durable.Queue {
	t.Helper()
	config.Durability = durable.ProcessCrash
	queue, err := durable.Open(t.Context(), directory, config)
	require.NoError(t, err)
	// Some tests stop the queue with an error, which Close repeats.
	t.Cleanup(func() { _ = queue.Close(context.Background()) })
	return queue
}

func submit(t *testing.T, queue *durable.Queue, entries ...durable.Entry) {
	t.Helper()
	_, err := queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
}

func entry(sequence uint64) durable.Entry {
	return durable.Entry{ID: durable.ID{Sequence: sequence}, Payload: []byte("1234")}
}

func receive(t *testing.T, queue *durable.Queue) durable.Token {
	t.Helper()
	deliveries, err := queue.Receive(t.Context(), 1)
	require.NoError(t, err)
	return deliveries[0].Token
}

func fail(t *testing.T, queue *durable.Queue, final bool) {
	t.Helper()
	_, err := queue.Fail(t.Context(), durable.FailRequest{
		Token: receive(t, queue), Err: errors.New("refused"), Final: final,
	})
	require.NoError(t, err)
}

func ack(t *testing.T, queue *durable.Queue, token durable.Token) {
	t.Helper()
	_, err := queue.AckBatch(t.Context(), []durable.Token{token})
	require.NoError(t, err)
}

func shop(queue *durable.Queue) metrics.Source {
	return metrics.Source{Name: "shop", Queue: queue}
}

func seconds(at time.Time) float64 { return float64(at.UnixMicro()) / 1e6 }

// afterClose are the metrics of a closed queue.
var afterClose = []string{
	"workq_admission_stopped", "workq_checkpoint_failures_total",
	"workq_commit_duration_seconds_count", "workq_commit_duration_seconds_sum",
	"workq_delivery_stopped", "workq_entries_skipped_total", "workq_failed_attempts_total",
	"workq_records_accepted_total", "workq_records_acknowledged_total",
	"workq_records_canceled_total", "workq_records_dead_total", "workq_records_dropped_total",
	"workq_records_expired_total", "workq_retention_paused",
	"workq_session_start_timestamp_seconds", "workq_session_state", "workq_unknown_responses_total",
}

func TestMetricsOfABusyQueue(t *testing.T) {
	t.Parallel()
	config := durable.Config{
		Policy: durable.Policy{
			MaxPendingItems: 100, MaxPendingPayload: 4 << 20, MaxReceipts: 200, MaxProducers: 5,
		},
		Limits: []durable.Limit{
			{Name: "api", MaxRunning: 1}, {Name: "mail", Starts: 1, Per: time.Hour},
		},
	}
	directory := filepath.Join(t.TempDir(), "queue")
	queue := open(t, directory, config)
	stops, blocked, scheduled := entry(1), entry(2), entry(4)
	stops.SerialKey, blocked.SerialKey = "a", "a"
	scheduled.RunAt = time.Now().Add(time.Hour)
	submit(t, queue, stops, blocked)
	fail(t, queue, true)
	submit(t, queue, entry(3), scheduled)
	fail(t, queue, false)
	submit(t, queue, entry(5))
	ack(t, queue, receive(t, queue))
	limited, second := entry(6), entry(7)
	limited.LimitName, second.LimitName = "api", "api"
	submit(t, queue, limited, second)
	receive(t, queue)
	dropped, waiting, equal, urgent := entry(8), entry(9), entry(10), entry(11)
	waiting.SkipIfWaiting, equal.SkipIfWaiting = true, true
	urgent.Priority = durable.PriorityHigh
	submit(t, queue, dropped)
	_, err := queue.Drop(t.Context(), dropped.ID)
	require.NoError(t, err)
	submit(t, queue, waiting, equal, urgent)

	require.Eventually(t, func() bool {
		return !queue.Limits()[0].BacklogSince.IsZero() && queue.Snapshot().Delivery.Loaded == 2
	}, time.Minute, time.Millisecond)
	snapshot, limits := queue.Snapshot(), queue.Limits()
	page := scrape(t, shop(queue))
	for name, want := range map[string]samples{
		"workq_records": {
			`state="ready"`: 3, `state="held"`: 1, `state="scheduled"`: 1, `state="retrying"`: 1,
			`state="blocked"`: 1, `state="dead"`: 1,
		},
		"workq_records_limit": {"": 100},
		"workq_ready_since_timestamp_seconds": {
			`priority="high"`:   seconds(snapshot.BacklogByPriority.High),
			`priority="normal"`: seconds(snapshot.BacklogByPriority.Normal),
		},
		"workq_held_since_timestamp_seconds":    {"": seconds(snapshot.HeldSince)},
		"workq_waiting_receive_calls":           {"": 0},
		"workq_stopped_keys":                    {"": 1},
		"workq_payload_bytes":                   {"": 8 * 4},
		"workq_payload_limit_bytes":             {"": 4 << 20},
		"workq_receipts":                        {"": 10},
		"workq_receipts_limit":                  {"": 200},
		"workq_producers":                       {"": 1},
		"workq_producers_limit":                 {"": 5},
		"workq_database_limit_bytes":            {"": float64(snapshot.Store.RecordLimit)},
		"workq_wal_limit_bytes":                 {"": 64 << 20},
		"workq_admission_stopped":               {"": 0},
		"workq_delivery_stopped":                {"": 0},
		"workq_retention_paused":                {"": 0},
		"workq_session_start_timestamp_seconds": {"": seconds(snapshot.OpenedAt)},
		"workq_recovered_attempts": {
			`result="retried"`: 0, `result="dead"`: 0, `result="canceled"`: 0,
		},
		"workq_records_accepted_total":      {"": 10},
		"workq_records_acknowledged_total":  {"": 1},
		"workq_records_dead_total":          {"": 1},
		"workq_records_expired_total":       {"": 0},
		"workq_records_dropped_total":       {"": 1},
		"workq_records_canceled_total":      {"": 0},
		"workq_failed_attempts_total":       {"": 2},
		"workq_entries_skipped_total":       {"": 1},
		"workq_checkpoint_failures_total":   {"": 0},
		"workq_unknown_responses_total":     {"": 0},
		"workq_commit_duration_seconds_sum": {"": snapshot.CommitLatency.Total.Seconds()},
		"workq_limit_records": {
			`limit="api",state="ready"`: 1, `limit="api",state="held"`: 1,
			`limit="api",state="other"`: 0, `limit="mail",state="ready"`: 0,
			`limit="mail",state="held"`: 0, `limit="mail",state="other"`: 0,
		},
		"workq_limit_running_max":                  {`limit="api"`: 1},
		"workq_limit_configured":                   {`limit="api"`: 1, `limit="mail"`: 1},
		"workq_limit_held_since_timestamp_seconds": {`limit="api"`: seconds(limits[0].HeldSince)},
		"workq_limit_ready_since_timestamp_seconds": {
			`limit="api"`: seconds(limits[0].BacklogSince),
		},
	} {
		assert.Equal(t, want, page.of(name), name)
	}
	assert.Positive(t, page.of("workq_database_bytes")[""])
	assert.Positive(t, page.of("workq_wal_bytes")[""])
	assert.Equal(t, float64(1), page.of("workq_session_state")[`state="active"`])

	// The next session finds the held record, and it does not have the limit of two records.
	require.NoError(t, queue.Close(t.Context()))
	closed := scrape(t, shop(queue))
	assert.Equal(t, afterClose, closed.names())
	assert.Equal(t, samples{"": 10}, closed.of("workq_records_accepted_total"))
	config.Limits = nil
	queue = open(t, directory, config)
	page = scrape(t, shop(queue))
	assert.Equal(t, float64(1), page.of("workq_recovered_attempts")[`result="retried"`])
	assert.Equal(t, samples{"": 0}, page.of("workq_records_accepted_total"))
	assert.Equal(t, samples{`limit="api"`: 0}, page.of("workq_limit_configured"))
	assert.Empty(t, page.of("workq_limit_running_max"))
	assert.Equal(t, samples{
		`limit="api",state="ready"`: 1, `limit="api",state="held"`: 0,
		`limit="api",state="other"`: 1,
	}, page.of("workq_limit_records"))
}

func TestSessionStatesAndAbsentTimes(t *testing.T) {
	t.Parallel()
	times := []string{"workq_ready_since_timestamp_seconds", "workq_held_since_timestamp_seconds"}
	checkState := func(queue *durable.Queue, state string) samples {
		t.Helper()
		page := scrape(t, shop(queue))
		want := samples{}
		for _, each := range []string{
			"active", "maintenance-required", "closing", "faulted", "aborting", "closed",
		} {
			want[`state="`+each+`"`] = 0
		}
		want[`state="`+state+`"`] = 1
		assert.Equal(t, want, page.of("workq_session_state"))
		return page
	}
	assert.Equal(t, []string{"workq_session_state"}, checkState(nil, "closed").names())

	policy := durable.Policy{MaxPayload: 16 << 10}
	runtime, err := durable.DefaultRuntime(durable.Policy{
		MaxPayload: 16 << 10, MaxCodec: 64, MaxPendingItems: 1000, MaxPendingPayload: 4 << 20,
		MaxReceipts: 1000, MaxProducers: 4, DatabaseLimit: 64 << 20,
	})
	require.NoError(t, err)
	runtime.SQLite.CheckpointTrigger, runtime.SQLite.WALRefusal = 1, 512<<10
	directory := filepath.Join(t.TempDir(), "queue")
	queue := open(t, directory, durable.Config{Policy: policy, Runtime: runtime})
	page := checkState(queue, "active")
	for _, name := range times {
		assert.Empty(t, page.of(name), "the queue is empty")
	}
	submit(t, queue, entry(1))
	require.Eventually(t, func() bool {
		return len(scrape(t, shop(queue)).of(times[0])) == 1
	}, time.Minute, time.Millisecond, "only a loaded record")

	// The commit of so much data ends the session.
	large := make([]durable.Entry, 60)
	for index := range large {
		large[index] = entry(uint64(index) + 2)
		large[index].Payload = make([]byte, 16<<10)
	}
	submit(t, queue, large...)
	<-queue.Stopping()
	page = checkState(queue, "maintenance-required")
	assert.Equal(t, samples{"": 1}, page.of("workq_delivery_stopped"))
	assert.Empty(t, page.of(times[0]), "nothing delivers it")
	assert.Equal(t, float64(61), page.of("workq_records")[`state="ready"`])
	assert.ErrorIs(t, queue.Close(t.Context()), durable.ErrMaintenanceRequired)
	checkState(queue, "closed")
}

func TestScrapeDoesNotWaitForAStalledQueue(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	queue := open(t, directory, durable.Config{})
	db, err := sql.Open("sqlite3", filepath.Join(directory, "queue.sqlite3"))
	require.NoError(t, err)
	defer func() { assert.NoError(t, db.Close()) }()
	lock, err := db.Conn(t.Context())
	require.NoError(t, err)
	_, err = lock.ExecContext(t.Context(), "BEGIN IMMEDIATE")
	require.NoError(t, err)
	submitted := make(chan error, 1)
	go func() {
		_, err := queue.SubmitBatch(t.Context(), []durable.Entry{entry(1)})
		submitted <- err
	}()
	for queue.Snapshot().CurrentGroup.Commands == 0 {
		time.Sleep(time.Millisecond)
	}

	queue.StopAdmission()
	page := scrape(t, shop(queue))
	assert.Equal(t, samples{"": 1}, page.of("workq_admission_stopped"))
	assert.Equal(t, samples{"": 0}, page.of("workq_records_accepted_total"))
	assert.Empty(t, submitted, "the queue still waits for the lock")
	_, err = lock.ExecContext(t.Context(), "ROLLBACK")
	require.NoError(t, err)
	require.NoError(t, lock.Close())
	require.NoError(t, <-submitted)
}

// unescape is the inverse of what the format asks for in the value of a label.
var unescape = strings.NewReplacer(`\\`, `\`, `\"`, `"`, `\n`, "\n")

func TestHostileNamesStayDifferentAndValid(t *testing.T) {
	t.Parallel()
	names := []string{
		"plain", `quo"te`, `back\slash`, `back\nslash`, "new\nline", "\xff", "\xfe", "a\xffb", "\ufffd",
		`"\xff"`, "} 1\n# TYPE x gauge", "tab\t", "nul\x00", "a\r", "é", "",
	}
	limits := make([]durable.Limit, 0, len(names))
	for _, name := range names {
		if name != "" {
			limits = append(limits, durable.Limit{Name: name, MaxRunning: 1})
		}
	}
	queue := open(t, filepath.Join(t.TempDir(), "queue"), durable.Config{Limits: limits})
	var recorder metrics.Recorder
	recorder.AddKinds(names...)
	page := scrape(t, metrics.Source{Queue: queue, Recorder: &recorder})

	for metric, want := range map[string]int{
		"workq_limit_configured": len(limits), "workq_attempt_wait_seconds_sum": len(names),
	} {
		values := map[string]bool{}
		for series := range page {
			if !strings.HasPrefix(series, metric+"{") {
				continue
			}
			label := labelPattern.FindAllStringSubmatch(series, -1)[1]
			values[unescape.Replace(label[2])] = true
		}
		assert.Len(t, values, want)
		for _, name := range names[:5] {
			assert.True(t, values[name], "%s of %q", metric, name)
		}
		assert.True(t, values[`"a\xffb"`])
	}
}

func TestSourcesThatCannotBeToldApart(t *testing.T) {
	t.Parallel()
	var first, second metrics.Recorder
	for name, sources := range map[string][]metrics.Source{
		"invalid name":    {{Name: "\xff"}},
		"shared name":     {{Name: "a"}, {Name: "b"}, {Name: "a"}},
		"no names":        {{}, {}},
		"shared recorder": {{Name: "a", Recorder: &first}, {Name: "b", Recorder: &first}},
	} {
		assert.Panics(t, func() { metrics.NewHandler(sources...) }, name)
		assert.Panics(t, func() { metrics.Collect(sources...) }, name)
	}
	first.AddKinds("mail")
	second.AddKinds("mail")
	page := scrape(t,
		metrics.Source{Name: "a", Recorder: &first}, metrics.Source{Name: "b", Recorder: &second})
	assert.Contains(t, page, `workq_attempts_total{queue="a",kind="mail",outcome="dead"}`)
	assert.Contains(t, page, `workq_attempts_total{queue="b",kind="mail",outcome="dead"}`)
}

func TestCollectReturnsWhatThePageShows(t *testing.T) {
	t.Parallel()
	queue := open(t, filepath.Join(t.TempDir(), "queue"), durable.Config{})
	submit(t, queue, entry(1))
	var recorder metrics.Recorder
	recorder.Record(t.Context(), worker.Attempt{Duration: 2 * time.Hour})
	source := metrics.Source{Queue: queue, Recorder: &recorder}
	require.NoError(t, queue.Close(t.Context()))
	page := scrape(t, source)

	series := 0
	units := map[string]string{}
	for _, family := range metrics.Collect(source) {
		units[family.Name] = family.Unit
		for _, sample := range family.Samples {
			labels := make([]string, len(sample.Labels))
			for index, label := range sample.Labels {
				labels[index] = label.Name + `="` + label.Value + `"`
			}
			text := "{" + strings.Join(labels, ",") + "}"
			if family.Type == metrics.TypeGauge || family.Type == metrics.TypeCounter {
				assert.Equal(t, page[family.Name+text], sample.Value)
				series++
				continue
			}
			assert.Equal(t, page[family.Name+"_sum"+text], sample.Sum)
			assert.Equal(t, page[family.Name+"_count"+text], float64(sample.Count))
			series += 2
			for _, bucket := range sample.Buckets {
				assert.LessOrEqual(t, bucket.UpperBound, float64(3600), "+Inf is only on the page")
			}
			if family.Type == metrics.TypeHistogram {
				series += len(sample.Buckets) + 1
			}
		}
	}
	assert.Len(t, page, series)
	assert.Equal(t, "seconds", units["workq_attempt_wait_seconds"])
	assert.Empty(t, units["workq_records_accepted_total"])
}
