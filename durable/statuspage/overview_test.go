package statuspage

import (
	"fmt"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/freshdresch/go-workq/durable"
)

var (
	tagPattern = regexp.MustCompile(`<[^>]*>`)
	rowPattern = regexp.MustCompile(`(?s)<tr[ >].*?</tr>|<li[ >].*?</li>`)
)

// rowsOf returns the text of each table row and tile, with one space between its parts.
func rowsOf(snapshot durable.Snapshot, limits ...durable.LimitStats) (rows []string) {
	recorder := httptest.NewRecorder()
	siteInfo{mayChange: true}.page(200, "overview", "Overview", newOverview(snapshot, limits)).
		ServeHTTP(recorder, nil)
	for _, row := range rowPattern.FindAllString(recorder.Body.String(), -1) {
		text := tagPattern.ReplaceAllString(row, " ")
		rows = append(rows, strings.Join(strings.Fields(text), " "))
	}
	return rows
}

func TestOverviewShowsEachValueInItsRow(t *testing.T) {
	t.Parallel()
	since := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	snapshot := durable.Snapshot{
		Store: durable.StoreInfo{
			Policy: durable.Policy{
				MaxPendingItems: 1000, MaxPendingPayload: 1 << 20, MaxReceipts: 2000, MaxProducers: 100,
				DatabaseLimit: 500 * 4096,
			},
			Counts: durable.StoreCounts{
				PendingItems: 850, PendingPayload: 512 << 10, Receipts: 1200, Producers: 30,
			},
			Retries:   durable.RetryCounts{Scheduled: 21, Dead: 22},
			Scheduled: 23, Blocked: 24, StoppedKeys: 25, PageCount: 110, FreePages: 10, WALBytes: 7 << 20,
			RecordLimit: 400 * 4096,
		},
		Delivery: durable.DeliveryStats{
			Receivers: 31, Held: 32, Loaded: 33, ItemsLimit: 34, Retained: 35, RetainedLimit: 36,
		},
		Outcomes: durable.OutcomeStats{
			Accepted: 40, Acks: 41, Failures: 42, Dead: 44, Expired: 45, Skipped: 46,
			ReceiptsRemoved: 47, UnknownResponses: 48, Dropped: 49, Commits: 4900,
		},
		Recovered: durable.RecoveryStats{Retried: 20, Dead: 13, Canceled: 10},
		CommitLatency: durable.LatencyStats{
			Count: 2, Total: 6 * time.Millisecond, Max: 5 * time.Millisecond, Last: time.Millisecond,
		},
		Disk: durable.DiskStats{Valid: true, WALRefusal: 70 << 20},
		BacklogByPriority: durable.PriorityBacklog{
			High: since, Normal: since.Add(time.Hour), Low: since.Add(2 * time.Hour),
		},
	}
	rows := rowsOf(snapshot)
	for _, want := range []string{
		"Ready 728 wait for a worker", "Held 32 workers have them", "Scheduled 44 Retries: 21",
		"Blocked 24 wait for their serial key",
		"Dead 22 retry or drop them. Stopped keys: 25",
		"Calls that wait for a record 31", "Records held 32", "Records loaded for the next call 33",
		"Limit for held and loaded 34", "Their memory 35 bytes of 36 bytes",
		"Accepted 40", "Dropped while not held 49",
		"Acknowledged 41", "Failed attempts 42", "Interrupted in an earlier session 43",
		"Became dead 44", "Expired 45", "Skipped submissions 46", "Receipts removed 47",
		"Unknown results 48", "Commits 4,900",
		"Commit time, mean 3ms", "Commit time, longest 5ms", "Commit time, last 1ms",
		"Pending records 850 of 1,000 85% nearly full", "Pending payloads 512 KiB of 1 MiB 50%",
		"Receipts 1,200 of 2,000 60%", "Producers 30 of 100 30%",
		"Database for new records 400 KiB of 1.6 MiB 25%", "Write-ahead log 7 MiB of 70 MiB 10%",
	} {
		assert.Contains(t, rows, want)
	}
	for index, priority := range []string{"high", "normal", "low"} {
		want := fmt.Sprintf("%s 2026-12-24 %02d:00:00 UTC", priority, 9+index)
		found := false
		for _, row := range rows {
			found = found || strings.HasPrefix(row, want)
		}
		assert.True(t, found, "%s in %q", want, rows)
	}

	snapshot.Disk.Valid, snapshot.Store.StoppedKeys = false, 0
	snapshot.Store.Counts.Receipts, snapshot.Store.Counts.Producers = 2000, 100
	snapshot.BacklogByPriority = durable.PriorityBacklog{}
	rows = rowsOf(snapshot)
	for _, want := range []string{
		"Dead 22 retry or drop them",
		"Database for new records unknown", "Write-ahead log unknown", "high no backlog",
		"Receipts 2,000 of 2,000 100% full", "Producers 100 of 100 100% full",
	} {
		assert.Contains(t, rows, want)
	}
	snapshot.Store.Policy.MaxProducers, snapshot.Store.Counts.Producers = 2, 2
	snapshot.Disk.Valid, snapshot.Store.RecordLimit = true, 0
	rows = rowsOf(snapshot)
	assert.Contains(t, rows, "Producers 2 of 2 100%")
	assert.Contains(t, rows, "Database for new records 400 KiB of 0 bytes 100% full")
}

func TestOverviewShowsLimits(t *testing.T) {
	t.Parallel()
	assert.NotContains(t, strings.Join(rowsOf(durable.Snapshot{}), "\n"), "Next by rate")

	at := func(hour int) time.Time { return time.Date(2026, 12, 24, hour, 0, 0, 0, time.UTC) }
	limits := []durable.LimitStats{
		{
			Limit: durable.Limit{
				Name: "mail<b>", Starts: 5, Per: time.Second, Burst: 2, MaxRunning: 3,
			},
			Configured: true, Pending: 1210, Ready: 1200, Held: 3,
			NextStart: at(1), HeldSince: at(2), BacklogSince: at(3),
		},
		{
			Limit:      durable.Limit{Name: "daily", Starts: 1, Per: 24 * time.Hour, Burst: 1},
			Configured: true, Pending: 4, Held: 4,
		},
		{Limit: durable.Limit{Name: "open", Unlimited: true}, Configured: true},
		{Limit: durable.Limit{Name: "places", MaxRunning: 2}, Configured: true, Pending: 2, Held: 2},
		{Limit: durable.Limit{Name: "gone"}, Pending: 7, BacklogSince: at(4)},
		{Limit: durable.Limit{Name: "old"}},
	}
	rows := rowsOf(durable.Snapshot{}, limits...)
	pattern := `^mail&lt;b&gt; 5 per 1s, burst 2, at most 3 held 1,210 1,200 3 of 3 ` +
		`2026-12-24 01:00:00 UTC .* 2026-12-24 02:00:00 UTC .* 2026-12-24 03:00:00 UTC `
	assert.Regexp(t, regexp.MustCompile("(?m)"+pattern), strings.Join(rows, "\n"))
	assert.Contains(t, rows, "Ready 0 wait for a worker or a limit")
	assert.Contains(t, rows, "daily 1 per 24h, burst 1 4 0 4 now none held no backlog")
	assert.Contains(t, rows, "open unlimited 0 0 0 no rate none held no backlog")
	assert.Contains(t, rows, "places at most 2 held 2 0 2 of 2 no rate none held no backlog")
	missing := "(?m)^gone not configured, so its records do not start 7 0 0 not in this session " +
		"none held 2026-12-24 04:00:00 UTC "
	assert.Regexp(t, regexp.MustCompile(missing), strings.Join(rows, "\n"))
	assert.Contains(t, rows, "old not configured 0 0 0 not in this session none held no backlog")
	stopped := rowsOf(durable.Snapshot{DeliveryStopped: true}, limits...)
	stoppedLimit := "open unlimited 0 0 0 not in this session none held not in this session"
	assert.Contains(t, stopped, stoppedLimit)
	assert.Contains(t, stopped, "high not in this session", "ready records can still wait")
}

func TestShortDuration(t *testing.T) {
	t.Parallel()
	for duration, want := range map[time.Duration]string{
		100 * time.Millisecond: "100ms", 10 * time.Second: "10s", 90 * time.Second: "1m30s",
		10 * time.Minute: "10m", 10 * time.Hour: "10h", 90 * time.Minute: "1h30m",
		time.Hour + time.Second: "1h0m1s",
	} {
		assert.Equal(t, want, shortDuration(duration))
	}
}

func TestMovedOnMatchesEachRefusalOfARecord(t *testing.T) {
	t.Parallel()
	for err, want := range map[error]bool{
		durable.ErrConflict: true, durable.ErrNotFound: true, durable.ErrRetired: true,
		durable.ErrStopped: false, nil: false,
	} {
		if want {
			err = fmt.Errorf("record: %w", err)
		}
		assert.Equal(t, want, movedOn(err), "%v", err)
	}
}

func TestAgo(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 24, 9, 0, 0, 500, time.UTC)
	for want, at := range map[string]time.Time{
		"now":              now.Add(-999 * time.Millisecond),
		"59 s ago":         now.Add(-time.Minute + 1),
		"1 d ago":          now.Add(-24*time.Hour - 5*time.Second),
		"1 h 1 min ago":    now.Add(-61*time.Minute - 30*time.Second),
		"in 2 min 5 s":     now.Add(125 * time.Second),
		"in 3652425 d 6 h": now.Add(6*time.Hour).AddDate(10_000, 0, 0),
	} {
		assert.Equal(t, want, ago(now, at))
	}
}
