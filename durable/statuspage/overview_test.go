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
func rowsOf(snapshot durable.Snapshot) (rows []string) {
	recorder := httptest.NewRecorder()
	site{changes: true}.page(200, "overview", "Overview", newOverview(snapshot)).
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
				DatabaseLimit: 400 * 4096,
			},
			Counts: durable.StoreCounts{
				PendingItems: 850, PendingPayload: 512 << 10, Receipts: 1200, Producers: 30,
			},
			Retries: durable.RetryCounts{Scheduled: 21, Dead: 22},
			Delayed: 23, Blocked: 24, StoppedKeys: 25, PageCount: 110, FreePages: 10, WALBytes: 7 << 20,
		},
		Delivery: durable.DeliveryStats{
			Receivers: 31, Held: 32, Loaded: 33, ItemsLimit: 34, Retained: 35, RetainedLimit: 36,
		},
		Outcomes: durable.OutcomeStats{
			Acks: 41, Failures: 42, Interrupted: 43, Dead: 44, Expired: 45, Skipped: 46,
			ReceiptsRemoved: 47, UnknownResponses: 48, Commits: 4900,
		},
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
		"Acknowledged 41", "Failed attempts 42", "Interrupted in an earlier session 43",
		"Became dead 44", "Expired 45", "Skipped submissions 46", "Receipts removed 47",
		"Unknown results 48", "Commits 4,900",
		"Commit time, mean 3ms", "Commit time, longest 5ms", "Commit time, last 1ms",
		"Pending records 850 of 1,000 85% nearly full", "Pending payloads 512 KiB of 1 MiB 50%",
		"Receipts 1,200 of 2,000 60%", "Producers 30 of 100 30%",
		"Database 400 KiB of 1.6 MiB 25%", "Write-ahead log 7 MiB of 70 MiB 10%",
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
		"Database unknown", "Write-ahead log unknown", "high no backlog",
		"Receipts 2,000 of 2,000 100% full", "Producers 100 of 100 100% full",
	} {
		assert.Contains(t, rows, want)
	}
	snapshot.Store.Policy.MaxProducers, snapshot.Store.Counts.Producers = 2, 2
	assert.Contains(t, rowsOf(snapshot), "Producers 2 of 2 100%")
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
