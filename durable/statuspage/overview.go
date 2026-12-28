package statuspage

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	nearlyFullPercent = 80
	// A lower MaxProducers is normally the exact number of known producers, so it is always full.
	minProducersToWarn = 10
)

type overview struct {
	durable.Snapshot
	State     string
	Ready     durable.Count
	Scheduled durable.Count
	Backlog   []backlog
	Limits    []limitRow
	Usage     []usage
}

type backlog struct {
	Priority durable.Priority
	Since    time.Time
}

// usage compares one capacity of the store with what counts toward it.
type usage struct {
	Name     string
	Used     string
	Capacity string
	// Known is false while the queue has no valid sizes of its files.
	Known   bool
	Empty   bool
	Percent uint64
	Warning string
}

func (u usage) Share() string {
	if u.Percent == 0 && !u.Empty {
		return "under 1%"
	}
	return fmt.Sprintf("%d%%", u.Percent)
}

type limitRow struct{ durable.LimitStats }

// Settings is empty for a limit that the session does not have.
func (l limitRow) Settings() string {
	var parts []string
	if l.Limit.Unlimited {
		parts = append(parts, "unlimited")
	}
	if l.Limit.Starts > 0 {
		parts = append(
			parts,
			countText(l.Limit.Starts)+" per "+shortDuration(l.Limit.Per),
			"burst "+countText(l.Limit.Burst),
		)
	}
	if l.Limit.MaxRunning > 0 {
		parts = append(parts, "at most "+countText(l.Limit.MaxRunning)+" held")
	}
	return strings.Join(parts, ", ")
}

func (l limitRow) HeldText() string {
	if l.Limit.MaxRunning == 0 {
		return countText(l.Held)
	}
	return countText(l.Held) + " of " + countText(l.Limit.MaxRunning)
}

// Stuck reports whether records wait for a limit that this session does not have. Without records,
// the store keeps such a limit only for its rate.
func (l limitRow) Stuck() bool { return !l.Configured && l.Pending > 0 }

// shortDuration leaves out the zeros at the end of a text such as 24h0m0s.
func shortDuration(duration time.Duration) string {
	text := duration.String()
	if strings.HasSuffix(text, "m0s") {
		text = strings.TrimSuffix(text, "0s")
	}
	if strings.HasSuffix(text, "h0m") {
		text = strings.TrimSuffix(text, "0m")
	}
	return text
}

// handleOverview needs no turn, because it reads only cached values.
func handleOverview(queue *durable.Queue, site siteInfo) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := queue.Snapshot()
		body := newOverview(snapshot, queue.Limits())
		site.forState(snapshot.State).page(http.StatusOK, "overview", "Overview", body)(w, r)
	})
}

func newOverview(snapshot durable.Snapshot, limits []durable.LimitStats) overview {
	store := snapshot.Store
	scheduled := store.Scheduled + store.Retries.Scheduled
	notReady := scheduled + store.Retries.Dead + store.Blocked + snapshot.Delivery.Held
	pending := store.Counts.PendingItems
	// The number of held records can be a moment older than the others.
	ready := pending - min(notReady, pending)

	limitRows := make([]limitRow, len(limits))
	for index, limit := range limits {
		limitRows[index] = limitRow{limit}
	}

	backlogSince := snapshot.BacklogByPriority
	return overview{
		Snapshot:  snapshot,
		State:     stateText(snapshot),
		Ready:     ready,
		Scheduled: scheduled,
		Limits:    limitRows,
		Backlog: []backlog{
			{durable.PriorityHigh, backlogSince.High},
			{durable.PriorityNormal, backlogSince.Normal},
			{durable.PriorityLow, backlogSince.Low},
		},
		Usage: usageOfStore(store, snapshot.Disk),
	}
}

func usageOfStore(store durable.StoreInfo, disk durable.DiskStats) []usage {
	counts := store.Counts
	policy := store.Policy

	producers := usageOf("Producers", counts.Producers, policy.MaxProducers, countText)
	if policy.MaxProducers < minProducersToWarn {
		producers.Warning = ""
	}

	const databasePageSize durable.Bytes = 4096
	usedBytes := durable.Bytes(store.PageCount-store.FreePages) * databasePageSize
	database := usageOf("Database for new records", usedBytes, store.RecordLimit, bytesText)
	database.Known = disk.Valid
	wal := usageOf("Write-ahead log", store.WALBytes, disk.WALRefusal, bytesText)
	wal.Known = disk.Valid

	return []usage{
		usageOf("Pending records", counts.PendingItems, policy.MaxPendingItems, countText),
		usageOf("Pending payloads", counts.PendingPayload, policy.MaxPendingPayload, bytesText),
		usageOf("Receipts", counts.Receipts, policy.MaxReceipts, countText),
		producers,
		database,
		wal,
	}
}

func usageOf[T durable.Count | durable.Bytes](
	name string,
	used, capacity T,
	text func(T) string,
) usage {
	percent := percentOf(used, capacity)
	warning := ""
	switch {
	case percent == 100:
		warning = "full"
	case percent >= nearlyFullPercent:
		warning = "nearly full"
	}

	return usage{
		Name:     name,
		Used:     text(used),
		Capacity: text(capacity),
		Known:    true,
		Empty:    used == 0,
		Percent:  percent,
		Warning:  warning,
	}
}

func percentOf[T durable.Count | durable.Bytes](used, capacity T) uint64 {
	// The reserve of the database can leave nothing for new records.
	if capacity == 0 {
		return 100
	}
	return uint64(min(100*float64(used)/float64(capacity), 100))
}

func (o overview) NeedsMaintenance() bool {
	return o.Snapshot.State == durable.StateMaintenanceRequired
}

func (o overview) Alert() bool {
	return o.Snapshot.State != durable.StateActive || o.DeliveryStopped
}

// Interrupted counts the attempts that Open found unresolved.
func (o overview) Interrupted() uint64 {
	return o.Recovered.Retried + o.Recovered.Dead + o.Recovered.Canceled
}

func (o overview) MeanCommit() time.Duration {
	return o.CommitLatency.Total / time.Duration(max(o.CommitLatency.Count, 1))
}

func stateText(snapshot durable.Snapshot) string {
	switch snapshot.State {
	case durable.StateActive:
		if snapshot.DeliveryStopped {
			return "Delivery has stopped"
		}
		return "Running"
	case durable.StateMaintenanceRequired:
		return "Needs maintenance"
	case durable.StateClosing, durable.StateAborting:
		return "Stopping"
	case durable.StateFaulted:
		return "Stopped by a storage failure"
	case durable.StateClosed:
		return "Stopped"
	default:
		return snapshot.State.String()
	}
}
