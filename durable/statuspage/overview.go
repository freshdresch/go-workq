package statuspage

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

const (
	// nearlyFull is the share of a limit, in percent, from which the page warns.
	nearlyFull = 80
	// A store for one or two known producers normally uses all of a limit below this.
	leastProducers = 10
)

const pageSize durable.Bytes = 4096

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

// usage compares one limit of the store with what counts toward it.
type usage struct {
	Name        string
	Used, Limit string
	Known       bool
	Empty       bool
	Percent     uint64
	// Warning is empty if there is enough room.
	Warning string
}

func (u usage) Share() string {
	if u.Percent == 0 && !u.Empty {
		return "under 1%"
	}
	return fmt.Sprintf("%d%%", u.Percent)
}

// limitRow has methods for the template.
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

// Alert leaves out a limit that the store keeps only for its rate.
func (l limitRow) Alert() bool { return !l.Configured && l.Pending > 0 }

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

// handleOverview reads only cached values, which never wait for the queue.
func handleOverview(queue *durable.Queue, pages site) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snapshot := queue.Snapshot()
		page := pages.inState(snapshot.State)
		page.page(http.StatusOK, "overview", "Overview", newOverview(snapshot, queue.Limits())).
			ServeHTTP(w, r)
	})
}

func newOverview(snapshot durable.Snapshot, limits []durable.LimitStats) overview {
	store, since := snapshot.Store, snapshot.BacklogByPriority
	counts, policy := store.Counts, store.Policy
	scheduled := store.Scheduled + store.Retries.Scheduled
	others := scheduled + store.Retries.Dead + store.Blocked + snapshot.Delivery.Held

	usedPages := durable.Bytes(store.PageCount-store.FreePages) * pageSize
	database := usageOf("Database for new records", usedPages, store.RecordLimit, bytesText)
	log := usageOf("Write-ahead log", store.WALBytes, snapshot.Disk.WALRefusal, bytesText)
	producers := usageOf("Producers", counts.Producers, policy.MaxProducers, countText)
	if policy.MaxProducers < leastProducers {
		producers.Warning = ""
	}
	limitRows := make([]limitRow, len(limits))
	for index, limit := range limits {
		limitRows[index] = limitRow{limit}
	}
	database.Known, log.Known = snapshot.Disk.Valid, snapshot.Disk.Valid
	return overview{
		Snapshot: snapshot,
		State:    stateText(snapshot),
		// The number of held records can be a moment older than the others.
		Ready:     counts.PendingItems - min(others, counts.PendingItems),
		Scheduled: scheduled,
		Limits:    limitRows,
		Backlog: []backlog{
			{durable.PriorityHigh, since.High},
			{durable.PriorityNormal, since.Normal},
			{durable.PriorityLow, since.Low},
		},
		Usage: []usage{
			usageOf("Pending records", counts.PendingItems, policy.MaxPendingItems, countText),
			usageOf("Pending payloads", counts.PendingPayload, policy.MaxPendingPayload, bytesText),
			usageOf("Receipts", counts.Receipts, policy.MaxReceipts, countText),
			producers,
			database,
			log,
		},
	}
}

func usageOf[T durable.Count | durable.Bytes](
	name string,
	used, limit T,
	text func(T) string,
) usage {
	// The reserve of the database can leave nothing for new records.
	percent := uint64(100)
	if limit > 0 {
		percent = uint64(min(100*float64(used)/float64(limit), 100))
	}
	warning := ""
	switch {
	case percent == 100:
		warning = "full"
	case percent >= nearlyFull:
		warning = "nearly full"
	}
	return usage{
		Name: name, Used: text(used), Limit: text(limit),
		Known: true, Empty: used == 0, Percent: percent, Warning: warning,
	}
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

// refusedID is a text that is not an ID. The form shows it again.
type refusedID string

func handleLookup(pages site) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		text := strings.TrimSpace(r.URL.Query().Get("id"))
		id, err := durable.ParseID(text)
		if err != nil {
			form := pages.page(
				http.StatusBadRequest, "lookup", "Look up a record", refusedID(text),
			)
			form.ServeHTTP(w, r)
			return
		}
		redirect(pages.recordPath(id), nil).ServeHTTP(w, r)
	})
}
