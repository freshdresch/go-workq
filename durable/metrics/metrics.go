package metrics

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

// pageSize is that of every database of a queue.
const pageSize durable.Bytes = 4096

// Source is a queue to export.
type Source struct {
	// Name becomes the label queue of each metric. It can be empty for a program with one queue.
	Name string
	// Queue is nil while no session is open, such as while a program opens its queue again. The
	// source then has the state closed, and the metrics of its Recorder.
	Queue *durable.Queue
	// Recorder has the numbers of the attempts. Nil leaves out their metrics.
	Recorder *Recorder
}

// Type is the type of a metric in Prometheus.
type Type uint8

const (
	// TypeUnknown is the zero value, which no Family has.
	TypeUnknown Type = iota
	// TypeGauge has samples with a Value that can go down.
	TypeGauge
	// TypeCounter has samples with a Value that only grows, until the session or the process ends.
	TypeCounter
	// TypeSummary has samples with a Count and a Sum. No summary of this package has quantiles.
	TypeSummary
	// TypeHistogram has samples with a Count, a Sum, and Buckets.
	TypeHistogram
)

// String returns the name of the type in the text format, or Type(n) for an undeclared value n.
func (t Type) String() string {
	switch t {
	case TypeUnknown:
		return "unknown"
	case TypeGauge:
		return "gauge"
	case TypeCounter:
		return "counter"
	case TypeSummary:
		return "summary"
	case TypeHistogram:
		return "histogram"
	default:
		return "Type(" + strconv.Itoa(int(t)) + ")"
	}
}

// Family is a metric with all of its samples.
type Family struct {
	Name string
	Help string
	// Unit is "seconds", "bytes", or empty. Name contains it too.
	Unit    string
	Type    Type
	Samples []Sample
}

// Label is a dimension of a sample. Value is always valid UTF-8.
type Label struct{ Name, Value string }

// Sample is one series of a Family. Its labels have the same names, in the same order, as those of
// the other samples.
type Sample struct {
	Labels []Label
	// Value is for a gauge or a counter.
	Value float64
	// Count and Sum are for a summary or a histogram.
	Count uint64
	Sum   float64
	// Buckets are for a histogram. They are cumulative and leave out the bucket for +Inf, which has
	// Count.
	Buckets []Bucket
}

// Bucket counts the observations that are at most UpperBound.
type Bucket struct {
	UpperBound float64
	Count      uint64
}

// Collect returns the metrics of the sources with their present values, sorted by the name of the
// metric. A metric without a sample is left out. It panics if a Name is not valid UTF-8, or if two
// sources have the same Name or Recorder.
func Collect(sources ...Source) []Family {
	checkSources(sources)
	return collect(sources)
}

func checkSources(sources []Source) {
	for index, source := range sources {
		if !utf8.ValidString(source.Name) {
			panic(fmt.Sprintf("metrics: the name %q of a source is not valid UTF-8", source.Name))
		}
		for _, earlier := range sources[:index] {
			if earlier.Name == source.Name {
				panic(fmt.Sprintf("metrics: two sources have the name %q", source.Name))
			}
			if earlier.Recorder != nil && earlier.Recorder == source.Recorder {
				panic(fmt.Sprintf(
					"metrics: the sources %q and %q share a Recorder", earlier.Name, source.Name,
				))
			}
		}
	}
}

func collect(sources []Source) []Family {
	families := make(map[string]*Family)
	for _, source := range sources {
		into := collector{families: families, queueName: source.Name}
		into.addSession(source.Queue)
		if source.Recorder != nil {
			into.addAttempts(source.Recorder)
		}
	}

	collected := make([]Family, 0, len(families))
	for _, name := range slices.Sorted(maps.Keys(families)) {
		collected = append(collected, *families[name])
	}
	return collected
}

// collector adds the samples of one source.
type collector struct {
	families  map[string]*Family
	queueName string
}

func (c collector) add(metricType Type, name, help string, sample Sample, labels []Label) {
	family := c.families[name]
	if family == nil {
		family = &Family{Name: name, Help: help, Unit: unitOf(name), Type: metricType}
		c.families[name] = family
	}
	sample.Labels = append([]Label{{"queue", labelValue(c.queueName)}}, labels...)
	family.Samples = append(family.Samples, sample)
}

func unitOf(name string) string {
	for _, unit := range []string{"seconds", "bytes"} {
		if strings.HasSuffix(name, "_"+unit) {
			return unit
		}
	}
	return ""
}

func (c collector) gauge(name, help string, value float64, labels ...Label) {
	c.add(TypeGauge, name, help, Sample{Value: value}, labels)
}

func (c collector) flag(name, help string, set bool, labels ...Label) {
	value := 0.0
	if set {
		value = 1
	}
	c.gauge(name, help, value, labels...)
}

// timestamp leaves out a zero time.
func (c collector) timestamp(name, help string, at time.Time, labels ...Label) {
	if at.IsZero() {
		return
	}
	c.gauge(name, help, float64(at.UnixMicro())/1e6, labels...)
}

func (c collector) counter(name, help string, value uint64, labels ...Label) {
	c.add(TypeCounter, name, help, Sample{Value: float64(value)}, labels)
}

func (c collector) addSession(queue *durable.Queue) {
	if queue == nil {
		c.addState(durable.StateClosed)
		return
	}

	snapshot := queue.Snapshot()
	c.addState(snapshot.State)
	c.addFlagsAndCounters(snapshot)
	if snapshot.State == durable.StateClosed {
		return
	}
	c.addRecords(snapshot)
	c.addUsage(snapshot)
	for _, limit := range queue.Limits() {
		c.addLimit(limit)
	}
}

func (c collector) addState(present durable.OperationalState) {
	for state := durable.StateActive; state <= durable.StateClosed; state++ {
		c.flag(
			"workq_session_state", "1 for the present state of the session, 0 for the others.",
			state == present, Label{"state", state.String()},
		)
	}
}

func (c collector) addFlagsAndCounters(snapshot durable.Snapshot) {
	c.flag("workq_admission_stopped", "1 if the session accepts no new records.",
		snapshot.AdmissionStopped)
	c.flag("workq_delivery_stopped", "1 if the session delivers no more records.",
		snapshot.DeliveryStopped)
	c.flag("workq_retention_paused", "1 if dead records do not expire and receipts stay.",
		snapshot.RetentionPaused)
	c.timestamp("workq_session_start_timestamp_seconds", "When the session began.",
		snapshot.OpenedAt)

	outcomes := snapshot.Outcomes
	c.counter("workq_records_accepted_total", "Records that submissions stored in this session.",
		outcomes.Accepted)
	c.counter("workq_records_acknowledged_total", "Records that were acknowledged in this session.",
		outcomes.Acks)
	c.counter("workq_records_dead_total", "Records that a failure made dead in this session.",
		outcomes.Dead)
	c.counter("workq_records_expired_total", "Dead records that expired in this session.",
		outcomes.Expired)
	c.counter("workq_records_dropped_total",
		"Records that were dropped or canceled in this session while nobody held them.",
		outcomes.Dropped)
	c.counter("workq_records_canceled_total",
		"Records that were canceled while held and ended without success in this session.",
		outcomes.Canceled)
	c.counter("workq_failed_attempts_total",
		"Failed attempts in this session, also those that ended a record.", outcomes.Failures)
	c.counter("workq_entries_skipped_total",
		"Entries in this session that were not stored, because equal work already waited.",
		outcomes.Skipped)
	c.counter("workq_checkpoint_failures_total", "Checkpoints of the WAL that failed.",
		outcomes.CheckpointFailures)
	c.counter("workq_unknown_responses_total",
		"Calls whose caller did not learn whether they took effect.", outcomes.UnknownResponses)

	commits := snapshot.CommitLatency
	c.add(TypeSummary, "workq_commit_duration_seconds", "Time of the commits in this session.",
		Sample{Count: commits.Count, Sum: commits.Total.Seconds()}, nil)
}

func (c collector) addRecords(snapshot durable.Snapshot) {
	store, held := snapshot.Store, snapshot.Delivery.Held
	others := held + store.Scheduled + store.Retries.Scheduled + store.Blocked + store.Retries.Dead
	for _, each := range []struct {
		state string
		count durable.Count
	}{
		{"ready", differenceOrZero(store.Counts.PendingItems, others)},
		{"held", held},
		{"scheduled", store.Scheduled},
		{"retrying", store.Retries.Scheduled},
		{"blocked", store.Blocked},
		{"dead", store.Retries.Dead},
	} {
		c.gauge("workq_records", "Pending records by state.",
			float64(each.count), Label{"state", each.state})
	}

	for _, each := range []struct {
		priority durable.Priority
		since    time.Time
	}{
		{durable.PriorityHigh, snapshot.BacklogByPriority.High},
		{durable.PriorityNormal, snapshot.BacklogByPriority.Normal},
		{durable.PriorityLow, snapshot.BacklogByPriority.Low},
	} {
		c.timestamp("workq_ready_since_timestamp_seconds",
			"Since when a record without a limit has been ready and waits for a worker.",
			each.since, Label{"priority", each.priority.String()})
	}

	c.timestamp("workq_held_since_timestamp_seconds",
		"When the record that has been held the longest was received.", snapshot.HeldSince)
	c.gauge("workq_waiting_receive_calls", "Calls of Receive that wait for a record.",
		float64(snapshot.Delivery.Receivers))
	c.gauge("workq_stopped_keys", "Serial keys that a dead record stops.",
		float64(store.StoppedKeys))

	for _, each := range []struct {
		result string
		count  uint64
	}{
		{"retried", snapshot.Recovered.Retried},
		{"dead", snapshot.Recovered.Dead},
		{"canceled", snapshot.Recovered.Canceled},
	} {
		c.gauge("workq_recovered_attempts",
			"Unresolved attempts that this session found when it began, by what became of the record.",
			float64(each.count), Label{"result", each.result})
	}
}

func (c collector) addUsage(snapshot durable.Snapshot) {
	store, policy := snapshot.Store, snapshot.Store.Policy
	c.gauge("workq_records_limit", "The most pending records.", float64(policy.MaxPendingItems))
	c.gauge("workq_payload_bytes", "Payloads of the pending records.",
		float64(store.Counts.PendingPayload))
	c.gauge("workq_payload_limit_bytes", "The most bytes of pending payloads.",
		float64(policy.MaxPendingPayload))
	c.gauge("workq_receipts", "Receipts of pending and finished records.",
		float64(store.Counts.Receipts))
	c.gauge("workq_receipts_limit", "The most receipts.", float64(policy.MaxReceipts))
	c.gauge("workq_producers", "Producers with a receipt or a retirement floor.",
		float64(store.Counts.Producers))
	c.gauge("workq_producers_limit", "The most producers.", float64(policy.MaxProducers))
	c.gauge("workq_database_limit_bytes",
		"The part of the database that new records can use, without the reserve.",
		float64(store.RecordLimit))
	c.gauge("workq_wal_limit_bytes", "The size of the WAL above which the session stops.",
		float64(snapshot.Disk.WALRefusal))

	if !snapshot.Disk.Valid {
		return
	}
	used := durable.Bytes(store.PageCount-store.FreePages) * pageSize
	c.gauge("workq_database_bytes", "Pages of the database in use.", float64(used))
	c.gauge("workq_wal_bytes", "Size of the WAL.", float64(store.WALBytes))
}

func (c collector) addLimit(limit durable.LimitStats) {
	name := Label{"limit", labelValue(limit.Limit.Name)}
	for _, each := range []struct {
		state string
		count durable.Count
	}{
		{"ready", limit.Ready},
		{"held", limit.Held},
		{"other", differenceOrZero(limit.Pending, limit.Ready+limit.Held)},
	} {
		c.gauge("workq_limit_records", "Pending records of the limit by state.",
			float64(each.count), name, Label{"state", each.state})
	}

	if limit.Limit.MaxRunning > 0 {
		c.gauge("workq_limit_running_max", "The most records of the limit that can be held.",
			float64(limit.Limit.MaxRunning), name)
	}
	c.flag("workq_limit_configured",
		"1 if the session has the limit, and 0 if its records do not start.",
		limit.Configured, name)
	c.timestamp("workq_limit_held_since_timestamp_seconds",
		"When the record of the limit that has been held the longest was received.",
		limit.HeldSince, name)
	c.timestamp("workq_limit_ready_since_timestamp_seconds",
		"Since when a record of the limit has been ready and waits.", limit.BacklogSince, name)
}

func (c collector) addAttempts(recorder *Recorder) {
	for _, kind := range recorder.snapshot() {
		name := Label{"kind", labelValue(kind.name)}
		for outcome, count := range kind.outcomes {
			if outcome == int(worker.OutcomeUnknown) && count == 0 {
				continue
			}
			c.counter("workq_attempts_total", "Attempts by kind and outcome.",
				count, name, Label{"outcome", worker.Outcome(outcome).String()})
		}
		c.add(TypeHistogram, "workq_attempt_duration_seconds",
			"Time in the function of the attempts, whatever their outcome.",
			kind.duration.sample(), []Label{name})
		c.add(TypeHistogram, "workq_attempt_wait_seconds",
			"Time from when a record was ready to the call of its function.",
			kind.wait.sample(), []Label{name})
	}
}

// differenceOrZero is for counts that were read at slightly different moments.
func differenceOrZero(total, part durable.Count) durable.Count { return total - min(part, total) }

// labelValue quotes a value that is not valid UTF-8, because a scraper would refuse the whole page.
// It also quotes one that begins with a quotation mark, so that different values stay different.
func labelValue(value string) string {
	if utf8.ValidString(value) && !strings.HasPrefix(value, `"`) {
		return value
	}
	return strconv.Quote(value)
}
