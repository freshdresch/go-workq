package durable

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

// Reason says why a pending record does not run at the moment.
type Reason uint8

const (
	// ReasonUnknown is never returned with a nil error.
	ReasonUnknown Reason = iota
	// ReasonHeld means that a caller holds the record.
	ReasonHeld
	// ReasonLoaded means that the record is ready and loaded, and waits for a Receive.
	ReasonLoaded
	// ReasonReady means that the record is ready, and that the queue has not loaded it yet. If
	// Record.Canceled is set, the queue does not load it, and the next Open drops it.
	ReasonReady
	// ReasonScheduled means that the record waits for Record.DueAt.
	ReasonScheduled
	// ReasonBlocked means that an earlier record of the same Entry.SerialKey is not finished.
	ReasonBlocked
	// ReasonDead means that the record has no attempts left.
	ReasonDead
	// ReasonLimited means that the record is ready, but that its Entry.LimitName allows no further
	// start at the moment, or none beyond those of its loaded records, which go first.
	// Explanation.LimitCause says which.
	ReasonLimited
	// ReasonMemory means that the record is ready, but that the next record to load does not fit in
	// the free part of DeliveryConfig.Retained. Until it does, no other record loads either. The
	// next one can be this record or another one.
	ReasonMemory
)

// String returns the reason name, or Reason(n) for an undeclared value n.
func (r Reason) String() string {
	switch r {
	case ReasonUnknown:
		return "unknown"
	case ReasonHeld:
		return "held"
	case ReasonLoaded:
		return "loaded"
	case ReasonReady:
		return "ready"
	case ReasonScheduled:
		return "scheduled"
	case ReasonBlocked:
		return "blocked"
	case ReasonDead:
		return "dead"
	case ReasonLimited:
		return "limited"
	case ReasonMemory:
		return "memory"
	default:
		return "Reason(" + strconv.Itoa(int(r)) + ")"
	}
}

// LimitCause says what keeps a limit from allowing another start.
type LimitCause uint8

const (
	// LimitCauseNone is for every Reason but ReasonLimited.
	LimitCauseNone LimitCause = iota
	// LimitCauseRate means that Limit.Starts allows the next start only at Explanation.NextStart.
	LimitCauseRate
	// LimitCauseRunning means that callers hold as many records as Limit.MaxRunning allows. A
	// handler that hangs stops its limit, so look at Explanation.LongestHeld.
	LimitCauseRunning
	// LimitCauseMissing means that Config.Limits does not have the limit in this session.
	LimitCauseMissing
	// LimitCauseLoaded means that the limit allows a start, but that loaded records of it go first.
	// They wait for a Receive call, so look at Explanation.Delivery.
	LimitCauseLoaded
)

// String returns the name of the cause, or LimitCause(n) for an undeclared value n.
func (c LimitCause) String() string {
	switch c {
	case LimitCauseNone:
		return "none"
	case LimitCauseRate:
		return "rate"
	case LimitCauseRunning:
		return "running"
	case LimitCauseMissing:
		return "missing"
	case LimitCauseLoaded:
		return "loaded"
	default:
		return "LimitCause(" + strconv.Itoa(int(c)) + ")"
	}
}

// Explanation says why one pending record does not run. All its parts describe the same moment.
type Explanation struct {
	Record Record
	Reason Reason
	// Head is the record that holds the serial key. It is zero unless Reason is ReasonBlocked.
	Head Record
	// ExpiresAt is when the dead record expires, which is Head if Reason is ReasonBlocked. It is zero
	// without a dead record, and if this session does not expire it.
	ExpiresAt time.Time
	// LimitCause is LimitCauseNone unless Reason is ReasonLimited.
	LimitCause LimitCause
	// NextStart is when the rate of the limit allows the next start, which can be that of another
	// record. It is zero unless LimitCause is LimitCauseRate.
	NextStart time.Time
	// LongestHeld is the record of the limit that a caller has held the longest. It is zero unless
	// LimitCause is LimitCauseRunning, and also if a caller received it only during Explain.
	LongestHeld Record
	// Delivery describes the whole queue. If its Receivers is zero while the record is ready, all
	// workers are busy, or none runs.
	Delivery DeliveryStats
	// DeliveryStopped means that this session does not start the record anymore, whatever the Reason.
	DeliveryStopped bool
	// AdmissionStopped means that this session accepts no more records, such as during a drain. A
	// drain does not wait for a record that is scheduled without a failed attempt, nor for one that is
	// blocked behind it, so a later session runs them.
	AdmissionStopped bool

	at time.Time
	// startWaits means that a Receive call waits for room in Progress to store its start.
	startWaits bool
	// maintenance means that the session needs maintenance, which stops delivery.
	maintenance bool
	// headText says why Head does not run.
	headText string
}

// Explain says why a pending record does not run. It returns [ErrNotFound] for any other ID, and
// [Queue.Lookup] then says what became of it. It does not promise a place in line. It works while
// the session needs maintenance, and returns [ErrStopped] once the session ends. It returns
// [ErrInvalidInput] if RuntimeConfig.Ordinary.Retained cannot hold two records with the largest
// codec, and [ErrUnsupported] on sqlite-wal-v1.
func (q *Queue) Explain(ctx context.Context, id ID) (Explanation, error) {
	if q.config.Policy.Format != FormatV2 {
		return Explanation{}, ErrUnsupported
	}
	charge, err := q.recordsCharge(2)
	if err != nil {
		return Explanation{}, err
	}
	var explanation Explanation
	err = q.readStore(ctx, charge, func(ctx context.Context) error {
		var err error
		explanation, err = q.explain(ctx, id)
		return err
	})
	if err != nil {
		return Explanation{}, err
	}
	return explanation, nil
}

const keyHeadQuery = `SELECT id FROM receipts
 WHERE serial_key=(SELECT serial_key FROM receipts WHERE id=?)
 AND ` + inLineOfKey + ` ORDER BY accept_order LIMIT 1`

// keyHead requires a record with a serial key.
func (s *store) keyHead(ctx context.Context, id ID) (ID, error) {
	encoded := encodeID(id)
	var head []byte
	if err := s.conn.QueryRowContext(ctx, keyHeadQuery, encoded[:]).Scan(&head); err != nil {
		return ID{}, classifySQLError(err)
	}
	return decodeID(head)
}

// explain runs on the coordinator. Only it changes the store, so what it reads there still holds
// when it takes the mutex for the rest.
func (q *Queue) explain(ctx context.Context, id ID) (Explanation, error) {
	storage, maximum := q.opened.storage, q.config.Retry.maximum()
	record, err := storage.readRecord(ctx, id, maximum)
	if err != nil {
		return Explanation{}, err
	}
	records := []Record{record}
	if record.State == RecordBlocked {
		headID, err := storage.keyHead(ctx, id)
		if err != nil {
			return Explanation{}, err
		}
		head, err := storage.readRecord(ctx, headID, maximum)
		if err != nil {
			return Explanation{}, err
		}
		records = append(records, head)
	}
	if held, ok := q.longestHeld(record); ok {
		longest, err := storage.readRecord(ctx, held, maximum)
		if err != nil {
			return Explanation{}, err
		}
		records = append(records, longest)
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	q.markHeldLocked(records)
	explanation := Explanation{
		Delivery:        q.deliveryStatsLocked(),
		DeliveryStopped: q.deliveryStopped, AdmissionStopped: q.admissionStopped,
		at: time.Now(), startWaits: q.blockedStarts > 0, maintenance: q.maintenance,
	}
	if record.State == RecordBlocked {
		head := q.withReasonLocked(explanation, records[1])
		explanation.Record, explanation.Reason = records[0], ReasonBlocked
		explanation.Head, explanation.ExpiresAt = records[1], head.ExpiresAt
		explanation.headText = head.reasonText()
		return explanation, nil
	}
	explanation = q.withReasonLocked(explanation, records[0])
	if explanation.LimitCause == LimitCauseRunning && len(records) > 1 {
		explanation.LongestHeld = records[1]
	}
	return explanation, nil
}

// withReasonLocked adds a record that is not blocked, and why it does not run.
func (q *Queue) withReasonLocked(explanation Explanation, record Record) Explanation {
	explanation.Record = record
	switch record.State {
	case RecordScheduled:
		explanation.Reason = ReasonScheduled
		return explanation
	case RecordDead:
		explanation.Reason = ReasonDead
		// Nothing expires while the session needs maintenance or ends.
		if q.healthyLocked() {
			explanation.ExpiresAt = q.expiryOf(record.DeadAt)
		}
		return explanation
	}

	explanation.Reason = q.readyReasonLocked(record.ID)
	if explanation.Reason != ReasonReady || record.Canceled {
		return explanation
	}
	if q.memoryHoldsBackLocked(record, explanation.at) {
		explanation.Reason = ReasonMemory
		return explanation
	}
	explanation.LimitCause, explanation.NextStart = q.limitCauseLocked(record.LimitName)
	if explanation.LimitCause != LimitCauseNone {
		explanation.Reason = ReasonLimited
	}
	return explanation
}

// longestHeld returns the record that has been held the longest among those with the limit of a
// ready record, unless that is the record itself.
func (q *Queue) longestHeld(record Record) (ID, bool) {
	if record.State != RecordReady || record.LimitName == "" {
		return ID{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	index := q.longestHeldLocked(q.groupNamed(record.LimitName).number)
	if index < 0 || q.claims[index].delivery.ID == record.ID {
		return ID{}, false
	}
	return q.claims[index].delivery.ID, true
}

func (q *Queue) limitCauseLocked(name string) (cause LimitCause, nextStart time.Time) {
	if name == "" {
		return LimitCauseNone, time.Time{}
	}
	group, now := q.groupNamed(name), time.Now()
	room := group.room(now)
	switch {
	case group.withheld:
		return LimitCauseMissing, time.Time{}
	case group.loaded < room:
		return LimitCauseNone, time.Time{}
	case room > 0:
		return LimitCauseLoaded, time.Time{}
	case group.MaxRunning > 0 && group.held >= int(group.MaxRunning):
		return LimitCauseRunning, time.Time{}
	default:
		return LimitCauseRate, futureOnly(group.startAfter(0, now), now)
	}
}

// memoryHoldsBackLocked reports whether a ready record that is not loaded waits only for the next
// one to fit in the memory, and not for its own limit.
func (q *Queue) memoryHoldsBackLocked(record Record, now time.Time) bool {
	if !q.waitsForMemory || q.deliveryStopped {
		return false
	}
	group := &q.unlimited
	if record.LimitName != "" {
		group = q.groupNamed(record.LimitName)
	}
	loadable, _ := group.loadableLanes(now)
	return loadable[laneOf(record.Priority)]
}

func (q *Queue) readyReasonLocked(id ID) Reason {
	index := q.claimLocked(id)
	switch {
	case index < 0:
		return ReasonReady
	case q.claims[index].acquired:
		return ReasonHeld
	default:
		return ReasonLoaded
	}
}

// String returns one sentence for people. It leaves out the error text, which Record.LastError has.
// The wording can change with each release.
func (e Explanation) String() string {
	text := e.reasonText()
	switch {
	case e.Record.Canceled:
		return text
	case e.maintenance && e.Reason != ReasonHeld:
		return text + ", and this session delivers no more records, because it needs maintenance"
	// A record that a caller holds still runs.
	case e.DeliveryStopped && e.Reason != ReasonHeld:
		return text + ", and this session delivers no more records"
	case e.AdmissionStopped && e.leftByDrain():
		return text + ", and a drain does not wait for it"
	default:
		return text
	}
}

// leftByDrain reports whether the record, or the one that holds its key, is scheduled for a later
// time without a failed attempt.
func (e Explanation) leftByDrain() bool {
	first := e.Record
	if e.Reason == ReasonBlocked {
		first = e.Head
	}
	return first.State == RecordScheduled && first.FailedAttempts == 0 && e.at.Before(first.DueAt)
}

func (e Explanation) reasonText() string {
	if e.Record.Canceled {
		return e.stateText(e.Record)
	}
	switch e.Reason {
	case ReasonHeld, ReasonScheduled:
		return e.stateText(e.Record)
	case ReasonLoaded:
		return e.stateText(e.Record) + " and loaded, and waits " + e.receiveText("its")
	case ReasonReady:
		return fmt.Sprintf(
			"%s, but not loaded yet, with %d held and %d loaded of at most %d records "+
				"and %s of at most %s of memory",
			e.stateText(e.Record),
			e.Delivery.Held,
			e.Delivery.Loaded,
			e.Delivery.ItemsLimit,
			bytesText(e.Delivery.Retained),
			bytesText(e.Delivery.RetainedLimit),
		)
	case ReasonMemory:
		return fmt.Sprintf(
			"%s, but nothing loads until the next record fits in the memory, "+
				"of which %s of %s are in use",
			e.stateText(e.Record),
			bytesText(e.Delivery.Retained),
			bytesText(e.Delivery.RetainedLimit),
		)
	case ReasonLimited:
		return e.stateText(e.Record) + ", but " + e.limitText()
	case ReasonBlocked:
		return "blocked by " + e.Head.ID.text() + ", which is " + e.headText
	case ReasonDead:
		if e.ExpiresAt.IsZero() {
			return e.stateText(e.Record) + ", and does not expire in this session"
		}
		return e.stateText(e.Record) + ", and expires at " + e.timeText(e.ExpiresAt)
	default:
		return e.Reason.String()
	}
}

// receiveText says what the loaded records wait for.
func (e Explanation) receiveText(whose string) string {
	switch {
	case e.startWaits:
		return "for room in Progress to store " + whose + " start"
	case e.Delivery.Receivers == 0:
		return "for a Receive call, but none is waiting"
	default:
		return "for a Receive call"
	}
}

func (e Explanation) limitText() string {
	limit := fmt.Sprintf("its limit %q ", e.Record.LimitName)
	switch {
	case e.LimitCause == LimitCauseMissing:
		return limit + "is not in the configuration of this session"
	case e.LimitCause == LimitCauseRate:
		return limit + "allows the next start in " + e.waitText(e.NextStart)
	case e.LimitCause == LimitCauseLoaded:
		return "loaded records of " + limit + "go first and wait " + e.receiveText("their")
	case e.LongestHeld.State == RecordUnknown:
		return limit + "has no free place"
	default:
		return limit + "has no free place, and " + e.LongestHeld.ID.text() + " is " +
			e.stateText(e.LongestHeld)
	}
}

// waitText leaves out what does not matter for people.
func (e Explanation) waitText(until time.Time) string {
	wait := until.Sub(e.at)
	if wait < time.Second {
		return "less than a second"
	}
	return wait.Round(time.Second).String()
}

// stateText describes a record that is not blocked.
func (e Explanation) stateText(record Record) string {
	switch {
	case record.Held && record.Canceled && e.maintenance:
		return "held by a caller since " + e.timeText(record.HeldSince) +
			", and canceled, so it ends at the next Open"
	case record.Held && record.Canceled:
		return "held by a caller since " + e.timeText(record.HeldSince) +
			", and canceled, so it ends when its handler returns"
	case record.Canceled:
		return "canceled, and ends at the next Open"
	case record.Held:
		return "held by a caller since " + e.timeText(record.HeldSince)
	case record.State == RecordDead:
		return "dead since " + e.timeText(record.DeadAt) + " after " +
			countText(record.FailedAttempts, "attempt")
	case record.State != RecordScheduled:
		return "ready since " + e.timeText(record.ReadyAt)
	}
	due := e.timeText(record.DueAt)
	switch {
	case e.at.Before(record.DueAt) && record.FailedAttempts > 0:
		return "scheduled for a retry at " + due + " after " +
			countText(record.FailedAttempts, "failed attempt")
	case e.at.Before(record.DueAt):
		return "scheduled for " + due
	case e.DeliveryStopped:
		return "due since " + due
	default:
		return "due since " + due + " and about to become ready"
	}
}

func countText(count Count, noun string) string {
	if count == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", count, noun)
}

func bytesText(size Bytes) string {
	switch {
	case size >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(size)/(1<<30))
	case size >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(size)/(1<<20))
	case size >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(size)/(1<<10))
	default:
		return countText(Count(size), "byte")
	}
}

// timeText leaves out the date of the day on which the explanation was made.
func (e Explanation) timeText(at time.Time) string {
	at = at.UTC()
	if at.Format(time.DateOnly) == e.at.UTC().Format(time.DateOnly) {
		return at.Format("15:04 UTC")
	}
	return at.Format("2006-01-02 15:04 UTC")
}
