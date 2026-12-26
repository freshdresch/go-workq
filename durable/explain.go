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
	// ReasonReady means that the record is ready, and that the queue has not loaded it yet.
	ReasonReady
	// ReasonScheduled means that the record waits for Record.DueAt.
	ReasonScheduled
	// ReasonBlocked means that an earlier record of the same Entry.SerialKey is not finished.
	ReasonBlocked
	// ReasonDead means that the record has no attempts left.
	ReasonDead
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
	default:
		return "Reason(" + strconv.Itoa(int(r)) + ")"
	}
}

// Explanation says why one pending record does not run. All its parts describe the same moment.
type Explanation struct {
	Record Record
	Reason Reason
	// Head is the record that holds the serial key. It is zero unless Reason is ReasonBlocked.
	Head Record
	// ExpiresAt is when a dead record expires. It is zero for any other Reason, and if this session
	// does not expire the record.
	ExpiresAt time.Time
	// Receivers counts the Receive calls that wait, and not free workers, because worker.Run makes
	// one call for all of its free workers. It is zero once delivery has stopped. If it is zero
	// while the record is ready, all workers are busy, or none runs.
	Receivers Count
	// Held counts the records that callers hold, and Loaded those that the next Receive can take.
	// ItemsLimit is DeliveryConfig.Items, the limit for both together.
	Held       Count
	Loaded     Count
	ItemsLimit Count
	// DeliveryRetained is the memory of the held and loaded records. DeliveryRetainedLimit is
	// DeliveryConfig.Retained.
	DeliveryRetained      Bytes
	DeliveryRetainedLimit Bytes
	// DeliveryStopped means that this session does not start the record anymore, whatever the Reason.
	DeliveryStopped bool
	// AdmissionStopped means that this session accepts no more records, such as during a drain.
	AdmissionStopped bool

	at time.Time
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
 WHERE serial_key=(SELECT serial_key FROM receipts WHERE id=?) ORDER BY accept_order LIMIT 1`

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

	q.mu.Lock()
	defer q.mu.Unlock()
	q.markHeldLocked(records)
	delivery := q.deliveryStatsLocked()
	explanation := Explanation{
		Record:    records[0],
		Receivers: delivery.Receivers,
		Held:      delivery.Held, Loaded: delivery.Loaded, ItemsLimit: delivery.ItemsLimit,
		DeliveryRetained: delivery.Retained, DeliveryRetainedLimit: delivery.RetainedLimit,
		DeliveryStopped: q.deliveryStopped, AdmissionStopped: q.admissionStopped,
		at: time.Now(),
	}
	switch record.State {
	case RecordScheduled:
		explanation.Reason = ReasonScheduled
	case RecordBlocked:
		explanation.Reason, explanation.Head = ReasonBlocked, records[1]
	case RecordDead:
		explanation.Reason = ReasonDead
		// Nothing expires while the session needs maintenance or ends.
		if q.healthyLocked() {
			explanation.ExpiresAt = q.expiryOf(record.DeadAt)
		}
	default:
		explanation.Reason = q.readyReasonLocked(id)
	}
	return explanation, nil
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
	// A record that a caller holds still runs.
	if e.DeliveryStopped && e.Reason != ReasonHeld {
		text += ", and this session delivers no more records"
	}
	return text
}

func (e Explanation) reasonText() string {
	switch e.Reason {
	case ReasonHeld, ReasonScheduled:
		return e.stateText(e.Record)
	case ReasonLoaded:
		text := e.stateText(e.Record) + " and loaded, and waits for a Receive call"
		if e.Receivers == 0 {
			return text + ", but none is waiting"
		}
		return text
	case ReasonReady:
		return fmt.Sprintf(
			"%s, but not loaded yet, with %d held and %d loaded of at most %d records "+
				"and %s of at most %s of memory",
			e.stateText(e.Record),
			e.Held,
			e.Loaded,
			e.ItemsLimit,
			bytesText(e.DeliveryRetained),
			bytesText(e.DeliveryRetainedLimit),
		)
	case ReasonBlocked:
		return "blocked by " + e.Head.ID.text() + ", which is " + e.stateText(e.Head)
	case ReasonDead:
		if e.ExpiresAt.IsZero() {
			return e.stateText(e.Record) + ", and does not expire in this session"
		}
		return e.stateText(e.Record) + ", and expires at " + e.timeText(e.ExpiresAt)
	default:
		return e.Reason.String()
	}
}

// stateText describes a record that is not blocked.
func (e Explanation) stateText(record Record) string {
	switch {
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
