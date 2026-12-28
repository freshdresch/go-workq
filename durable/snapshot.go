package durable

import (
	"errors"
	"math"
	"strings"
	"time"
)

// StoreInfo describes the last observed committed store and physical sizes.
// Disk values in Snapshot are valid only when Snapshot.Disk.Valid is true.
// A successful Inspection always contains valid disk observations.
type StoreInfo struct {
	UUID       UUID
	Epoch      uint64
	Policy     Policy
	Durability Durability
	Counts     StoreCounts
	Retries    RetryCounts
	// Scheduled counts the scheduled records that never failed, and Retries.Scheduled the others.
	// Counts.PendingItems includes both.
	Scheduled Count
	// Blocked counts the records that wait for an earlier one with the same Entry.SerialKey.
	// Counts.PendingItems includes them.
	Blocked Count
	// StoppedKeys counts the keys whose first record is dead and does not free them, also if no
	// other record waits yet. Nothing of such a key runs, so alert if this is above zero. A dead
	// record with Entry.FreeSerialKeyWhenDead does not count. Record.StopsKey is true for the ones
	// that do.
	StoppedKeys Count
	// RecordLimit is the part of Policy.DatabaseLimit that new records can use now, without the
	// reserve for finishing work and for error texts. It is zero if the reserve is larger. Compare it
	// with the pages in use, PageCount minus FreePages. It gets smaller with more pending records.
	RecordLimit Bytes
	// ReceiptRetention and DeadRetention are the stored periods, or 7 days for one that no session has
	// set. They are negative if receipts or dead records stay forever. A session with
	// Config.PauseRetention shows them but does not apply them.
	ReceiptRetention time.Duration
	DeadRetention    time.Duration
	DatabaseBytes    Bytes
	WALBytes         Bytes
	PageCount        uint64
	FreePages        uint64
}

// OperationalState describes the session's current service and ownership phase.
type OperationalState uint8

const (
	// StateActive permits commands under the independent admission and delivery gates.
	StateActive OperationalState = iota
	// StateMaintenanceRequired permits healthy ordered reads and Release only.
	StateMaintenanceRequired
	// StateClosing settles admitted commands before releasing resources.
	StateClosing
	// StateFaulted refuses authoritative reconciliation after storage failure.
	StateFaulted
	// StateAborting settles an entered storage boundary and rejects unstarted work.
	StateAborting
	// StateClosed means every owned storage resource has joined.
	StateClosed
)

// String returns the operational state name.
func (s OperationalState) String() string {
	switch s {
	case StateActive:
		return "active"
	case StateMaintenanceRequired:
		return "maintenance-required"
	case StateClosing:
		return "closing"
	case StateFaulted:
		return "faulted"
	case StateAborting:
		return "aborting"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// CauseInfo is a bounded copy of the terminal cause, without an error history.
type CauseInfo struct {
	Operation   DiagnosticOperation
	Detail      string
	Truncated   bool
	Storage     bool
	Maintenance bool
	Exhausted   bool
}

// DiagnosticOperation names the boundary that published a terminal cause.
type DiagnosticOperation uint8

const (
	// NoOperation means no terminal boundary has been observed.
	NoOperation DiagnosticOperation = iota
	// AbortOperation identifies an application-requested shutdown.
	AbortOperation
	// StorageOperation identifies an observed storage failure.
	StorageOperation
	// DeliveryOperation identifies delivery identity exhaustion.
	DeliveryOperation
	// CheckpointOperation identifies a checkpoint or WAL pressure transition.
	CheckpointOperation
	// CloseOperation identifies an observable shutdown failure.
	CloseOperation
)

// String returns the diagnostic operation name.
func (o DiagnosticOperation) String() string {
	switch o {
	case NoOperation:
		return "none"
	case AbortOperation:
		return "abort"
	case StorageOperation:
		return "storage"
	case DeliveryOperation:
		return "delivery"
	case CheckpointOperation:
		return "checkpoint"
	case CloseOperation:
		return "close"
	default:
		return "unknown"
	}
}

// AdmissionStats counts the commands that hold a slot, the bytes that they reserve, and the callers
// in line for one. A Receive that waits for room to start its records is not in line.
type AdmissionStats struct {
	Commands Count
	Retained Bytes
	Waiters  uint64
}

// DeliveryStats describes the current deliveries.
type DeliveryStats struct {
	// Receivers counts the Receive calls that wait, and not free workers, because worker.Run makes
	// one call for all of its free workers. It is zero once delivery has stopped.
	Receivers Count
	// Held counts the records that callers hold, and Loaded those that the next Receive can take.
	// ItemsLimit is DeliveryConfig.Items, the limit for both together.
	Held       Count
	Loaded     Count
	ItemsLimit Count
	// Retained is the memory of the held and loaded records, and of one that is being loaded.
	// RetainedLimit is DeliveryConfig.Retained.
	Retained      Bytes
	RetainedLimit Bytes
}

// GroupStats describes bounded work collected for one outer transaction.
type GroupStats struct {
	Commands        Count
	Operations      Count
	Encoded         Bytes
	CollectionDelay time.Duration
}

// LatencyStats retains aggregate durations, never individual samples.
type LatencyStats struct {
	Count uint64
	Total time.Duration
	Max   time.Duration
	Last  time.Duration
}

// RecoveryStats counts the attempts that the last session left unresolved, by what Open did with
// their records. No session counts those that an earlier Open settled before it failed or was
// killed.
type RecoveryStats struct {
	// Retried counts the records that got a time for another attempt.
	Retried uint64
	// Dead counts those that had no attempts left.
	Dead uint64
	// Canceled counts those that were dropped because of a Cancel, even if their holder released them
	// in a session that needed maintenance.
	Canceled uint64
}

// OutcomeStats contains saturating counters of what happened after Open. Snapshot.Recovered has
// what Open itself found. UnknownResponses counts the calls that returned Unknown, including
// Release.
type OutcomeStats struct {
	Commits          uint64
	Rollbacks        uint64
	UnknownResponses uint64
	// Accepted counts the records that submissions stored, without repeated and skipped entries.
	Accepted uint64
	// Acks counts the acknowledged records, without repeated Acks.
	Acks               uint64
	CleanupTurns       uint64
	Checkpoints        uint64
	CheckpointFailures uint64
	// Failures counts applied Fail calls, also those for canceled records.
	Failures uint64
	// Dead counts the records that Fail made dead.
	Dead uint64
	// Canceled counts the records that were dropped because their attempt ended after a Cancel.
	Canceled uint64
	// Dropped counts the records that Drop or Cancel ended while nobody held them.
	Dropped uint64
	// Expired counts the dead records that expired after RetryConfig.DeadRetention.
	Expired uint64
	// ReceiptsRemoved counts the receipts that went after Config.ReceiptRetention.
	ReceiptsRemoved uint64
	// Skipped counts the entries that Entry.SkipIfWaiting made redundant.
	Skipped uint64
}

// DiskStats describes the last completed physical observation. Unknown allocated
// bytes and native memory are explicitly invalid, not measurements of zero.
type DiskStats struct {
	Valid          bool
	Sequence       uint64
	At             time.Time
	AllocatedValid bool
	AllocatedBytes Bytes
	NativeValid    bool
	NativeBytes    Bytes
	Cache          Bytes
	Mmap           Bytes
	// WALRefusal is the effective observed-WAL refusal threshold for this session.
	WALRefusal Bytes
}

// CheckpointStats records the latest explicit checkpoint's actual result fields.
type CheckpointStats struct {
	Valid     bool
	Busy      int64
	Frames    int64
	Completed int64
	Duration  time.Duration
}

// MaintenanceDiagnostic describes the observation that stopped mutation service.
type MaintenanceDiagnostic struct {
	DatabaseBytes Bytes
	PageCount     uint64
	FreePages     uint64
	Reason        MaintenanceReason
	WALBytes      Bytes
	Checkpoint    CheckpointStats
}

// CleanupStats describes the last committed bounded cleanup turn.
type CleanupStats struct {
	Deleted       Count
	MarkerCleared bool
}

// MaintenanceReason identifies the pressure that stopped this session.
type MaintenanceReason uint8

const (
	// MaintenanceNone means no pressure transition has occurred.
	MaintenanceNone MaintenanceReason = iota
	// MaintenanceCheckpointBlocked means a checked checkpoint could not finish.
	MaintenanceCheckpointBlocked
	// MaintenanceWALRefusal means an observation exceeded SQLiteConfig.WALRefusal.
	MaintenanceWALRefusal
)

// String returns the maintenance reason name.
func (r MaintenanceReason) String() string {
	switch r {
	case MaintenanceNone:
		return "none"
	case MaintenanceCheckpointBlocked:
		return "checkpoint-blocked"
	case MaintenanceWALRefusal:
		return "wal-refusal"
	default:
		return "unknown"
	}
}

// PriorityBacklog holds a time for the ready records of each priority, or zero without a backlog.
type PriorityBacklog struct {
	High, Normal, Low time.Time
}

// Snapshot is cached diagnostic state, not authoritative ID reconciliation.
// Disk/native values require their validity flags. After Wait it is stable.
// Final admission occupancy describes the resource-join instant, including settled
// responses and reservations not yet consumed by callers. Close does not wait for
// those callers. Their later reclamation does not change this final observation.
type Snapshot struct {
	// OpenedAt is when Open started the session.
	OpenedAt         time.Time
	Store            StoreInfo
	State            OperationalState
	Cause            CauseInfo
	AdmissionStopped bool
	DeliveryStopped  bool
	// RetentionPaused is Config.PauseRetention. The periods in Store then do not apply.
	RetentionPaused bool
	Ordinary        AdmissionStats
	Progress        AdmissionStats
	Delivery        DeliveryStats
	CurrentGroup    GroupStats
	LastGroup       GroupStats
	Recovered       RecoveryStats
	Outcomes        OutcomeStats
	CommitLatency   LatencyStats
	AckLatency      LatencyStats
	Disk            DiskStats
	Checkpoint      CheckpointStats
	Validation      ValidationStats
	Maintenance     MaintenanceDiagnostic
	Cleanup         CleanupStats
	Overflow        bool
	// HeldSince is when a caller received the record that is held the longest. It is zero without one.
	HeldSince time.Time
	// BacklogSince is the oldest Record.ReadyAt of the records that are loaded and wait for a Receive,
	// and of the next record to load, or zero without one. With several priorities, it is the oldest
	// time in BacklogByPriority. Its age is how far delivery is behind. Held records do not count.
	// Neither do those that are not loaded and that delivery must go back to, because they were
	// released, retried, or blocked, made room for a more urgent record, or came due after it had
	// loaded later ones of their priority. With serial keys, the age can be too small, because the
	// next record may have been unblocked a moment ago while records behind it have been ready for
	// longer. Records with an Entry.LimitName do not count, because they wait by design.
	// [Queue.Limits] shows their backlog. The part about the next record to load can be about two
	// CheckpointIntervals old. Once delivery has stopped, BacklogSince is zero.
	BacklogSince time.Time
	// BacklogByPriority has the time of BacklogSince for each priority. A backlog of low records is
	// normal, so watch the priorities that matter.
	BacklogByPriority PriorityBacklog
}

// Snapshot returns bounded cached values without SQL, syscalls, or coordinator
// commands. It takes only the short in-memory state mutex. It goes through the held and the loaded
// records, at most DeliveryConfig.Items.
func (q *Queue) Snapshot() Snapshot {
	q.mu.Lock()
	defer q.mu.Unlock()
	snapshot := q.snapshot
	backlog := q.unlimited.backlog
	if q.hasClaimsLocked() {
		for index := range q.claims {
			slot := &q.claims[index]
			switch {
			case slot.acquired:
				snapshot.HeldSince = earlier(snapshot.HeldSince, slot.heldSince)
			case slot.limit == 0:
				// A claim that is still loading has no time yet.
				backlog[slot.lane] = earlier(backlog[slot.lane], slot.delivery.ReadyAt)
			}
		}
	}
	if !q.deliveryStopped {
		snapshot.BacklogSince = backlog.oldest()
		snapshot.BacklogByPriority = PriorityBacklog{
			High: backlog[highLane], Normal: backlog[normalLane], Low: backlog[lowLane],
		}
	}
	return snapshot
}

func (q *Queue) hasClaimsLocked() bool {
	return q.snapshot.Delivery.Held > 0 || q.snapshot.Delivery.Loaded > 0
}

func (q *Queue) cacheStateLocked() {
	if q.snapshot.State == StateClosed {
		return
	}
	state := StateActive
	if q.maintenance {
		state = StateMaintenanceRequired
	}
	if q.closing {
		state = StateClosing
	}
	if q.aborting {
		state = StateAborting
	}
	if q.faulted {
		state = StateFaulted
	}
	q.snapshot.State = state
	q.snapshot.AdmissionStopped = q.admissionStopped
	q.snapshot.DeliveryStopped = q.deliveryStopped
	q.snapshot.Ordinary = poolStats(&q.ordinary)
	q.snapshot.Progress = poolStats(&q.progress)
	q.snapshot.Delivery = q.deliveryStatsLocked()
}

func (q *Queue) deliveryStatsLocked() DeliveryStats {
	// Each signal counts the claims, and a local variable makes that faster than a field.
	var held Count
	for index := range q.claims {
		if q.claims[index].acquired {
			held++
		}
	}
	limits := &q.config.Runtime.Delivery
	delivery := DeliveryStats{
		Held: held, Loaded: Count(q.loadedLocked()), ItemsLimit: limits.Items,
		Retained: q.deliveryRetained, RetainedLimit: limits.Retained,
	}
	if !q.deliveryStopped {
		delivery.Receivers = Count(q.receivers)
	}
	return delivery
}

func (q *Queue) cacheCountsLocked() {
	metadata := q.opened.metadata
	q.snapshot.Store.Counts = metadata.counts
	q.snapshot.Store.Retries = metadata.retries
	q.snapshot.Store.Scheduled = metadata.scheduled
	q.snapshot.Store.Blocked = metadata.blocked
	q.snapshot.Store.StoppedKeys = metadata.stoppedKeys
	q.snapshot.Store.RecordLimit = metadata.recordLimit()
	for _, group := range q.limited {
		counts := metadata.limited[group.number]
		group.pending, group.ready = counts.pending, counts.ready
	}
}

func poolStats(pool *admissionPool) AdmissionStats {
	result := AdmissionStats{Retained: pool.retained, Waiters: uint64(pool.waiting.Len())}
	for index := range pool.slots {
		if pool.slots[index].used {
			result.Commands++
		}
	}
	return result
}

func describeCause(cause error) CauseInfo {
	if cause == nil {
		return CauseInfo{}
	}
	detail := cause.Error()
	return CauseInfo{Detail: strings.Clone(detail[:min(len(detail), 256)]),
		Truncated: len(detail) > 256,
		Storage:   errors.Is(cause, ErrStorage), Maintenance: errors.Is(cause, ErrMaintenanceRequired),
		Exhausted: errors.Is(cause, ErrExhausted)}
}

func (q *Queue) cacheCauseLocked() {
	q.snapshot.Cause.Storage = q.faulted
	q.snapshot.Cause.Maintenance = q.snapshot.Cause.Maintenance || q.maintenance
	q.snapshot.Cause.Exhausted = q.exhausted
}

func (q *Queue) addCounterLocked(value *uint64, amount uint64) {
	if math.MaxUint64-*value < amount {
		*value = math.MaxUint64
		q.snapshot.Overflow = true
		return
	}
	*value += amount
}

func (q *Queue) addLatencyLocked(stats *LatencyStats, duration time.Duration) {
	q.addCounterLocked(&stats.Count, 1)
	stats.Last = duration
	stats.Max = max(stats.Max, duration)
	if duration > time.Duration(math.MaxInt64)-stats.Total {
		stats.Total = time.Duration(math.MaxInt64)
		q.snapshot.Overflow = true
		return
	}
	stats.Total += duration
}
