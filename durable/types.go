package durable

import (
	"crypto/sha256"
	"strconv"
	"time"
)

// Bytes is a byte count, independent of SQLite page allocation.
type Bytes uint64

// Count is a bounded logical item count.
type Count uint32

// Durability selects the persistence guarantee for ordinary transactions.
type Durability uint8

const (
	// Synchronized uses SQLite FULL synchronization.
	Synchronized Durability = iota
	// ProcessCrash uses NORMAL and permits recent state loss after a system crash.
	ProcessCrash
)

// String returns the durability name, or Durability(n) for an undeclared value n.
func (d Durability) String() string {
	switch d {
	case Synchronized:
		return "synchronized"
	case ProcessCrash:
		return "process-crash"
	default:
		return "Durability(" + strconv.Itoa(int(d)) + ")"
	}
}

// ID is a stable producer occurrence. Every producer and sequence value is legal.
//
// Do not copy a name longer than 16 bytes into Producer. Names with the same first 16 bytes are
// then one producer, and an equal entry of the second is lost with Applied, as a repeated
// submission. Use [ProducerID].
type ID struct {
	Producer [16]byte
	Sequence uint64
}

// ProducerID returns the first 16 bytes of the SHA-256 hash of name, for [ID]. The result for a
// name never changes, so you can store it.
func ProducerID(name string) [16]byte {
	hash := sha256.Sum256([]byte(name))
	return [16]byte(hash[:])
}

// UUID identifies one initialized store across sessions.
type UUID [16]byte

// Token is an opaque, comparable delivery fence. Its zero value is invalid.
type Token struct {
	bytes [56]byte
}

// Priority says how urgent a record is. A larger value is more urgent. No priority starves
// another. While high records wait, all others together get one delivery in ten. Of the deliveries
// that high records leave, low ones get one in ten while normal ones wait.
type Priority int8

const (
	// PriorityLow is for work that can wait. Under a full load of all three priorities, it gets one
	// delivery in a hundred.
	PriorityLow Priority = -1
	// PriorityNormal is the default.
	PriorityNormal Priority = 0
	// PriorityHigh is for urgent work.
	PriorityHigh Priority = 1
)

// String returns the priority name, or Priority(n) for an undeclared value n.
func (p Priority) String() string {
	switch p {
	case PriorityLow:
		return "low"
	case PriorityNormal:
		return "normal"
	case PriorityHigh:
		return "high"
	default:
		return "Priority(" + strconv.Itoa(int(p)) + ")"
	}
}

// Entry is application-encoded work. Callers retain ownership of its storage.
type Entry struct {
	ID      ID
	Codec   string
	Payload []byte
	// MaxAttempts overrides RetryConfig.MaxAttempts for this record. Zero keeps the session's. A
	// repeated submission keeps the first accepted value.
	MaxAttempts Count
	// Priority chooses among the ready records. It does not interrupt a handler, and it does not
	// change the order within a SerialKey, so use one priority for each key. A less urgent record
	// whose turn it is holds back the urgent ones while DeliveryConfig.Retained has no room for it. A
	// repeated submission keeps the first accepted value.
	Priority Priority
	// SkipIfWaiting skips the entry if equal work already waits, so that many changes of the same
	// thing need one record. Equal work has the same Codec, Payload, SerialKey, FreeSerialKeyWhenDead,
	// LimitName, and MaxAttempts, and was also submitted with SkipIfWaiting. The record must be
	// pending, neither held nor dead, at least as urgent, and with a SerialKey the last one in its
	// line. After a failure that leaves a record one attempt, it no longer counts, whatever the
	// maximum of a later session.
	// SubmitResult.Skipped lists the skipped entries. They leave no receipt, so Lookup reports
	// StatusAbsent for them.
	//
	// Store the change before you submit, give each change a new ID, and name only the work in
	// Payload. Every attempt must read the current state from the beginning. Do not use Delivery.ID
	// as an idempotency key for the effect, because a later attempt can carry a newer state under the
	// same ID.
	//
	// It must be false with RunAt. A repeated submission keeps the first accepted value.
	SkipIfWaiting bool
	// FreeSerialKeyWhenDead lets the later records of the SerialKey run once this one is dead, and
	// also if a crash interrupted its last attempt. Until then, its retries hold the key, about 20
	// days by default, so also set a low MaxAttempts if the later ones must run sooner. It fits if a
	// failed record means nothing for the later ones, such as for the orders of one customer. It
	// does not fit if a later record builds on an earlier one, such as the steps of a process or the
	// changes of a balance.
	//
	// RetryNow then puts the dead record at the end of the line of its key, because later records may
	// have run. It gets a new place in the order of acceptance, so it also goes behind the ready
	// records of its priority, which can be a large backlog. If it dies again, it frees its key
	// again. Each record decides for itself, so use the same value for all records of a key. It means
	// nothing without a SerialKey. A repeated submission keeps the first accepted value.
	FreeSerialKeyWhenDead bool
	// RunAt is the earliest time of the first delivery, rounded up to a millisecond. Zero or a
	// time that has passed means now. A repeated submission keeps the first accepted value. To
	// change it, drop the record and submit it under a new ID. A time that 64 bits of milliseconds
	// cannot hold is refused.
	//
	// Delivery.RunAt and Record.RunAt report the time, also one that had passed. A time before 1970
	// is kept as 1 ms after the start of 1970.
	RunAt time.Time
	// SerialKey makes the records with the same key run one at a time, in the order in which the
	// queue accepted them, whatever their producers. Empty means no key. Each other record of the key
	// is blocked until the one before it is acknowledged, dropped, or expired, or until that one is
	// dead with FreeSerialKeyWhenDead. The store keeps only a hash of the key, which does not hide a
	// key that can be guessed, such as an account number.
	//
	// To keep the order of a source, submit the records of a key in one batch, or each one only after
	// the one before it is Applied. The key of a pending record cannot change, so a repeated
	// submission with another one returns ErrConflict. A record that is submitted again after its
	// receipt was removed runs again, and then after its successors.
	//
	// Without FreeSerialKeyWhenDead, a dead record stops its key until RetryNow and an Ack, a Drop, or
	// RetryConfig.DeadRetention. StoreInfo.StoppedKeys is then above zero. The blocked records still
	// count toward Policy.MaxPendingItems, so one stopped key can fill the queue for all.
	//
	// Never wait for a record while you hold another one of its key, because that never ends.
	SerialKey string
	// LimitName names the entry of Config.Limits that says how often and how many records with it
	// start. Empty means no limit. SubmitBatch returns ErrUnknownLimit for a new entry whose limit the
	// session does not have. A repeated submission keeps the first accepted value.
	LimitName string
}

// Limit bounds how often and how many records with its name start. A record that waits for its
// limit takes no worker and no memory, and it does not hold up others.
//
// In any span of time T, Receive takes at most Burst + Starts * T / Per records of a limit. Every
// attempt counts, also a retry and one that is released. The callers get the records after a
// commit, so the calls to an API can be closer together than the starts. Stay below the real limit
// of the API. The store keeps the state of the rate, so a restart neither gives a new burst nor
// takes a start away.
type Limit struct {
	// Name has 1 to 64 bytes.
	Name string
	// Starts is how many records start in each Per. Zero means no limit on starts.
	Starts Count
	// Per is one second by default. It must be zero without Starts.
	Per time.Duration
	// Burst is how many records can start at once after a pause. Zero means one if Per / Starts is
	// 200 ms or longer. Otherwise, it means the starts of a tenth of a second, and at least two. With
	// a Burst of one, two starts are never closer together than Per / Starts, but each delay of the
	// queue lowers the rate a little. It must be zero without Starts. Burst times Per / Starts can be
	// at most 64 years, also for the default Burst.
	Burst Count
	// MaxRunning is how many records callers can hold at once, until the Ack, Fail, Snooze, or Release
	// of each one or the end of the session. Zero means no limit. A handler that still runs after its
	// session has ended does not count.
	MaxRunning Count
	// Unlimited lifts the limit for this session, so that its records start like those without one.
	// The other numbers must then be zero.
	Unlimited bool
}

// Policy contains persistent logical limits and the main database cap.
// In [Open], a zero field means the value that the store holds, and for a new store the default
// that the field names. A field that is set must match the store. Queue.Snapshot shows the values
// that apply. The limits do not promise that the database, the disk, or the memory can hold that
// much. Changes require exclusive offline ownership through [Resize].
type Policy struct {
	// MaxPayload is 64 KiB by default.
	MaxPayload Bytes
	// MaxCodec is 64 bytes by default.
	MaxCodec Bytes
	// MaxPendingItems counts ready, held, scheduled, dead, and blocked records. The default is
	// 100,000.
	MaxPendingItems Count
	// MaxPendingPayload bounds the payloads of all pending records together. The default is 1 GiB.
	MaxPendingPayload Bytes
	// MaxReceipts counts finished records too. When full, no new work until receipts are removed. It
	// must hold all pending records, plus those that finish within Config.ReceiptRetention, 7 days by
	// default. The default of 5,000,000 allows about 8 records a second on average, and a shorter
	// period allows more. It rises to MaxPendingItems if that is set higher. Open takes about 5
	// seconds for each million receipts.
	MaxReceipts Count
	// MaxProducers counts each producer that has a receipt or a retirement floor. The default is
	// 1,024.
	MaxProducers Count
	// DatabaseLimit bounds queue.sqlite3 without its WAL. It must be a multiple of 4096. The default
	// is 8 GiB, and more if a higher MaxPendingPayload or MaxReceipts needs it.
	DatabaseLimit Bytes
}

// ResizeRequest identifies the store and complete expected and requested policies.
// Obtain UUID and Expected from [Inspect]. Every UUID, including zero, is valid.
// Next must be a complete valid policy. If Next is already stored, Expected need not match.
// Otherwise the entire stored policy must equal Expected. In both cases, Expected must be a valid
// policy.
type ResizeRequest struct {
	UUID     UUID
	Expected Policy
	Next     Policy
}

// DurabilityRequest identifies the store and its expected and requested durability.
// Obtain UUID and Expected from [Inspect]. Every UUID, including zero, is valid.
// If Next is already stored, Expected need not match.
type DurabilityRequest struct {
	UUID     UUID
	Expected Durability
	Next     Durability
}

// Config separates persistent policy from per-session resources.
// The zero Config opens any store with [Synchronized] durability, and creates one with the defaults
// of Policy. Durability and each field of Policy that is set must match the store. The other fields
// can change with each Open. The store keeps only ReceiptRetention and RetryConfig.DeadRetention of
// them.
type Config struct {
	Policy     Policy
	Durability Durability
	// Runtime means [DefaultRuntime] of the policy that applies if all its fields are zero.
	// Otherwise, a zero field does not request a default, except SQLiteConfig.WALRefusal and
	// GroupConfig.MaxDelay, and Open returns ErrInvalidInput if the settings do not fit that policy.
	Runtime RuntimeConfig
	// Deliveries is how many records callers want to hold at once, such as the number of workers.
	// Open then makes room for that many of the largest records that the policy allows. It returns
	// ErrInvalidInput if several of them need more than 512 MiB in all, at about twice the size of
	// each payload. Zero means the room of DefaultRuntime, and a negative value returns
	// ErrInvalidInput. It must be zero if Runtime is set.
	Deliveries int
	Retry      RetryConfig
	// ReceiptRetention is how long the receipt of an acknowledged, dropped, or expired record
	// stays. The queue then removes it, and the producer with its last receipt, unless
	// RetireThrough gave the producer a floor. Zero keeps the period that the store holds, or 7 days
	// if no session has set one. A positive value must be at least 1 millisecond, and a negative one
	// keeps receipts until RetireThrough. Open stores either, and it applies to receipts that already
	// exist.
	//
	// A repeated submission after the removal is new work and runs again, so the period must exceed
	// the longest outage plus the longest time after which a source can repeat a submission.
	ReceiptRetention time.Duration
	// PauseRetention keeps the session from removing receipts because of their age and from expiring
	// dead records. Open then stores neither period, even if this Config sets them. Use it in tools,
	// to rescue records after a long outage, and for the first Open of a restored backup. The periods
	// still run, so the next session without a pause removes at once whatever came due.
	PauseRetention bool
	// Limits holds the limits that Entry.LimitName can name, at most 16. They belong to the session,
	// so each Open can change them. Records whose limit the session does not have are held back, and a
	// drain does not wait for them. [Queue.Limits] shows them. To let them run, configure their limit
	// again, or with Limit.Unlimited.
	Limits []Limit
}

// RetryConfig controls retries.
type RetryConfig struct {
	// MaxAttempts includes the first attempt. Zero means 25. A ready or scheduled record that
	// has already used up a lowered maximum still gets one more attempt.
	MaxAttempts Count
	// Policy chooses each delay. Nil means DefaultRetryPolicy.
	Policy RetryPolicy
	// DeadRetention is how long a dead record stays before it expires and the queue deletes its
	// payload, which cannot be recovered. Zero keeps the period that the store holds, or 7 days if no
	// session has set one. A positive value must be at least 1 millisecond, and a negative one keeps
	// dead records until the caller acts. Open stores either, and it applies to records that are
	// already dead.
	DeadRetention time.Duration
}

// RetryPolicy chooses how long a failed record waits. It must support concurrent calls.
// Zero retries at once, and a negative delay selects the default. It is not asked about an
// attempt that Open found unresolved, or about a failure that makes the record dead. It can be
// asked about a record that was canceled, and its answer then changes nothing.
type RetryPolicy interface {
	RetryDelay(attempt FailedAttempt) time.Duration
}

// FailedAttempt describes the failure that a RetryPolicy chooses a delay for.
type FailedAttempt struct {
	ID ID
	// Codec is that of the entry. For a job of a typed handler, it names the kind that was stored.
	Codec string
	// Attempt starts at 1.
	Attempt     Count
	MaxAttempts Count
	Err         error
}

// DefaultRetryPolicy waits n^4 seconds after n failed attempts, with 10% jitter either way.
type DefaultRetryPolicy struct{}

// RetryDelay returns the default delay.
func (DefaultRetryPolicy) RetryDelay(attempt FailedAttempt) time.Duration {
	return defaultRetryDelay(attempt.Attempt)
}

// RuntimeConfig bounds independently reserved work and SQLite tuning for one Open.
// It does not bound caller storage, native SQLite allocations, or total process memory. Limit the
// number of concurrent callers, because each waiting call holds memory outside these budgets.
type RuntimeConfig struct {
	// Ordinary is for SubmitBatch, RetryNow, Drop, Cancel, and the calls that read records: Lookup,
	// LookupRecord, Explain, ListRecords, and ReadPayload.
	Ordinary CommandBudget
	// Progress is for Receive, AckBatch, Fail, Snooze, Release, and RetireThrough, so that work can
	// finish while Ordinary is full.
	Progress CommandBudget
	Batches  BatchLimits
	Group    GroupConfig
	Delivery DeliveryConfig
	SQLite   SQLiteConfig

	maintenance maintenanceConfig
}

// CommandBudget bounds outstanding commands and their retained inputs/results. Callers that find no
// room wait in the order in which they came, also if a later and smaller command would fit.
type CommandBudget struct {
	Commands Count
	Retained Bytes
}

// BatchLimits bounds complete public commands, including duplicate entries.
type BatchLimits struct {
	SubmitItems   Count
	SubmitEncoded Bytes
	AckItems      Count
	LookupItems   Count
}

// GroupConfig bounds complete commands in one transaction.
type GroupConfig struct {
	Commands   Count
	Operations Count
	Encoded    Bytes
	// MaxDelay is how long a group waits for more commands. Zero, the default, waits only after a
	// commit that took at least 1 ms, for the callers that it released, and for at most 1/8 of its
	// time, up to 1 ms. Linux rounds such a wait up to about 1 ms. A negative value turns the wait
	// off.
	MaxDelay time.Duration
}

// DeliveryConfig bounds the records that are loaded or held.
// Items can be at most 2^30. Raising Retained lets more large records be held at once.
type DeliveryConfig struct {
	Items    Count
	Retained Bytes
	// ReceiveItems is the most records that one Receive returns. It can exceed Batches.AckItems,
	// and the caller must then acknowledge a full batch in parts.
	ReceiveItems Count

	// scanRows is the most rows that one dispatch reads.
	scanRows Count
	// readScratch follows the policy of the store.
	readScratch Bytes
}

// maintenanceConfig bounds one turn that removes receipts of retired producers.
type maintenanceConfig struct {
	cleanupRows    Count
	cleanupEncoded Bytes
	// maxCommandTurns is how many turns of commands can come before one of the maintenance.
	maxCommandTurns Count
}

// SQLiteConfig requests finite pager resources and checkpoint scheduling.
// A zero Mmap or BusyTimeout stays zero, unless all of RuntimeConfig is zero.
// Cache rounds down to whole KiB and BusyTimeout to whole milliseconds in SQLite.
// One group can grow the WAL past CheckpointTrigger.
type SQLiteConfig struct {
	// WALRefusal is the observed WAL length above which the session stops delivery
	// and refuses every change except [Queue.Release].
	// Zero selects 64 MiB. It never disables refusal. It must be greater than CheckpointTrigger.
	WALRefusal         Bytes
	Cache              Bytes
	Mmap               Bytes
	CheckpointTrigger  Bytes
	CheckpointInterval time.Duration
	BusyTimeout        time.Duration
}

// StoreCounts contains the six transactionally maintained logical counts.
// PendingItems and PendingPayload include scheduled, dead, and blocked records. Dropped and
// expired records count only in Receipts.
type StoreCounts struct {
	PendingItems     Count
	PendingPayload   Bytes
	Receipts         Count
	Producers        Count
	RetiredProducers Count
	CleanupMarkers   Count
}

// RetryCounts counts failed records that remain pending. StoreCounts.PendingItems includes them.
// StoreInfo.Scheduled counts the scheduled records that never failed.
type RetryCounts struct {
	Scheduled Count
	Dead      Count
}

// Decision describes whether this invocation committed its complete mutation.
type Decision uint8

const (
	// Unknown permits a committed or still executing command. Reconcile stable IDs.
	Unknown Decision = iota
	// NotApplied proves this invocation changed no state.
	NotApplied
	// Applied establishes the complete effect under the selected durability policy.
	Applied
)

// String returns the decision name or Decision(n) for an undeclared value.
func (d Decision) String() string {
	switch d {
	case Unknown:
		return "unknown"
	case NotApplied:
		return "not-applied"
	case Applied:
		return "applied"
	default:
		return "Decision(" + strconv.Itoa(int(d)) + ")"
	}
}

// CommitResult accompanies mutation errors to distinguish noncommit from uncertainty.
type CommitResult struct{ Decision Decision }

// SubmitResult says what one SubmitBatch did. Applied means that the queue has every entry, from
// this call or an earlier one, except those in Skipped. After NotApplied, an earlier call can still
// have stored them.
type SubmitResult struct {
	Decision Decision
	// Existing lists the entries whose ID the queue had already, in the order of the batch, with
	// their state at that moment. They changed nothing. A dead one does not run again by itself, so
	// call RetryNow for it. Existing is nil without one and with every error.
	Existing []ExistingEntry
	// Skipped lists the entries that Entry.SkipIfWaiting made redundant, in the order of the batch.
	// It is nil without one and with every error.
	Skipped []SkippedEntry
}

// ExistingEntry is an entry that repeats an earlier submission.
type ExistingEntry struct {
	ID ID
	// Status is StatusPending, StatusDead, StatusAcknowledged, StatusDropped, or StatusExpired.
	Status StatusKind
}

// SkippedEntry is an entry that was not stored, because a waiting record will do its work.
type SkippedEntry struct {
	ID ID
	// WaitingID is that record, which can be an earlier entry of the same batch. If several qualify,
	// it is a ready one, or else the one that is due first.
	WaitingID ID
	// DueAt is when that record is due. It is zero if the record is ready or blocked. A blocked one
	// also waits for the records before it in its key, which can be due much later or be dead. If you
	// cannot wait that long for a record without a SerialKey, call RetryNow with WaitingID.
	DueAt time.Time
}

// ReleaseResult says whether this call gave the attempt back. With an error, only Decision is set.
type ReleaseResult struct {
	Decision Decision
	// Canceled means that a Cancel came before the attempt ended, so the record does not run again.
	Canceled bool
}

// CancelResult says what one Cancel did. With an error, only Decision is set.
type CancelResult struct {
	Decision Decision
	// Held is true if a caller holds the record, so that it ends only when that caller reports the
	// attempt or the session ends.
	Held bool
}

// FailRequest reports the failure of one current attempt.
type FailRequest struct {
	Token Token
	// Err must not be nil. The store keeps at most 900 bytes of its text.
	Err error
	// Final makes the record dead even if attempts remain. An Err from worker.Final does not.
	Final bool
}

// FailResult describes a failure that the store recorded. With an error, only Decision is set.
type FailResult struct {
	Decision Decision
	Attempt  Count
	Dead     bool
	// RetryAt is zero when Dead or Canceled is set.
	RetryAt time.Time
	// Canceled means that a Cancel came before the attempt ended, so the record does not run again.
	// Dead is then false.
	Canceled bool
}

// SnoozeRequest puts off one current attempt.
type SnoozeRequest struct {
	Token Token
	// Delay must not be negative. Zero makes the record due at once.
	Delay time.Duration
}

// SnoozeResult describes a snooze that the store recorded. With an error, only Decision is set.
type SnoozeResult struct {
	Decision Decision
	// DueAt is zero when Canceled is set.
	DueAt time.Time
	// Canceled means that a Cancel came before the attempt ended, so the record does not run again.
	Canceled bool
}

// RecordState describes a pending record.
type RecordState uint8

const (
	// RecordUnknown is never returned with a nil error.
	RecordUnknown RecordState = iota
	// RecordReady can be delivered or is held, whether or not it ever failed.
	RecordReady
	// RecordScheduled waits for its due time, after a failure or a snooze, or before its first
	// delivery.
	RecordScheduled
	// RecordDead is not delivered again unless RetryNow makes it ready. It expires
	// after RetryConfig.DeadRetention.
	RecordDead
	// RecordBlocked waits until the records before it with the same Entry.SerialKey have finished or
	// have freed the key. It then becomes ready, or scheduled if its Entry.RunAt is still ahead. A
	// record that RetryNow put back into the line of its key can be blocked too. It has failed
	// attempts, does not expire, and does not wait for its RunAt again.
	RecordBlocked
)

// String returns the state name or RecordState(n) for an undeclared value.
func (s RecordState) String() string {
	switch s {
	case RecordUnknown:
		return "unknown"
	case RecordReady:
		return "ready"
	case RecordScheduled:
		return "scheduled"
	case RecordDead:
		return "dead"
	case RecordBlocked:
		return "blocked"
	default:
		return "RecordState(" + strconv.Itoa(int(s)) + ")"
	}
}

// Record describes a pending record and its attempts.
type Record struct {
	ID    ID
	State RecordState
	// Codec is that of the entry. For a job of a typed handler, it names the kind.
	Codec string
	// Held is true from the moment at which Receive takes the record until the result of the
	// attempt is stored. State is then RecordReady.
	Held bool
	// HeldSince is that moment, or zero unless the record is held.
	HeldSince time.Time
	// Canceled is true once Cancel has stored a request for a held record. The record ends when its
	// holder reports the attempt. In a session that needs maintenance, it ends at the next Open
	// instead, also if its holder has reported.
	Canceled bool
	// Blocking is true if other records of the same Entry.SerialKey wait for this one, and it waits
	// for none.
	Blocking bool
	// FreeSerialKeyWhenDead is that of the first accepted submission, and false without a serial
	// key. A dead record with it has freed its key and holds nothing back.
	FreeSerialKeyWhenDead bool
	// StopsKey is true for a dead record that has a serial key and does not free it, also if no other
	// record waits yet. StoreInfo.StoppedKeys counts these records.
	StopsKey bool
	// Priority and LimitName are those of the first accepted submission.
	Priority       Priority
	LimitName      string
	FailedAttempts Count
	// MaxAttempts is the effective maximum in this session. FailedAttempts can be larger.
	MaxAttempts Count
	// AcceptedAt is when the queue first accepted the record.
	AcceptedAt time.Time
	// RunAt is the Entry.RunAt of the first accepted submission, rounded up to a millisecond, or zero
	// without one. Nothing changes it. DueAt is when the record runs next.
	RunAt time.Time
	// FailedAt is zero if no attempt failed.
	FailedAt time.Time
	// ReadyAt is when the record became ready. It is zero unless the record is ready.
	ReadyAt time.Time
	// DueAt is zero unless the record is scheduled.
	DueAt time.Time
	// DeadAt is zero unless the record is dead. RetryConfig.DeadRetention starts then.
	DeadAt time.Time
	// LastError is "attempt interrupted" if the session ended before the attempt did, and
	// "error text not stored: database full" if the database had no room for the text.
	LastError string
}

// RecordList names one of the lists of pending records. [Queue.ListRecords] describes their order.
type RecordList uint8

// The hash of a cursor covers the number of its list, so a number must not get another meaning.
const (
	// ListUnknown is the zero value, which no query can use.
	ListUnknown RecordList = iota
	// ListReady has the ready records that no caller holds.
	ListReady
	// ListHeld has the records that callers hold.
	ListHeld
	// ListScheduled has all scheduled records.
	ListScheduled
	// ListRetrying has the scheduled records with a failed attempt.
	ListRetrying
	// ListDead has the records without attempts left.
	ListDead
	// ListBlocked has the records that wait for an earlier one of the same Entry.SerialKey.
	ListBlocked
)

// String returns the list name, or RecordList(n) for an undeclared value n.
func (l RecordList) String() string {
	switch l {
	case ListUnknown:
		return "unknown"
	case ListReady:
		return "ready"
	case ListHeld:
		return "held"
	case ListScheduled:
		return "scheduled"
	case ListRetrying:
		return "retrying"
	case ListDead:
		return "dead"
	case ListBlocked:
		return "blocked"
	default:
		return "RecordList(" + strconv.Itoa(int(l)) + ")"
	}
}

// RecordQuery selects the records of one list and a page of it.
type RecordQuery struct {
	// List must be set.
	List RecordList
	// Codec selects only records with this codec. Empty means all of them, so no query selects only
	// those with an empty codec.
	Codec string
	// After is RecordPage.Next of the previous page. The zero Cursor starts the list.
	After Cursor
	// Limit is the most records in a page, at most 256. Zero means 256. A page never has more than fit
	// in a quarter of RuntimeConfig.Ordinary.Retained with the largest codec, but at least 1.
	Limit int
}

// RecordPage is one page of a list.
type RecordPage struct {
	// Records can be short or empty although more records follow.
	Records []Record
	// Next continues the list. Only a zero Next ends it.
	Next Cursor
}

// Cursor is a place in the list of one [RecordQuery]. It is opaque text that fits into a URL as it
// is. It works only with the same List and Codec, but any Limit. It belongs to one
// store, and for ListHeld to one session. [Queue.ListRecords] refuses any other.
type Cursor string

// Payload is the beginning of the payload of a pending record.
type Payload struct {
	Codec string
	Data  []byte
	// Size is the length of the whole payload.
	Size Bytes
}

// StatusKind describes the committed state of an ID.
type StatusKind uint8

const (
	// StatusUnknown never appears in a successful Lookup.
	StatusUnknown StatusKind = iota
	// StatusAbsent has no receipt and is above any retirement floor. It can also be finished work
	// whose receipt was removed after Config.ReceiptRetention, 7 days by default, or an entry that was
	// skipped because of Entry.SkipIfWaiting.
	StatusAbsent
	// StatusPending is accepted work that remains an obligation, including scheduled and blocked
	// work. LookupRecord tells them apart.
	StatusPending
	// StatusAcknowledged is retained completed work. It, StatusDropped, and StatusExpired last
	// until the ID is retired or Config.ReceiptRetention ends.
	StatusAcknowledged
	// StatusRetired is at or below the producer's retirement floor.
	StatusRetired
	// StatusDead is failed work that is not delivered again unless RetryNow makes it ready. It stays
	// pending until the caller acts or RetryConfig.DeadRetention ends.
	StatusDead
	// StatusDropped is work that someone gave up on with Drop or Cancel. Its payload is gone. After a
	// Cancel, a caller can have held it, so its effect can have happened.
	StatusDropped
	// StatusExpired is dead work that the queue gave up on after RetryConfig.DeadRetention. Its
	// payload is gone.
	StatusExpired
)

// String returns the status name or StatusKind(n) for an undeclared value.
func (s StatusKind) String() string {
	switch s {
	case StatusUnknown:
		return "unknown"
	case StatusAbsent:
		return "absent"
	case StatusPending:
		return "pending"
	case StatusAcknowledged:
		return "acknowledged"
	case StatusRetired:
		return "retired"
	case StatusDead:
		return "dead"
	case StatusDropped:
		return "dropped"
	case StatusExpired:
		return "expired"
	default:
		return "StatusKind(" + strconv.Itoa(int(s)) + ")"
	}
}

// Status is a payload-free snapshot. HasRetirement distinguishes no floor from zero.
type Status struct {
	ID             ID
	Kind           StatusKind
	HasRetirement  bool
	RetiredThrough uint64
	// AcceptedAt is when the queue first accepted the record. It is zero for an absent or retired ID.
	AcceptedAt time.Time
	// FinishedAt is when the record was acknowledged, dropped, or expired. It is zero for any other
	// Kind. Both times come from the wall clock, so after a clock step their difference can be wrong
	// or negative.
	FinishedAt time.Time
}

// Delivery owns detached application bytes and one attempt. Ack only established
// success, or stop processing before Fail, Snooze, or Release. Application retention after
// transfer is outside queue memory budgets.
type Delivery struct {
	ID      ID
	Codec   string
	Payload []byte
	Token   Token
	// Attempt starts at 1.
	Attempt Count
	// MaxAttempts is the effective maximum in this session. Attempt can be larger after RetryNow or
	// a lowered maximum, and the record is then dead if this attempt fails.
	MaxAttempts Count
	// ReadyAt is Record.ReadyAt, when the record became ready: when it was accepted, due,
	// unblocked, or retried with RetryNow. A Release does not change it.
	ReadyAt time.Time
	// RunAt is Record.RunAt, the time for which the record was planned, or zero without one. It is
	// the same in every attempt. After RetryNow, it can still be ahead.
	RunAt time.Time

	// canceled is not exported, because encoding/json and slog cannot encode a channel.
	canceled chan struct{}
}

// Canceled returns a channel that closes once [Queue.Cancel] has stored its request for the record.
// Stop the work then, and report the attempt as usual. It stays open if the attempt ends in any
// other way. It is nil for a zero Delivery.
func (d Delivery) Canceled() <-chan struct{} { return d.canceled }
