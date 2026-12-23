// Package durable stores bounded work in SQLite WAL for delivery across process restarts.
// Applications own encoding, workers, and external effects. The queue supplies stable
// occurrence IDs, atomic submission and acknowledgement batches, fenced attempts, and, on
// sqlite-wal-v2, delayed work and retries. It does not provide exactly-once external effects.
// The package durable/worker runs concurrent handlers on a queue and reports their results.
// See the repository guide durable/external-effects.md for atomic destination
// receipts, durable HTTP idempotency, source outboxes, and runnable examples.
//
// Configure explicit [DurablePolicy] limits, then obtain runtime settings with
// [DefaultRuntime]. The zero [Config] is invalid. [Synchronized], the default durability,
// uses SQLite FULL. [ProcessCrash] uses NORMAL, which permits recent successful mutations to
// roll back after OS crash or power loss.
// Open requires matching persisted policy. Change durability only while offline with
// [ChangeDurability]. Select sqlite-wal-v2 explicitly for expanded durable limits and retries.
// Profile identifies storage format, policy defines persistent capacities, and runtime settings
// define resources for one Open. Historical qualification covers only its measured configurations.
// [Resize] changes complete policy offline and can migrate v1 to v2, with no downgrade.
// It uses FULL and needs temporary disk headroom during migration. Shrink must fit physical
// pages as well as logical usage. Acknowledged history prevents payload/codec limit reductions
// until coordinated retirement and cleanup. Reconcile Unknown Resize through [Inspect] and
// retry the identical request while quiescent. An error never establishes the new policy.
// SQLiteConfig.WALRefusal defaults to 64 MiB, including its explicit zero value.
// An observation above it irreversibly stops mutations and new delivery for that session.
// A crossing commit keeps its Applied result. Healthy [Queue.Lookup], [Queue.LookupAttempts],
// [Queue.ListFailures], and [Queue.Release] remain available.
// The envelope is not a hard file-size cap. See PROFILE.md for measured resource evidence
// and deployment qualification limits.
//
// Keep the same [ID], codec, and payload when retrying a source occurrence. Inputs remain
// caller-owned and must stay unchanged during a call. The queue copies admitted input, so
// callers may reuse it after return, including after [Unknown]. An Unknown mutation may
// still execute or may have committed. Reconcile IDs through healthy ordered [Queue.Lookup],
// or stop and join workers, close the queue, and use [Inspect]. An error never means Absent.
//
// [Queue.Receive] transfers detached bytes and one attempt per ID. Ack only established
// external success. On an uncertain Ack, reconcile before repeating the effect. There are
// no visibility leases. Stop using an attempt before [Queue.Fail], [Queue.Snooze], or
// [Queue.Release] permits redelivery. Tokens fence queue operations, not external effects in
// old workers.
//
// On sqlite-wal-v2, [Queue.Fail] counts a failed attempt. The record then waits for the delay
// that [RetryConfig] chooses, or becomes dead if no attempts remain. [Queue.Release] gives an
// attempt back without counting it, and [Queue.Snooze] also makes the record wait. The next
// [Open] counts an attempt that was still held when the session ended. Dead records keep using
// capacity. Find them with [Queue.ListFailures], then call [Queue.RetryNow] or [Queue.Drop].
// After 7 days, or RetryConfig.DeadRetention, a dead record becomes [Expired], and its payload
// cannot be recovered. A negative period keeps dead records. Drop also withdraws a ready or
// scheduled record that no caller holds. sqlite-wal-v1 counts no attempts and has no delays.
//
// Stop sources and admission to drain. A drain waits for scheduled retries, but not for dead
// records or for scheduled records that never failed and are not due yet. Keep Ack service alive
// until workers and their terminal callbacks finish, then close the queue. For an interrupted
// service, stop delivery, cancel and join workers, release their unfinished attempts, then
// close. [Queue.Close] does not complete pending work. Its deadline requests abort and still
// joins resources. Stuck kernel I/O can delay return.
// Closure reports explicit synchronization failures and errors returned by owned resources.
// SQLite suppresses some native destructor errors. Cancellation can also hide a concurrent
// SQL failure inside the driver, so cancellation alone does not establish storage health.
//
// The receipts of acknowledged, dropped, and expired records consume capacity until
// [Queue.RetireThrough] and bounded cleanup, or until Config.ReceiptRetention ends. That period
// must exceed the longest outage plus the time after which a source can repeat a submission, or
// finished work can run twice.
// Retirement also retires holes and must be coordinated with source retries. Producers
// with a floor consume lifetime capacity. [Maintain] reclaims available physical pages offline,
// without removing logical obligations or promising future Ack capacity. Preserve the database and
// surviving WAL together. Never delete WAL to recover from an error. Copy them for a backup only
// while the queue is closed. Restore both from the same moment, while no process uses the queue,
// and remove all old files first, including LOCK. Open a restored store first with a negative
// RetryConfig.DeadRetention and a Config.ReceiptRetention of zero. Otherwise, dead
// records can expire and receipts can disappear at once, and finished work can run twice.
//
// The queue keeps part of DatabaseLimit in reserve to finish the work it has. New records and
// producers that do not fit in the rest return [ErrCapacity], and the session continues.
//
// Bound concurrent callers separately from command and delivery budgets. Waiting calls can
// retain old queue-created notification channels, plus caller stacks, contexts, and runtime
// wait state. A caller waiting in [Queue.Fail] can also hold up to 900 bytes of error text.
// Those live objects are outside the fixed queue-retained budgets. Queue counters
// do not bound total process memory or caller-retained deliveries.
//
// Caller-created input, configuration, and error graphs retained through references also need
// application provision. Abort retains its full cause for Wait and errors.Is/errors.As.
// Error-reporting graphs and formatting are outside working-storage budgets, including
// queue-created diagnostic message copies. Fault/Abort reporting needs application headroom.
// Snapshot retains at most 256 detail bytes, but preparing that detail can allocate more.
//
// Open and offline calls limit directory input and its absolute form to 4095 bytes each, and
// its resolved form to 490 bytes, because SQLite limits the length of the database path.
// Longer paths return [ErrInvalidInput]. Relative and symlink aliases
// remain supported. Filesystem normalization and resolution temporaries, including those
// allocated by queue-invoked library calls, need separate startup/backend memory provision.
// This phase precedes logical validation and active pools. Symlink traversal scratch is
// not bounded by the input limit. Retained canonical paths and DSNs count as fixed storage.
//
// The implementation requires cgo and a C compiler with pinned bundled SQLite. Its support
// scope is Linux on local ext4 and macOS on local APFS, on amd64 or arm64, with private directory
// ownership and storage that honors synchronization. Network filesystems and Windows-mounted WSL
// paths are outside that scope. On other operating systems and architectures, [Open] returns
// [ErrUnsupported], but it does not check the filesystem. Without cgo, the package does not
// compile. Memory and software qualification covered only Linux amd64, and no platform has physical
// power-loss qualification. On macOS, [Synchronized] commits are slower because each flushes the
// drive cache.
package durable
