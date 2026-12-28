// Package durable is a job queue for one process that keeps its records in a SQLite database, so
// they survive a restart. Delivery is at least once, so external effects must be safe to repeat.
// The guide durable/README.md in the repository has a complete program and the terms, and it links
// to the guides for operating a store, for your own loop, and for effects that are safe to repeat.
//
// # Getting started
//
// To run typed jobs, start with the package durable/jobs, which chooses the IDs and the encoding.
// Use this package directly for your own bytes and IDs, and for the operation of a store.
//
// Call [Open]. The zero [Config] is a good start. A field of [Policy] that is zero means the stored
// value, or a default for a new store. The policy and the [Durability] are stored, and a later Open
// that sets other values fails. The runtime settings have defaults too. To change some, start from
// [DefaultRuntime]. Submit records with [Queue.SubmitBatch], and process them with the package
// durable/worker, or in a loop of your own with [Queue.Receive]. To submit a record in the
// transaction of a change in your own database, use durable/outbox.
//
// Keep the same [ID], codec, and payload when you submit a record again. After a result of
// [Unknown], the change may still happen or may be stored. While the session runs, find out with
// [Queue.Lookup] after a submission or an Ack, and with [Queue.LookupRecord] after [Queue.Fail] or
// [Queue.RetryNow]. Repeat a Release, Snooze, Drop, Cancel, or RetireThrough with a context that
// has not ended, and also a submission with Entry.SkipIfWaiting, because Lookup does not know
// skipped entries. If the session has stopped, close the queue, and use [Inspect] or open it again.
// An error never means that a record is absent.
//
// Later releases can add fields to the exported structs, so name the fields in literals and do not
// compare results with ==.
//
// # Delivery and retries
//
// Call [Queue.AckBatch] only for work whose effect succeeded. After a failed Ack, find out what
// happened before you repeat the effect. An attempt has no time limit. Stop using it before
// [Queue.Fail], [Queue.Snooze], or [Queue.Release], because another attempt can then start. A
// [Token] protects the queue from an old worker, but not the destination.
//
// Fail counts a failed attempt. The record then waits for the delay that [RetryConfig] chooses, or
// becomes dead if no attempts remain. Release gives an attempt back without counting it, and Snooze
// also makes the record wait. The next Open counts an attempt that was still held when the session
// ended.
//
// A dead record keeps using capacity until [Queue.RetryNow] or [Queue.Drop], or until it expires
// after RetryConfig.DeadRetention, 7 days by default. Its payload is then gone for good. Drop also
// withdraws any other pending record that no caller holds. [Queue.Cancel] does the same, and it
// also stops a record that a caller holds. The holder learns of it from [Delivery.Canceled], and
// the record does not run again.
//
// To find out why a record does not run, call [Queue.Explain]. [Queue.Records] lists the pending
// records of one state, and [Queue.ReadPayload] returns the payload of one.
//
// Records with the same Entry.SerialKey run one at a time, in the order in which the queue accepted
// them. A dead record stops its key until it is retried and acknowledged, is dropped, or expires.
// With Entry.FreeSerialKeyWhenDead, it frees the key instead, and the next record runs.
// StoreInfo.StoppedKeys counts the stopped keys.
//
// With [Synchronized], a record starts only after the end of the one before it is safe from a power
// loss. With [ProcessCrash], a power loss can undo recent Acks, so a record can run again after the
// next one of its key ran. A restored backup does the same with both settings.
//
// Entry.Priority puts urgent records before others. The others still get one delivery in ten, so no
// priority starves another.
//
// Entry.LimitName names a [Limit] of Config.Limits, which bounds how often and how many records
// with the name start, such as for the calls of one API. Other records do not wait for them.
// Records whose limit is missing from the configuration are held back. [Queue.Limits] shows the
// limits.
//
// With Entry.SkipIfWaiting, the queue skips an entry if an equal record already waits, so that many
// changes of one thing need one record. Read the comment of that field first, because its handlers
// must read the current state in every attempt and must not use Delivery.ID as an idempotency key.
//
// # Shutdown
//
// To drain the queue, stop the sources, call [Queue.StopAdmission], and process records until
// Receive returns [ErrDrained]. A drain waits for scheduled retries and for records whose limit
// allows them to start later, but not for records whose limit is not configured, for dead records,
// for scheduled records that never failed and are not due yet, or for records blocked behind one of
// those, except behind a dead record whose period has ended. To stop at once, call
// [Queue.StopDelivery], cancel and join the workers, and release their unfinished attempts. Give
// Release a context that the stop does not cancel, because it releases nothing with an ended one.
//
// Call [Queue.Close] only after all workers have returned. Close does not complete pending work.
//
// # Capacity and receipts
//
// Each record keeps a receipt after it has finished, so that a repeated submission changes nothing.
// The queue removes it after Config.ReceiptRetention, 7 days by default. An ID that is submitted
// again after that runs again, so the period must exceed the longest outage plus the time after
// which a source can repeat a submission. Until then, or until [Queue.RetireThrough], receipts
// count toward MaxReceipts, which must therefore hold those of the whole period.
//
// The store keeps both periods, and a Config that leaves one at zero does not change it. Set
// Config.PauseRetention in tools, so that nothing goes because of its age. The periods still run
// during a pause.
//
// Submissions that do not fit return [ErrCapacity], and the session continues. A WAL above
// SQLiteConfig.WALRefusal or a blocked checkpoint stops delivery and all changes except Release, so
// also Acks, until the queue is closed and opened again.
//
// # Durability
//
// With [Synchronized], the default, operations that returned [Applied] survive a power loss if the
// storage honors sync. The start or the release of an attempt can still be undone. With
// [ProcessCrash], an OS crash or a power loss can undo recent operations, without a limit on how
// many.
//
// A store has the format sqlite-wal-v1. Back it up before you open it with a later release of this
// package. That release may add to the store, and an older one then returns [ErrUnsupported], so
// upgrade every program that uses the store together.
//
// Never delete the WAL to recover from an error. For a backup, copy the database and its WAL only
// while the queue is closed. To restore, stop every process that uses the queue, remove all old
// files, including LOCK, and copy the database and, if the backup has one, its WAL, both from the
// same moment. Open the restored store first with Config.PauseRetention. Otherwise, dead records
// can expire and receipts can disappear at once, and finished work can run twice.
//
// [Maintain], [Resize], and [ChangeDurability] change a store while the queue is closed.
//
// # Platforms
//
// The package needs cgo and a C compiler. It supports Linux on local ext4 and macOS on local APFS,
// on amd64 or arm64, with a private directory and storage that honors sync. On other operating
// systems and architectures, Open returns [ErrUnsupported], but it does not check the filesystem.
//
// Without cgo, the package does not compile, whatever the platform. The errors name identifiers of
// sqlite3, such as "undefined: sqlite3.Error". Cross-compiling turns cgo off, so set CGO_ENABLED=1
// and CC to a C compiler for the target.
//
// Tests qualified only Linux amd64, and no platform has been tested with a physical power loss.
// See durable/PROFILE.md for the measurements.
package durable
