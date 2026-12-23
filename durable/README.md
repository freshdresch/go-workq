# Durable work queue

`durable` stores bounded work in SQLite WAL across application restarts. Applications own encoding, source IDs, and external effects. With the `sqlite-wal-v2` format, the queue also [retries failed work](#retry-failed-work) after a delay, [runs work later](#run-work-later), and can [remove old receipts](#remove-receipts-automatically) on its own. The queue has no exactly-once external-effect guarantee. A destination needs idempotency keyed by the source ID or participation in an application transaction.

For cooperating destinations, see [applying external effects](external-effects.md). The guide connects atomic receipts, durable HTTP idempotency, source outboxes, and recovery to runnable examples.

The implementation recognizes `sqlite-wal-v1` and `sqlite-wal-v2` storage formats. The historical v1 configuration used a 64 MiB WAL refusal threshold. Its finite software qualification, production comparison, and independent library review completed on November 3, 2026, for the tested Linux amd64 build on WSL2 local ext4. The [profile manifest](PROFILE.md) records the qualification scope and initial deployment provision. The [benchmark report](../benchmark/workq/durable.md) records resource and performance measurements.

## Process records

`worker.Run` receives records, calls a handler for each one, and reports the result to the queue. It needs the `sqlite-wal-v2` format. This function runs 16 handlers at a time. `send` and `errRejected` stand for the application's own effect and for an error that no retry can fix:

```go
import (
    "context"
    "errors"
    "log/slog"
    "time"

    "github.com/freshdresch/go-workq/durable"
    "github.com/freshdresch/go-workq/durable/worker"
)

func process(ctx context.Context, queue *durable.Queue) error {
    return worker.Run(ctx, queue, worker.Config{
        Workers:     16,
        Timeout:     time.Minute,
        StopTimeout: 20 * time.Second,
        Handler: func(ctx context.Context, delivery durable.Delivery) error {
            err := send(ctx, delivery.ID, delivery.Payload)
            if errors.Is(err, errRejected) {
                return worker.Final(err)
            }
            return err
        },
        OnFailure: func(ctx context.Context, failure worker.Failure) {
            slog.WarnContext(
                ctx, "record failed",
                "sequence", failure.Delivery.ID.Sequence,
                "err", failure.Err,
                "dead", failure.Result.Dead,
                "released", failure.Released,
            )
        },
    })
}
```

**A handler can run again after its effect succeeded, such as after a crash before the Ack.** Give the destination the record's ID as an idempotency key, as [applying external effects](external-effects.md) describes. `Run` settles the record, so the delivery that a handler gets has no `Token`.

The first row that applies decides what happens to the record:

| The handler | The record |
| --- | --- |
| returned nil | is acknowledged, even if the handler's context had ended |
| panicked | failed this attempt, with a `*worker.PanicError` |
| returned an error that wraps `worker.Final` | is dead, even if attempts remain |
| returned an error that wraps `worker.Snooze` | waits for the given delay, and the attempt does not count |
| returned an error after a stop had canceled its context | is [released](#stop-the-workers), so it is ready again and the attempt does not count |
| returned any other error | failed this attempt, and [waits for a retry or is dead](#retry-failed-work) |

After a panic, the process continues, so data that handlers share can be damaged. To stop instead, cancel `ctx` from `OnFailure`, let `Run` return, and exit. The queue stores the text of an error or a panic value, which can hold sensitive data. If a method of the error or the retry policy panics, the record is dead at once, and `HandlerErr` in the `*worker.PanicError` holds the original error. `OnFailure` does not see attempts that the end of a session interrupted. `ListFailures` finds those.

The context of a handler ends after `Timeout`. If the handler then returns an ordinary error, the attempt failed, so a record that always takes too long becomes dead. The context also ends when the handler returns. Work that must outlive the handler needs a context of its own.

The queue's `Delivery` limits can keep some workers idle. `Delivery.Items` is the most records that can be loaded at once, 256 by default. `Delivery.Retained` limits their memory, 4 MiB by default, and counts about twice the size of each payload. With the defaults and payloads of 64 KiB, 31 of 200 workers were busy. For many workers or large payloads, raise both in the `RuntimeConfig`.

### Stop the workers

To stop, cancel `ctx`. `Run` then takes no new records and waits for the running handlers. After `StopTimeout`, it cancels their contexts with the cause `worker.ErrStopping`. Without a `StopTimeout`, it waits for as long as they run. `StopDelivery` does the same as canceling `ctx`. **Close the queue only after `Run` returns.** Pass a new context to `Close`, because a canceled one, such as the `ctx` that stopped `Run`, can abort the queue. Only a stop by `ctx` or `StopDelivery`, or [maintenance](#retirement-and-offline-operations), releases an interrupted attempt. If `Close`, `Abort`, or a fault ends the session first, the queue refuses the release, and the next `Open` counts the attempt as failed.

- **Set `StopTimeout` longer than a handler normally takes.** An attempt that a stop cancels does not count, so work that is canceled at every restart never finishes and never becomes dead.
- Return from the handler when its context ends. `Run` cannot end a handler that ignores it, and waits for it. A retry policy that blocks also blocks `Run`.

To finish the remaining work instead, call `StopAdmission`. `Run` returns once the queue is drained. That includes scheduled retries, which can take days, but not dead records, and not records that wait after `Entry.RunAt` or a snooze, have no failed attempt, and are not due yet.

`Run` returns nil after a stop or a drain. The queue is drained only if `ctx.Err()` is nil and the channel from `DeliveryStopped` is still open. If the queue itself stops, because of `Close`, `Abort`, a fault, or maintenance, `Run` cancels the handlers at once and returns the queue's error. The returned error also holds a `*worker.ResultError` for each handler whose result the queue did not confirm. The text of the error names all of them, and `errors.As` finds only the first. Reconcile those records before you repeat their effects.

Several calls to `Run` can share a queue. Each gets any of its records, so every handler must accept every kind of record. If your handlers work on batches, [write your own loop](#write-your-own-loop).

`Snapshot().BacklogSince` is when the next record that delivery has not loaded yet became ready, or zero without one. Its age shows how far delivery is behind. Claimed records do not count, and neither do those that delivery must go back to, because they were released, retried, or came due after it had loaded later ones. For one record, `LookupAttempts` returns the same time as `ReadyAt`.

## Build and run

Use the module's Go toolchain, cgo, and a C compiler. Go and Bazel use pinned `github.com/mattn/go-sqlite3` v1.14.52 with bundled SQLite 3.53.4. The support scope is Linux on local ext4 and macOS on local APFS, on amd64 or arm64, with a private queue directory, working locks, and storage that honors sync. On other operating systems and architectures, `Open` returns ErrUnsupported. **`Open` does not check the filesystem. On an unsupported one, it can succeed and later lose data.** Without cgo, the package does not compile. Network filesystems, Windows-mounted WSL paths, and unqualified overlay/FUSE filesystems are outside that scope. Do not put the queue into a folder that iCloud Drive or another sync client manages, such as `Documents` on many Macs, because the client can copy the database and its WAL at different moments. The memory and software qualification covered only Linux amd64. Physical power-loss qualification has not run on any platform.

On macOS, a plain `fsync` leaves data in the drive's cache, so the queue uses `F_FULLFSYNC` for `Synchronized` commits and for checkpoints. This makes those commits slower. The [profile](PROFILE.md#dependency-build-and-deployment-scope) gives a measurement.

If the queue directory does not exist, `Open` creates it with mode 0700. It does not create the parent directory, and returns ErrStorage if that is missing. Only one owner at a time can have a directory open. Any other `Open` returns ErrInUse, also in the same process.

The queue directory must contain only the queue's own files, except that the queue ignores a regular file named `.DS_Store`, which the macOS Finder writes into folders that a person opens.

If a crash, a canceled context, or a second process interrupts the first `Open` of a directory, the next `Open` finishes the job. `Open` first writes `creating` into `LOCK`. It then builds a new database under the name `new.sqlite3`, and gives it the name `queue.sqlite3` with a hard link when it is complete. Before the link, the next `Open` starts again, also with another policy. After it, the store exists and keeps its policy. Files with the temporary name never hold a record, and they are the only queue files that `Open` deletes. On a file system without hard links, `Open` cannot create a queue and returns an error.

Before `Open` returns, it writes `created` into `LOCK`. If `queue.sqlite3` is missing after that, `Open` returns ErrStorage, because a new database would hide the loss. To start over with an empty queue, delete the whole directory. An earlier build left `LOCK` empty. If `queue.sqlite3` of such a store disappears after a clean close, `Open` creates a new store. To protect it, open the store once with this build, which writes the mark.

Do not remove, replace, or hard-link the files of a running queue, because records can then disappear without an error.

A backup is a copy of the files while the queue is closed. Close the queue, and then copy `queue.sqlite3` and, if it exists, `queue.sqlite3-wal`. No process may open the queue during the copy. Copying the files of an open queue is not supported.

**Do not open a restored store with your normal `DeadRetention` and `ReceiptRetention` first.** Both periods also ran while the backup lay on disk. The queue can then expire dead records at once, which deletes their payloads for good. It can also remove the receipts of finished work, which can then run twice. This can happen even with a recent backup, because each period starts when a record died or finished, not when you made the backup.

A restore also brings back the past. Records submitted after the backup are missing, and work that finished after it runs again, so its effects must be safe to repeat.

To restore a backup:

1. Stop every process that opens the queue.
2. Use an empty directory, or remove all old files from it, including `LOCK`.
3. Copy `queue.sqlite3` and, if the backup has one, `queue.sqlite3-wal` into the directory. The backup does not need `LOCK`.
4. Open the store with a negative `Config.Retry.DeadRetention` and a `Config.ReceiptRetention` of zero, and keep the rest of the configuration the same. For a `sqlite-wal-v1` store, leave both at zero, because that format has neither period. Call `Open` before any offline operation, because those refuse a directory without `LOCK`.
5. Retry or drop the dead records, and reconcile the source with the queue.
6. Close the store, and reopen it with the normal settings.

Both files must come from the same moment, because the newest records can be only in the WAL. If a WAL from another moment or another store lies beside the database, SQLite applies it and can replace the records in the database, and `Open` cannot notice this.

`Open` can notice a lost WAL only until the first checkpoint, and only if `LOCK` does not hold `creating`. It then returns ErrStorage, also if the first commit in the WAL is damaged. After a checkpoint, `queue.sqlite3` is a valid older store without its WAL. If the WAL is damaged after its first commit, SQLite drops the damaged part and everything after it, so later records disappear without an error.

If an existing store is not valid, or if its policy does not match, `Open` and the offline operations return an error and keep every file as it was. They can add an empty `queue.sqlite3-wal` and a `queue.sqlite3-shm` where those files were missing.

If `Open` refuses a directory because of `queue.sqlite3-journal`, do not delete that file, because it can hold what is needed to undo an unfinished change to the database. Stop every process that uses the directory, and run `sqlite3 queue.sqlite3 'PRAGMA journal_mode=WAL'` in it, which undoes the change and removes the file.

`Inspect`, `Resize`, `Maintain`, and `ChangeDurability` never create a store or finish a creation. They return ErrStorage and name the missing file for a directory without `queue.sqlite3` or without `LOCK`.

From the repository root, choose a new private directory on local ext4 or APFS:

```sh
go run ./examples/durable -directory /path/on/local/disk/demo-queue
bazelisk run //examples/durable -- -directory /path/on/local/disk/demo-queue
```

Use a new directory, or one that this version of the example created. A directory from the earlier v1 example returns ErrConfigMismatch. To keep its history, migrate it with `Resize` to the policy in `exampleConfig`. A new directory has no history, so the records print again.

The [runnable example](../examples/durable/main.go) selects v2 explicitly and submits three fixed source records, prints them with `worker.Run`, and acknowledges successful writes. A failed write is tried up to three times, and when no more work remains, the command returns an error that describes each record that was not acknowledged. Repeating it uses identical IDs and bytes, so acknowledged records do not print again. A crash between printing and Ack can repeat output. Printing is a demonstration effect, not a durable destination receipt. The command cannot retry or drop a dead record, which expires after 7 days. To start over, use a new directory.

## Configure explicitly

Choose durable limits for the application, then request runtime defaults:

```go
policy := durable.DurablePolicy{
    Profile: "sqlite-wal-v2", MaxPayload: 16 << 10, MaxCodec: 64,
    MaxPendingItems: 4096, MaxPendingPayload: 16 << 20,
    MaxReceipts: 16384, MaxProducers: 256, DatabaseLimit: 1 << 30,
}
runtime, err := durable.DefaultRuntime(policy)
if err != nil {
    return err
}
queue, err := durable.Open(ctx, directory, durable.Config{
    Policy: policy, Durability: durable.Synchronized, Runtime: runtime,
})
```

`sqlite-wal-v1` does not allow higher limits than these and supports neither retries nor `worker.Run`, so choose it only for a store that must keep that format. The format defines storage compatibility, `DurablePolicy` defines persistent capacities, and `RuntimeConfig` defines per-open resources. Qualification describes measured workloads and does not set configuration ceilings. `DefaultRuntime` keeps default counts and raises only byte budgets needed for larger records. It is a sizing helper, not a deployment qualification.

**Decide how receipts end before you use the queue in production.** Every record keeps a receipt after it has finished, and `MaxReceipts` counts the receipts of pending and finished records together. If nothing removes them, the queue above refuses all new work after 16,384 records. Either [retire finished IDs](#retirement-and-offline-operations) with `RetireThrough`, or [set `Config.ReceiptRetention`](#remove-receipts-automatically).

If a submission would exceed `MaxPendingItems`, `MaxPendingPayload`, `MaxReceipts`, or `MaxProducers`, or if it does not fit in the database, it returns NotApplied with ErrCapacity and stores nothing. These submissions return NotApplied with ErrInvalidInput:

- a payload above `MaxPayload` or a codec above `MaxCodec`
- a batch of more than `Batches.SubmitItems` entries, 256 by default, or above `Batches.SubmitEncoded` bytes, at least 2 MiB by default
- a batch that contains the same ID twice

A record larger than about the WAL refusal threshold, 64 MiB by default, can commit and then stop the session from accepting or delivering more work. If the application submits such records, raise `runtime.SQLite.WALRefusal` first.

These numbers are logical ceilings. The [profile manifest](PROFILE.md) gives separate initial process-memory and disk provision recommendations. Zero `Config` is invalid. Runtime zero fields do not request defaults, with two exceptions. A zero `SQLite.WALRefusal` selects 64 MiB, and `DefaultRuntime` returns that value explicitly. Set `runtime.SQLite.WALRefusal` to choose another positive threshold greater than `CheckpointTrigger`. A zero `Group.MaxDelay` is the default and selects a short wait for more commands. Runtime tuning, `Config.Retry`, and `Config.ReceiptRetention` may change on reopen within supported relations. Persisted logical policy and durability must match exactly.

`Synchronized` is the zero/default durability and uses FULL. Applied mutations survive application and system crashes under the storage assumptions. `ProcessCrash` explicitly selects NORMAL. Recent Applied mutations, such as submissions, Acks, failures, and retirement floors, can disappear after OS crash or power loss. There is no bounded loss window. NORMAL retains atomic batches and application-crash recovery. Initialization, token epochs, and the recovery of interrupted attempts use FULL in both modes. The records of started and released attempts and the moves of due records use NORMAL in both modes, so a power loss can undo one. A record whose move is undone is still scheduled and due.

The main database cap excludes WAL and filesystem overhead. The checkpoint trigger permits one group's overshoot and is not a hard WAL cap. An observed WAL length above the effective `WALRefusal` irreversibly stops new delivery and unstarted mutations for the session. A crossing commit remains Applied, and healthy Lookup, LookupAttempts, ListFailures, and Release remain available. SQLite cache and mmap settings are not total-memory limits. Caller inputs, worker allocations, retained delivery bytes, native SQLite allocations, and runtime overhead require separate provision. There is no hard RSS promise.

The queue keeps part of `DatabaseLimit` in reserve to finish the work it has: 32 pages of 4,096 bytes, plus 448 bytes for each pending record, plus 64 bytes for each producer. A producer with a retirement floor is permanent. `Config.ReceiptRetention` removes a producer without a floor together with its last receipt. Without that setting, every producer is permanent. New records must also leave room for error texts: 1,024 bytes for each pending record, but at most 1/16 of the limit. If a submission does not fit, it returns ErrCapacity, and so does `RetireThrough` for an unknown producer. If the payload and codec bytes of the new records are already too large, the queue refuses the submission before it writes anything. The session continues, and submissions succeed again once finished work has freed enough pages. `Snapshot().Store` shows the counts, `PageCount`, and `FreePages`, which tell you which limit you reached. A submission that is too large for an empty store gets ErrCapacity every time, and a limit below about 200 KiB accepts no records.

When little more than the reserve is left, Fail stores the text `error text not stored: database full` instead of the error text. The failure itself is always recorded.

If a mutation needs a page and none is left, it returns NotApplied with ErrStorage, and the session stops. Open also returns ErrStorage if it has no room to reschedule interrupted attempts. This can happen to a store that an earlier build filled or that `Resize` left without room. The reserve is a margin based on measurements, so an unusual order of operations can also use it up. The reserve does not set aside disk space, so a full disk also stops the session. To recover from a full database, close the queue, call `Resize` with a larger `DatabaseLimit`, and reopen with the new policy.

Concurrent callers need an application limit. Waiting calls can retain old queue-created change notification channels, plus caller stacks, contexts, and runtime wait state. A caller waiting in Fail can also hold up to 900 bytes of error text. The queue roots one current notification generation, but paused callers can keep distinct closed generations live. These live caller-lifetime objects are outside the fixed queue-retained budgets. A channel measured 112 bytes on Go 1.27.3 linux/amd64. That measurement is build-specific. Queue counters do not bound this overhead, caller-retained deliveries, backend allocations, GC garbage, or total process memory.

Caller-created input, configuration, and error graphs can remain live through queue references. Their backing storage is outside queue-created allocation budgets. For example, Abort retains the full supplied cause so Wait and errors.Is/errors.As preserve its identity and details. Applications must bound the size and lifetime of those objects. The capped Snapshot cause detail still counts. Error-reporting graphs and formatting have the separate boundary below. Exclusion from the ledger does not mean referenced memory is free.

Working-storage budgets do not bound application Error/Is/As methods, backend diagnostics, or error-reporting graphs and formatting. Formatted wrappers can retain a queue-created copy of a diagnostic message as well as its original graph. Fault and Abort reporting can therefore exceed the working-storage allowances. Applications need process headroom for that cost. Snapshot copies at most 256 detail bytes, but preparing that copy can allocate more. This preserves full returned causes and errors.Is/errors.As behavior.

Open, Inspect, Maintain, Resize, and ChangeDurability limit directory input and its absolute form to 4095 bytes each, and its resolved form to 490 bytes, because SQLite limits the length of the database path. Longer paths return ErrInvalidInput. Relative and symlink aliases remain supported. Filesystem normalization and resolution need separate startup/backend memory provision, including temporary allocations made by queue-invoked library calls. This phase precedes logical validation and active pools. Symlink traversal scratch can exceed the input limit. Retained canonical paths and DSNs remain charged to fixed storage.

## Submit and reconcile

`SubmitBatch` stores all entries of a batch in one transaction, or none of them:

```go
result, err := queue.SubmitBatch(ctx, []durable.Entry{{
    ID:      durable.ID{Producer: producer, Sequence: sequence},
    Codec:   "order-v1",
    Payload: payload,
}})
if err != nil {
    return fmt.Errorf("submit order %d (%s): %w", sequence, result.Decision, err)
}
```

- `ID.Producer` is 16 bytes that name a source, such as a table, a stream, or a schedule. `ID.Sequence` is the position of the record in that source. Every value of both is valid.
- `Codec` is your own label for the encoding of the payload. The queue stores it and returns it with the delivery, but does not interpret it. It can be empty, and so can the payload.

**Use few producers.** Every new producer counts toward `MaxProducers`. If each record gets a producer of its own, such as a random UUID with a sequence of 1, the policy above refuses new producers with ErrCapacity after 256 records.

Recover each ID from a durable source position, or persist it before submission. Every retry must use the same producer, sequence, codec, and payload. A new ID creates a new occurrence. Keep caller-owned input unchanged during the call. The queue reserves and copies admitted input. After return, callers may reuse it even when the decision is Unknown.

| Result | Meaning |
| --- | --- |
| Applied, nil | The complete effect holds under the selected policy. Submit does not mean processed. |
| NotApplied, error | This invocation changed nothing. An earlier invocation can still exist. |
| Unknown, error | The command can still execute or may have committed. Preserve IDs and reconcile. |

Three calls show the state of the queue. `Lookup` returns the status of IDs that you know. `LookupAttempts` returns the attempts, the times, and the last error of one pending record. `Snapshot` returns cached counts for the whole queue, so use it to monitor the queue and not to reconcile an ID.

Healthy ordered `Lookup` settles earlier handoffs. It returns current state, not an invocation history. If the session faults, stop and join workers, close it, then use offline `Inspect`. An error never means Absent. Successful Inspect validates and synchronizes the recovered snapshot, including surviving WAL. It returns zero Inspection on any error. It cannot restore lost NORMAL transactions. Keep the store quiescent across multiple inspection calls.

A failed Ack does not authorize repeating the external effect. Reconcile the ID or retry the same current token in a healthy session. After reopen, receive a fresh token and consult the destination's durable idempotency record before repeating an effect.

## Write your own loop

`worker.Run` handles everything in this section for you. Write a loop of your own if your handlers work on batches, or if you use `sqlite-wal-v1`. A mistake in such a loop loses or repeats work, so start from the [batch example](../examples/batches/main.go). It receives a batch, calls the handler, and reports the result before it receives the next one. A crash therefore costs only the attempts of the batch in the handler, and a successful batch needs one Ack commit instead of one for each record. An error fails every record of a batch, so one bad record can use up the attempts of the others. To avoid that, report each record on its own if the handler can tell which one failed.

The example needs `sqlite-wal-v2`, because `Fail` is unsupported on `sqlite-wal-v1`. A loop on v1 has two choices for a failed record. It can call `Release`, which delivers the record again without a delay and without a limit on attempts. Or it can stop and report the error, and the record stays pending for the next session.

Receive returns detached bytes and a fenced token for each record. It returns at most `Delivery.ReceiveItems` records, even if you pass a larger limit. Once it acquires a record, later cancellation does not stop it. Only the owner may use the attempt. There are no visibility leases. Stop processing before Fail, Snooze, or Release permits another attempt. On v2, Receive commits the start of each attempt before it returns, and Release also writes, so a full disk can stop the session in either call. On v1, neither writes, and work that always fails remains pending until the application establishes success.

Ready records load for delivery in acceptance order, and released or retried records get a share of the loads. Each of them loads eventually, even under a backlog that never empties, but the wait grows with their number. If the next record does not fit in the free part of `Delivery.Retained`, nothing else loads until an Ack, Fail, Snooze, Release, or Drop frees enough space for it. A consumer must therefore acknowledge, fail, snooze, or release the deliveries it holds without waiting to receive more. Raise `Delivery.Retained` to hold more large records at once.

You can also join the queue with [`runner`](../runner/README.md), but it holds more records than its handlers use. A feeder goroutine calls Receive and passes the deliveries to the runner's `SubmitBatch`. That call transfers only its returned accepted prefix, including on error. The feeder releases only the unaccepted suffix after it stops using those deliveries. Accepted payloads remain with the runner until its terminal callbacks finish. While the feeder waits in `SubmitBatch`, it does not notice that the queue stopped, so another goroutine must watch `Stopping` and abort the runner. The callback acknowledges only established handler success, calls Fail for failed work, and calls Release for abandoned work. If an Ack, Fail, or Release fails, return the error from `OnTerminal`, which aborts the runner. A callback must never join its own runner. Runner success counters do not prove durable completion.

With `runner`, avoid these mistakes:

- If an abort interrupts a handler, it must return `runner.PeerCanceled(ctx)` for its records. `ctx.Err()` is an ordinary failure and costs an attempt, and `runner.WholeBatch` turns every error into one.
- The runner does not recover panics. A panic ends the process, and every record that the feeder and the runner hold loses an attempt, not only the one that caused it. Recover inside the handler.
- `Wait` and `Shutdown` return at most `ErrorLimit` failures, 16 by default, and handler failures count too. Record each result that the queue did not confirm on your own.

For graceful drain, stop sources and durable admission, process until ErrDrained, and join your workers. ErrDrained means that every remaining record is dead, or is not due yet after `Entry.RunAt` or `Snooze` and has no failed attempt. A later session delivers the waiting ones. A drain does deliver those that are already due, and it waits for scheduled retries, which can take days. To stop without waiting for them, call StopDelivery. The channel from `DeliveryStopped` closes once Receive takes no more records, for this or any other reason, so a goroutine that is not in Receive also notices the stop. For interruption, stop delivery, cancel and join your workers, and release unfinished attempts. Keep the queue open until every worker and callback has finished, then call Close.

Close needs neither pending zero nor all tokens returned. It cuts off handoffs, settles earlier commands, and joins resources. A deadline requests Abort and still waits for the join. Kernel I/O or an uncooperative application worker can delay shutdown. Done/Wait establish queue resource join and lock release. Join old workers before reopening because queue tokens cannot fence external effects in a still-running worker.

Healthy graceful closure performs an explicit checked FULL/TRUNCATE barrier. Closure reports barrier errors and errors actually returned by the driver and owned descriptors. SQLite suppresses some native destructor errors, which the API cannot report. The pinned driver can also hide a concurrent independent SQL failure behind context cancellation. Cancellation alone does not prove storage health. Separately observed errors remain visible. These limits do not weaken a prior FULL commit or successful Inspect barrier. Close does not upgrade NORMAL's public success policy.

### Resolve each attempt

Resolve every attempt that you do not acknowledge:

- Call `Fail` when you tried the work and it failed. The attempt counts, and the record waits before its next attempt.
- Call `Snooze` when the work cannot run yet, such as when a service asks you to wait. The attempt does not count, and the record waits for the delay that you choose.
- Call `Release` when you did not try the work, or stopped it because of a shutdown. The attempt does not count, and the record is ready at once.

Stop using the delivery before any of these calls, because another attempt can start.

This function resolves one attempt after its worker returns `workErr`. `shutdown` is the context that stops the workers, and `ctx` must outlive it. Work that returns `context.Canceled` for any other reason failed. If it were released, it would be delivered again at once and never run out of attempts. `errRejected` stands for an application error that no retry can fix.

```go
func resolve(
    ctx, shutdown context.Context,
    queue *durable.Queue,
    delivery durable.Delivery,
    workErr error,
) error {
    if workErr == nil {
        _, err := queue.AckBatch(ctx, []durable.Token{delivery.Token})
        return err
    }
    abandoned := shutdown.Err() != nil && errors.Is(workErr, context.Canceled)
    if abandoned {
        return queue.Release(delivery.Token)
    }
    _, err := queue.Fail(ctx, durable.FailRequest{
        Token: delivery.Token,
        Err:   workErr,
        Final: errors.Is(workErr, errRejected),
    })
    return err
}
```

## Retry failed work

Retries need the `sqlite-wal-v2` format. On `sqlite-wal-v1`, `Fail`, `Snooze`, and the other retry methods return `ErrUnsupported`, and a nonzero `Config.Retry`, `Config.ReceiptRetention`, `Entry.MaxAttempts`, or `Entry.RunAt` returns `ErrInvalidInput`. Use [`Resize`](#retirement-and-offline-operations) to migrate.

After n failed attempts, a record waits n^4 seconds by default, with 10% jitter either way. The first delays are about 1, 16, 81, and 256 seconds. After 25 failed attempts, about 20 days after the first failure, the record is dead, which means that the queue does not deliver it again unless you ask. `worker.Final`, or `Final` in a `FailRequest`, makes it dead at once.

To change the delays, set `Config.Retry.Policy`. The policy must support concurrent calls. To change the maximum, set `Config.Retry.MaxAttempts` for the session or `Entry.MaxAttempts` for one record, which takes precedence. A maximum of 1 disables retries. If you lower the session's maximum, the next `Open` makes dead every record that has used it up, unless the record has its own maximum. Raising the maximum again does not revive them. Call `RetryNow` for each one before it [expires](#handle-dead-records).

An attempt that is still held when the session ends counts as failed, whether the session ended in a crash, a storage error, `Close`, or `Abort`. The next `Open` counts it, stores the error text `attempt interrupted`, and applies the default delay, not your policy. A record that crashes its process on every attempt therefore becomes dead. Before you close the queue, wait until `worker.Run` has returned, or release the unfinished work of your own loop.

Due times and the retention of dead records use the wall clock. If the clock moves back, records wait longer, and `RetryNow` makes them ready. If it moves forward, retries come early, and dead records expire early. **If it jumps forward by more than the retention period, every dead record expires at once, and nothing can undo that.**

### Handle dead records

A dead record does not prove that its work had no effect. If the session ends after the work succeeds but before its Ack commits, the attempt counts as failed, and the record is dead if that was its last one. Check the destination before you retry or drop it.

A dead record expires 7 days after it became dead. **The queue then deletes the payload and the error text, and neither can be recovered.** To change the period, set `Config.Retry.DeadRetention`. To keep dead records until you act, set it to a negative value. `LookupAttempts` and `ListFailures` return `DeadAt`, the time at which a record became dead. The record expires once `DeadAt` plus the period has passed. If you lower the maximum by mistake, the records that `Open` made dead still get the whole period.

The store does not keep the setting. Set the same `DeadRetention` in every program that opens the store, because a program that leaves it zero applies 7 days to every dead record.

The period also runs while the store is closed, and records that passed it expire as soon as the store opens. To rescue them after a long outage:

1. Before you open the store, call `Inspect`. It changes no records, and `Store.Retries.Dead` counts the dead ones. It refuses a [restored backup](#build-and-run) without `LOCK`, so skip this step for one.
2. Open the store with a negative `DeadRetention`, and keep the rest of the configuration the same. With a different `Retry.MaxAttempts`, a record that you retry can be dead again after the next `Open`.
3. Retry or drop the records.
4. Close the store, and reopen it with the normal setting.

To act in time, watch `Snapshot().Store.Retries.Dead` and alert when it rises above zero. `Snapshot().Outcomes.Expired` counts the records that have expired in this session. The count is lost when the session ends, and an expired record keeps no error text. If you need them, save the count before the session ends and the text while the record is dead. Expiry runs between commands or at the next `CheckpointInterval`, so it can come slightly late. It continues after `StopAdmission` and `StopDelivery`, and stops when the session needs maintenance.

Until they are retried, dropped, or expired, dead records keep their payloads. They count toward `MaxPendingItems` and `MaxPendingPayload`, so `SubmitBatch` returns `ErrCapacity` once they fill the queue. `RetireThrough` refuses to cross them. It does cross expired records, and their status is then `Retired`. If the source must know about them, retry or drop its dead records and look for `Expired` before you retire, because a dead record can expire in between.

`Snapshot().Store.Retries` counts the failed records that are scheduled or dead, and `Snapshot().Store.Delayed` counts the scheduled records that never failed. `ListFailures` returns the failed records of one kind, scheduled or dead, in pages. It leaves out delayed records. Each result has the failed attempts and up to 900 bytes of the last error's text, or a note if the [database was almost full](#configure-explicitly). `LookupAttempts` returns the same for one pending record. Then choose:

- `RetryNow` makes a scheduled or dead record ready at once. A record with no attempts left gets one more.
- `Drop` gives up on a scheduled or dead record, or [withdraws](#withdraw-a-record) a ready one. It deletes the payload and keeps the receipt, so submitting the same entry again changes nothing. The receipt counts toward `MaxReceipts` until `RetireThrough` and cleanup, or `Config.ReceiptRetention`, remove it.

An expired record leaves the same kind of receipt and can no longer be retried. `Lookup` reports it as `Expired`, and a record that you dropped as `Dropped`. No method lists expired records, so look them up by ID.

### Resolve an Unknown

If one of these calls returns `Unknown`, do the following:

| Call | Next step |
| --- | --- |
| `Fail`, session still running | Call `LookupAttempts`. The failure was recorded if `FailedAttempts` is at least the delivery's `Attempt`. `ErrNotFound` means that the record is no longer pending. |
| `Fail`, session stopped | Reopen the queue. The attempt counts either way. `LookupAttempts` shows whether the store kept `Final` and the error text. |
| `Snooze`, session still running | Repeat it. `Applied` means that the first one changed nothing, and `ErrStaleToken` that it was applied. |
| `Snooze`, session stopped | Reopen the queue. If the snooze was not stored, `Open` counted the attempt as failed. |
| `RetryNow` | Call `LookupAttempts` before you repeat it, because a repeat can grant another attempt. |
| `Drop` | Repeat it. |

Do not repeat `Fail` to find out. A second call returns `ErrStaleToken` even if the first one was applied.

## Run work later

`Entry.RunAt` sets the earliest time of the first delivery. Until then the record is scheduled, also across restarts. Zero, or a time that has passed, means now. A repeated submission keeps the first accepted time. To change the time, drop the record and submit it under a new ID. `RetryNow` runs it at once.

`Snooze` puts off a record that was already delivered. In a handler, return `worker.Snooze(retryAfter)`. It keeps the number of failed attempts and the last error, and nothing limits how often you can snooze a record. In a loop of your own, this call waits as long as a service asked for:

```go
_, err := queue.Snooze(ctx, durable.SnoozeRequest{Token: delivery.Token, Delay: retryAfter})
```

Delayed records count toward `MaxPendingItems` and `MaxPendingPayload` from the time they are accepted. `RetireThrough` cannot cross them, so give work with long delays a producer of its own. A due record that is older than the ones now being delivered shares one load in ten with released and retried records. While a backlog never empties, delayed work above that share falls behind.

### Withdraw a record

`Drop` withdraws a pending record that no caller holds, such as an order that was canceled before its processing began. If it returns `Applied`, no later `Receive` returns the record. If a `Receive` acquired the record first, `Drop` returns `ErrConflict`, and only the caller that holds the record can stop the work. Once that attempt is released, snoozed, or failed, `Drop` works again.

### Run a periodic job

Use one producer for each schedule and the time of the run as the sequence. Submitting the same run twice then changes nothing. This function serves a schedule with a run at every full hour in UTC:

```go
// submitNextRun submits the first run after both the clock and the run with the given sequence.
func submitNextRun(
    ctx context.Context,
    queue *durable.Queue,
    schedule [16]byte,
    sequence uint64,
) error {
    after := time.Unix(max(time.Now().Unix(), int64(sequence)), 0)
    next := after.Truncate(time.Hour).Add(time.Hour)
    _, err := queue.SubmitBatch(ctx, []durable.Entry{{
        ID:    durable.ID{Producer: schedule, Sequence: uint64(next.Unix())},
        RunAt: next,
    }})
    return err
}
```

Call it with a sequence of zero when the application starts. In each run, call it before you do the work, so that a run that fails for good does not end the schedule. This handler does both, and `work` stands for the application's own effect:

```go
func runSchedule(queue *durable.Queue, work worker.Handler) worker.Handler {
    return func(ctx context.Context, delivery durable.Delivery) error {
        err := submitNextRun(ctx, queue, delivery.ID.Producer, delivery.ID.Sequence)
        if err != nil && !errors.Is(err, durable.ErrStopped) {
            slog.ErrorContext(ctx, "next run not submitted", "err", err)
            return worker.Snooze(time.Minute)
        }
        return work(ctx, delivery)
    }
}
```

`ErrStopped` means that the queue accepts no more records in this session. The run does its work anyway, because the next start of the application submits the next run. **Do not snooze the run after `ErrStopped`.** The error does not go away after `StopAdmission`, and a drain waits for a run that has already failed once, so the drain would never end.

After any other error, the run does not start its work and waits for a short time. Unlike `Fail`, a snooze uses up no attempt. If the error lasts, such as ErrCapacity from a full `MaxReceipts`, the run is snoozed again and again, and the schedule does no work until you remove the cause. The run never becomes dead, and `OnFailure` does not report a snooze, so log the error and raise an alert for it. Once the cause is gone, the run does its work late, and the runs that were missed are skipped.

If the application was down, the run that was already submitted runs late. It submits the first run after the current time, so the other missed runs are skipped.

`submitNextRun` never submits a run whose time has passed, so a late retry cannot repeat a finished run. With `Config.ReceiptRetention`, a finished run can still be submitted again if its receipt is removed before the time of the run. That needs a run that ended early, through `RetryNow` or `Drop`, or a clock that moved back. Choose a period longer than the time between two runs plus the longest step by which the clock can move back. If you use `RetryNow` on several future runs in a row, add the time between two runs for each one.

A function that also submits missed runs needs a longer period, because a late retry can then submit a run that finished long ago. The period must exceed the longest time from the first to the last attempt of one run, about 20 days with the default retries, plus the longest outage.

## Retirement and offline operations

The receipts of acknowledged, dropped, and expired records continue to consume receipt capacity. Coordinate `RetireThrough` with source retries. A floor retires holes as well as completed IDs and refuses to cross pending work, including scheduled and dead records. Bounded cleanup later removes eligible receipts. Producer records with a floor consume capacity for the store lifetime. Retirement does not immediately reclaim physical file space or make capacity available.

When Stopping closes, stop sources and workers and preserve known external outcomes by ID. After joining and closing, address the reported storage condition. Offline calls reject a live owner with ErrInUse and retain the lock until their resources close.

`Maintain(ctx, directory)` checkpoints and performs bounded incremental vacuum. It preserves logical records, policy, and epoch. It can return completed physical progress with an error. Check HasStore and HasSizes before using associated result fields. It does not remove live work, change logical limits, clear external reader pins, or guarantee the next Ack succeeds.

For an offline MaintenanceError, check `WALValid` before reading WALBytes and `Checkpoint.Valid` before using returned checkpoint progress. Duration describes the attempt even without progress. Offline refusal supplies available checkpoint/WAL facts, not main-file or page/free measurements. Sampled live Snapshot and successful Inspection provide their documented physical observations. Unavailable values are not measured zeros.

`ChangeDurability(ctx, directory, expected, next)` synchronizes recovered state, checks the expected durability, then commits the change with FULL. Inspect resolves Unknown. Opening with a different durability returns ErrConfigMismatch and never changes it. Upgrading protects surviving state, not NORMAL operations already lost. Downgrading affects future ordinary writes.

`Resize(ctx, directory, request)` changes the complete durable policy offline. Obtain the UUID and Expected policy from `Inspect`, copy Expected to Next, then edit the requested limits. Set `Next.Profile = "sqlite-wal-v2"` to migrate v1 explicitly. `Open` never migrates or resizes. Resize supports v1 to v1, v1 to v2, and v2 to v2. It does not support downgrade to v1. Stop and join workers before closing the queue and performing offline operations.

Resize always uses FULL and preserves store identity, records, floors, order, and epoch. A shrink must fit pending work, all retained receipts, and lifetime producers. If the receipt of any acknowledged, dropped, or expired record remains, decreasing MaxPayload or MaxCodec returns ErrCapacity because its original lengths are no longer available. Coordinate retirement and wait for cleanup before retrying. A lower main cap must fit both recovered page count and physical file length. Free pages still occupy the file. Run bounded `Maintain` calls separately if physical reclamation is needed. Migration temporarily keeps both payload tables, plus the v2 index on IDs, and then both receipt tables. It can need substantial main-file and WAL space. Live-session WALRefusal does not cap offline migration. A larger migration cap followed by Maintain and a separate shrink can provide headroom. Logical capacity never proves physical fit.

After an Unknown Resize, keep the store quiescent and call Inspect. Check the same UUID and the complete policy. Expected means the change did not survive. Next establishes the desired state after Inspect's synchronization barrier. An error or other state requires diagnosis. Never infer success from an error or automatically perform an inverse resize. Retrying the identical request is safe: an already stored Next returns Applied after validation, synchronization, and closure. This establishes desired state, not invocation history. The runnable `ExampleResize` demonstrates this reconciliation and a subsequent Open with DefaultRuntime for the new policy.

Preserve `queue.sqlite3`, its surviving WAL, and `LOCK`. Never delete the WAL or `LOCK` to recover from an error. Remove them only together with the whole store, when you [restore a backup or start over](#build-and-run). Do not copy the files of an open queue. Maintain needs writable access and storage headroom. If unchanged maintenance cannot address the pressure, diagnose the capacity or filesystem condition rather than assuming another call guarantees progress.

### Remove receipts automatically

A receipt makes a repeated submission a no-op. If the application cannot say which IDs a source will never repeat, it cannot retire them, and submissions return `ErrCapacity` once `MaxReceipts` is reached. On `sqlite-wal-v2`, set `Config.ReceiptRetention` to remove each receipt after its record has been acknowledged, dropped, or expired for that long. A producer without a retirement floor goes with its last receipt. Pending records always stay. The default, zero, removes nothing.

**Choose a period longer than the longest outage plus the longest time after which a source can repeat a submission. If it is shorter, finished work can run twice.** After the removal, `Lookup` reports `Absent`, and the queue accepts the same ID as new work. The period also runs while the store is closed. After an outage that was too long:

1. Open the store with a `ReceiptRetention` of zero.
2. Reconcile the source with the queue.
3. Close the store, and reopen it with the normal setting.

The store does not keep the setting, and it applies to receipts that already exist. The period uses the wall clock, so receipts go early if the clock moves forward. The queue looks for old receipts at intervals of one tenth of the period, but at least `CheckpointInterval` and at most 1 hour. A receipt can stay longer by that interval and by the length of one search, which grows with the number of receipts and with the load, so leave room for both in `MaxReceipts`. If `MaxReceipts`, `MaxProducers`, or a full database refuses a submission, the queue starts a search early, at most once for each `CheckpointInterval`, so try it again later. `Snapshot().Outcomes.ReceiptsRemoved` counts the receipts removed in this session.
