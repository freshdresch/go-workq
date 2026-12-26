# Durable work queue

`durable` is a job queue for one process. It keeps jobs in a SQLite database, so they survive a restart. With the package `durable/jobs`, a job is a Go type, and you register a function for it. The package stores the jobs, retries failures, and waits for running functions when it stops.

**A job can run more than once, such as after a crash between its effect and the report to the queue. Make its effects safe to repeat.** Give the destination the ID of the job as an idempotency key, or write the effect and a receipt for it in one transaction of the destination. [Applying external effects](external-effects.md) shows both, with runnable examples. Only [work that skips repeats](#skip-work-that-already-waits) must not use its ID for this.

## Quick start

The package needs cgo, a C compiler, and Linux or macOS on a [supported filesystem](#guarantees-and-requirements).

This program sends a welcome email to one user, and runs until you stop it with Ctrl+C or SIGTERM. It keeps its store in the directory `welcome-queue` in your home directory. `send` stands for your own effect:

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "log/slog"
    "os"
    "os/signal"
    "path/filepath"
    "syscall"

    "github.com/freshdresch/go-workq/durable"
    "github.com/freshdresch/go-workq/durable/jobs"
)

type WelcomeEmail struct {
    UserID int64 `json:"user_id"`
}

func (WelcomeEmail) Kind() string { return "welcome_email" }

func sendWelcome(ctx context.Context, job jobs.Job[WelcomeEmail]) error {
    return send(ctx, job.Args.UserID, job.ID.String())
}

// send can be called again with the same key, which a real mail service would recognize.
func send(_ context.Context, userID int64, key string) error {
    fmt.Printf("welcome, user %d (message %s)\n", userID, key)
    return nil
}

func main() {
    if err := run(); err != nil {
        slog.Error("queue stopped", "err", err)
        os.Exit(1)
    }
}

func run() (err error) {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    // After the first signal, a second one ends the program at once.
    context.AfterFunc(ctx, stop)

    home, err := os.UserHomeDir()
    if err != nil {
        return err
    }
    queue, err := jobs.Open(ctx, filepath.Join(home, "welcome-queue"), jobs.Config{
        OnFailure: jobs.LogFailures(slog.Default()),
    })
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, queue.Close()) }()

    jobs.Handle(queue, sendWelcome)
    options := jobs.Options{Key: "welcome-42"}
    _, err = queue.SubmitWith(ctx, WelcomeEmail{UserID: 42}, options)
    // After a conflict, an older version of this program has submitted the job with other fields.
    if err != nil && !errors.Is(err, durable.ErrConflict) {
        return err
    }
    return queue.Run(ctx)
}
```

A second start within 7 days prints nothing, because the [`Key`](#repeat-a-submission) tells the queue that this is the same job.

**Use an absolute path**, such as `/var/lib/shop/queue` for a service. With a relative one, a program that starts in another directory creates a new, empty store there. `Open` creates the directory, but not its parent, which must exist and be on a [supported filesystem](#guarantees-and-requirements).

**Watch for dead jobs.** A job that fails is retried after a delay. It is dead after 25 failed attempts, or at once if its function returns `jobs.Final(err)`. After 7 days more, the queue deletes its data for good. `LogFailures` logs a dead job as an error. **A job that crashes the process on its last attempt is dead without a call of `OnFailure`**, so also [list the dead jobs](#handle-dead-records) at each start. That section shows how to retry them.

By default, 16 functions run at the same time, and the context of each attempt ends after 1 minute. A stop waits 20 seconds before it cancels the functions that still run. An attempt that a stop canceled does not count, and the next start runs the job again. `Workers`, `Timeout`, and `StopTimeout` in `jobs.Config` change this. **If you raise `Timeout`, raise `StopTimeout` too**, or a long job is canceled at every restart and never finishes. `Open` makes room for the largest jobs of all workers, and returns an error if several need more than [512 MiB](#process-records).

**You need few of the options at first.** `jobs.Config` needs only `OnFailure`, and its defaults suit most services. Give a job a [`Key`](#repeat-a-submission) if its submission can be repeated, such as after a restart or from another job. Then add only what your work needs: [a limit for the kind](#set-the-limit-of-a-kind) if the jobs call an API that allows a certain rate, and a [`SerialKey`](#run-records-in-order) if two jobs for the same thing must not run at once. Leave all other options at zero until you have a reason to set them.

The [runnable example](../examples/jobs/main.go) is a similar program that takes the users as arguments:

```sh
go run ./examples/jobs -directory /path/on/local/disk/welcome-queue 42 43
bazelisk run //examples/jobs -- -directory /path/on/local/disk/welcome-queue 42 43
```

The [shop](../examples/shop/main.go) shows how the features work together. It is a small web server that stores each order together with its job in an [outbox table](#submit-jobs-with-a-database-transaction), charges cards through a payment API with a [limit](#limit-how-often-records-start), sends receipts, and has the [status page](#show-a-status-page). A refused card is a normal result, so its job is done. If a charge fails for good, its job is dead, the order needs attention, and the later orders of the customer [still run](#let-later-records-run). With `-every`, it places orders by itself, so there is something to see at once. It prints its address and the password of the status page, which is random unless you set `SHOP_PASSWORD`:

```sh
go run ./examples/shop -directory /path/on/local/disk/shop -every 400ms
bazelisk run //examples/shop -- -directory /path/on/local/disk/shop -every 400ms
```

`queue.Durable()` returns the `*durable.Queue` below, so everything in this guide also works with typed jobs. The other sections use its terms: a job is a [record](#terms), its kind is the codec, and its JSON is the payload.

### Run the queue in a server

In a web server, give `Run` a context that the signal does not end. Otherwise, the jobs stop while the server still answers requests, and a request that waits for its job waits in vain. Stop the HTTP server first and close the queue last, because a closed queue refuses the jobs of the requests that still run. `Close` stops `Run` and waits for the running jobs:

```go
// serve runs the jobs and the HTTP server until ctx ends, and then stops them in the right order.
func serve(
    ctx context.Context,
    queue *jobs.Queue,
    server *http.Server,
    listener net.Listener,
) error {
    ctx, stop := context.WithCancel(ctx)
    var running sync.WaitGroup
    var runErr, serveErr error
    running.Go(func() {
        defer stop()
        // After an early stop, Run would only report that the queue is closed.
        if ctx.Err() == nil {
            runErr = queue.Run(context.WithoutCancel(ctx))
        }
    })
    running.Go(func() {
        defer stop()
        serveErr = server.Serve(listener)
    })

    <-ctx.Done()
    closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
    defer cancel()
    shutdownErr := server.Shutdown(closing)
    closeErr := queue.Close()
    running.Wait()
    if errors.Is(serveErr, http.ErrServerClosed) {
        serveErr = nil
    }
    return errors.Join(runErr, serveErr, shutdownErr, closeErr)
}
```

Here `ctx` is the one from `signal.NotifyContext`. Where you create it, also call `context.AfterFunc(ctx, stop)`, as the [quick start](#quick-start) does, so that a second signal ends the program at once. If `Run` or the server fails, `serve` stops the other one too. `Shutdown` waits at most 10 seconds for the requests, and `Close` then waits for the jobs as described above, so give the process enough time to stop. If you use [`RelayOutbox`](#relay-typed-jobs), start it like `Run`. `Close` stops both, so close your own database after the queue. **A function that ignores its canceled context blocks `Close`**, and so does a source or an `OnProblem` of a relay that ignores it. The [tested example](jobs/example_test.go) sends a request that submits a job after the signal, and the [shop](../examples/shop/main.go) stops in the same order.

## Submit typed jobs

`Submit` stores one job. `SubmitWith` adds options, and `SubmitBatch` stores several jobs or none of them. Submit from anywhere, also from the function of another job, and before, during, or without `Run`. Register each kind first, because `Submit` refuses a kind without a function with `jobs.ErrUnknownKind`.

| Option | Effect |
| --- | --- |
| `Key` | Makes the submission [safe to repeat](#repeat-a-submission) |
| `RunAt` | [Runs the job later](#run-work-later) |
| `MaxAttempts` | Overrides the [number of attempts](#retry-failed-work) |
| `Priority` | Puts [urgent jobs](#set-priorities) before others |
| `SerialKey` | Runs the jobs of a key [in order](#run-records-in-order), one at a time |
| `LeaveKeyWhenDead` | Lets the later jobs of the key run [once this one is dead](#let-later-records-run) |
| `LimitName` | [Limits how often or how many](#limit-how-often-records-start) jobs of that name start, such as for one API |
| `SkipIfWaiting` | [Skips the job](#skip-work-that-already-waits) if an equal one waits |

To set `MaxAttempts`, `Priority`, `LimitName`, or `LeaveKeyWhenDead` for all jobs of a kind, register the kind with `HandleWith` in place of `Handle`. No submission can then forget them, such as [the limit of an API](#set-the-limit-of-a-kind).

After an error, `Decision` in the result says what happened. `NotApplied` means that this call stored nothing. If the context ends while a job is on its way, `Submit` still waits for the answer of the queue, and it returns nil if the job is stored. This normally takes some milliseconds, but it can take up to 10 seconds if the queue is busy. A context that has ended before the call stores nothing. `Unknown` means that the queue may have the job, because it stopped or did not answer in the 10 seconds. Then submit `Entry` of the result again with `Durable().SubmitBatch`, after the next start if the queue stopped. This changes nothing while the queue has the job or its [receipt](#receipts-and-capacity).

To store a job in the transaction of a change in your own database, call `jobs.Encode`, and write the kind and the JSON into the codec and the payload of an [outbox table](#submit-jobs-with-a-database-transaction). [`RelayOutbox`](#relay-typed-jobs) copies the rows into the queue, and `Run` handles these jobs like any others.

### Repeat a submission

Without a `Key`, every call of `Submit` is a new job. With a `Key`, a second submission with the same arguments changes nothing while the queue has the job or its [receipt](#receipts-and-capacity), which it keeps for 7 days after the job has finished. A submission with the same key and other arguments returns `ErrConflict`. Use the name of the request, such as `order-123`. Errors show the key, so do not put a secret into it.

**A dead job keeps its key, so a repeated submission returns `Applied` but does not run it again.** If the queue had the job already, `Existing` of the result is set, and its `Status` says whether that job is pending, finished, or dead. To run a dead one again, call [`RetryNow`](#handle-dead-records):

```go
submission, err := queue.SubmitWith(ctx, args, jobs.Options{Key: "order-123"})
if err != nil {
    return err
}
if submission.Existing != nil && submission.Existing.Status == durable.StatusDead {
    _, err = queue.Durable().RetryNow(ctx, submission.ID)
}
return err
```

Without that, the key stays taken for 14 days by default: the dead job expires after 7 days, and its receipt goes 7 days later.

Each kind has keys of its own. `jobs.KeyID("send_invoice", "order-123")` returns the ID of the job of that kind with that key, so you need not store the ID. Use it to [look the job up](#find-out-why-a-job-does-not-run) or to link to it on the [status page](#show-a-status-page).

The other options keep the values of the first submission. Only another `SerialKey` returns `ErrConflict` while the job is pending.

**A function that submits other jobs needs a key, because each attempt submits them again.** Make the key from the ID of the running job:

```go
_, err := queue.SubmitWith(ctx, Invoice{Order: job.Args.Order}, jobs.Options{
    Key: job.ID.String() + "/invoice",
})
if errors.Is(err, durable.ErrConflict) {
    return nil // An earlier attempt has submitted the invoice with other arguments.
}
return err
```

Without the check for `ErrConflict`, this function would fail in every attempt if a new release changes the arguments of the invoice while the order waits for a retry. **Take `ErrConflict` as a success only if the key names the work completely, so that the earlier job does what this one would do.** Otherwise, return the error, because the queue does not have a job with the new arguments. The [tested example](jobs/example_test.go) shows both releases.

**The ID of a job with a key is the same in every store.** If the queues of several services send the ID to the same destination as an idempotency key, put the name of the service into the key, such as `billing/order-123`. Otherwise, the destination takes the job of the second service for a repeat.

### Change the type of a job

Jobs are stored as JSON and can wait for days, so a new release of your program must still read the old ones:

- Add exported fields, because JSON leaves out the others. `Handle` panics for a type that would lose all its data this way. Do not rename a field, change its type, or use an old name for something else.
- Keep the function of an old kind registered until its jobs and its unsettled [outbox rows](#relay-typed-jobs) are gone. A job of an unknown kind fails its attempts with `jobs.ErrUnknownKind` until it is dead, and a row of one stops its table.
- An older release drops the fields that it does not know, so be careful when you go back to one.
- **Give each new field the option `omitzero`, or `omitempty` for a string, a slice, or a map.** A job that leaves the field at zero then has the same bytes as before. Leave it at zero for work that an older release can have submitted, and let the function treat zero as the old behavior.
- A new field that is set changes the bytes. `SkipIfWaiting` then does not match older jobs, and a repeated `Key` returns `ErrConflict`. A function that submits other jobs [must expect that](#repeat-a-submission).
- `encoding/json` replaces invalid UTF-8 in strings. Use a `[]byte` field for other data.

### Process more jobs

**A new store has room for about 8 jobs a second on average.** It keeps up to 5,000,000 receipts, each for 7 days after its job has finished, and then refuses new jobs with `ErrCapacity`. For more, set a shorter `ReceiptRetention` in `Config.Store`. With 1 day, the store has room for about 57 jobs a second. The period is also how long a `Key` works, so read [how long it must be](#remove-receipts-automatically) first. You can also set a higher `MaxReceipts` for a new store, but opening a store takes about 5 seconds for each million receipts.

A new store also holds at most 100,000 pending jobs with 1 GiB of data, 64 KiB for each job, and a database of 8 GiB. To choose [other limits](#limits-of-a-store), set them in `Config.Store.Policy` before the first start, with a `MaxProducers` of at least 2, or change them later with [`Resize`](#change-the-limits-or-the-format).

## Read on

To use your own bytes and IDs in place of types, read [use your own bytes and IDs](#use-your-own-bytes-and-ids), [submit records](#submit-records), and [process records](#process-records). Read the other sections when you need them:

- [Retry failed work](#retry-failed-work) and handle dead records
- [Receipts and capacity](#receipts-and-capacity), before you use the queue in production
- [Run work later](#run-work-later) or on a schedule
- [Run records in order](#run-records-in-order), one at a time for each key
- [Set priorities](#set-priorities), so that urgent records do not wait for the others
- [Limit how often records start](#limit-how-often-records-start), such as those that call one API
- [Skip work that already waits](#skip-work-that-already-waits), so that many changes of one thing need one record
- [Submit jobs with a database transaction](#submit-jobs-with-a-database-transaction), so that a change in your database and its job both happen or neither does
- [Find out why a job does not run](#find-out-why-a-job-does-not-run), and list what is in the queue
- [Show a status page](#show-a-status-page) to the people who operate the queue
- [Operate a store](#operate-a-store): monitoring, backup and restore, upgrades, and offline changes
- [Write your own loop](#write-your-own-loop) in place of `worker.Run`

## Terms

| Term | Meaning |
| --- | --- |
| Record | One job. You submit it as a `durable.Entry` with an ID, a codec, and a payload. With a `SerialKey`, it also [runs in order](#run-records-in-order) with the other records of that key. Its [`Priority`](#set-priorities) says how urgent it is. Its `LimitName` names a [limit](#limit-how-often-records-start) for starts. With `SkipIfWaiting`, the queue [skips the entry](#skip-work-that-already-waits) if an equal record already waits. |
| ID | A producer and a sequence. The producer is 16 bytes that name a source, such as a table, a stream, or a schedule. The sequence is the position of the record in that source, a 64-bit number. |
| Payload and codec | Your bytes, and your own label for their encoding. The queue stores both and returns them, but interprets neither. |
| Attempt | One delivery of a record to a handler. |
| Ack | The report that an attempt succeeded. The record is then acknowledged. |
| Ready | The record can be delivered now. |
| Scheduled | The record waits for a due time, before its first attempt, after a failure, or after a snooze. |
| Dead | An attempt failed and none are left, or its error was final. The queue does not deliver it again unless you ask, and by default it deletes the payload after 7 days. |
| Pending | Not finished. Ready, scheduled, dead, and blocked records are pending, and so is a record that a handler holds. A blocked record waits for an earlier one with the same `Entry.SerialKey`. A record is finished when it is acknowledged, dropped, or expired. |
| Receipt | What the queue keeps about an ID, also after the record has finished. Because of it, submitting the same record again changes nothing. By default, the receipt of a finished record goes after 7 days on `sqlite-wal-v2`. |
| Retirement floor | A sequence that you set for a producer. No ID up to it is accepted again, so the queue can delete their receipts. |
| Session | The time from `Open` to the end of `Close` or `Abort`. |
| Format | The layout of the stored data, `sqlite-wal-v1` or `sqlite-wal-v2`. `Policy.Format` selects it, with the constant `FormatV1` or `FormatV2`. |
| Limits | The other fields of `Policy`, such as `MaxReceipts`. |
| WAL | The write-ahead log of SQLite, in the file `queue.sqlite3-wal`. It can hold the newest records. |

## Guarantees and requirements

Delivery is at least once: a crash, a fault, or a failed attempt can repeat it. The queue cannot guarantee that an external effect happens exactly once.

Two durability settings decide what a crash can undo:

- With `Synchronized`, the default, operations that returned `Applied` survive a crash of the application or of the system, if the storage honors sync.
- With `ProcessCrash`, an OS crash or a power loss can undo recent operations that returned `Applied`: submissions, Acks, failures, and retirement floors. Nothing limits how far back the loss reaches. A crash of only the application loses nothing, and a batch is never stored in part.

With both settings, a power loss can also undo the start or the release of an attempt, so an attempt can go uncounted or count once too often. The [profile](PROFILE.md#retries-in-sqlite-wal-v2) says which operation syncs in which mode.

The queue supports Linux on local ext4 and macOS on local APFS, on amd64 or arm64. It needs the Go toolchain of the module, cgo, a C compiler, a private directory, working file locks, and storage that honors sync. On other operating systems and architectures, `Open` returns `ErrUnsupported`. Without cgo, the package does not compile.

**`Open` does not check the filesystem. On an unsupported one, it can succeed and later lose data.** Network filesystems, Windows-mounted WSL paths, and unqualified overlay or FUSE filesystems are not supported. Do not put the queue into a folder that iCloud Drive or another sync client manages, such as `Documents` on many Macs, because the client can copy the database and its WAL at different moments.

A finite set of tests qualified the format `sqlite-wal-v1` on Linux amd64, on WSL2 with local ext4. The memory measurements also covered only Linux amd64. No platform has been tested with a physical power loss. The [profile](PROFILE.md) has the details, and the [benchmark report](../benchmark/workq/durable.md) has the resource and performance measurements.

On macOS, `Synchronized` commits are slower, because each one flushes the cache of the drive. The profile gives a [measurement](PROFILE.md#requirements-and-scope).

## Use your own bytes and IDs

Use `durable` with `durable/worker` directly if your jobs are not Go types, or if their source gives each of them an ID. You then choose the ID and the byte encoding of each job.

This program submits three orders, processes them, and runs until you stop it with Ctrl+C or SIGTERM:

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "log/slog"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/freshdresch/go-workq/durable"
    "github.com/freshdresch/go-workq/durable/worker"
)

func main() {
    if err := run(); err != nil {
        slog.Error("queue stopped", "err", err)
        os.Exit(1)
    }
}

func run() (err error) {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    // After the first signal, a second one ends the program at once.
    context.AfterFunc(ctx, stop)

    policy := durable.Policy{
        Format: durable.FormatV2, MaxPayload: 16 << 10, MaxCodec: 64,
        MaxPendingItems: 4096, MaxPendingPayload: 16 << 20,
        MaxReceipts: 16384, MaxProducers: 256, DatabaseLimit: 1 << 30,
    }
    config := durable.Config{Policy: policy, Durability: durable.Synchronized}
    queue, err := durable.Open(ctx, "demo-queue", config)
    if err != nil {
        return err
    }
    defer func() {
        // The signal has canceled ctx, and a canceled context can abort the queue.
        err = errors.Join(err, queue.Close(context.Background()))
    }()

    if err := submitOrders(ctx, queue); err != nil {
        return err
    }
    return worker.Run(ctx, queue, worker.Config{
        Workers:     16,
        Timeout:     time.Minute,
        StopTimeout: 20 * time.Second,
        Handler:     handleOrder,
        OnFailure:   logFailure,
    })
}

func submitOrders(ctx context.Context, queue *durable.Queue) error {
    source := durable.ProducerID("orders")
    var entries []durable.Entry
    for number := uint64(1); number <= 3; number++ {
        entries = append(entries, durable.Entry{
            ID:      durable.ID{Producer: source, Sequence: number},
            Codec:   "order-v1",
            Payload: fmt.Appendf(nil, "order %d", number),
        })
    }
    result, err := queue.SubmitBatch(ctx, entries)
    if err != nil {
        return fmt.Errorf("submit orders (%s): %w", result.Decision, err)
    }
    return nil
}

// handleOrder can run again for the same ID, so a real effect must be safe to repeat.
func handleOrder(_ context.Context, delivery durable.Delivery) error {
    fmt.Printf("%s\n", delivery.Payload)
    return nil
}

func logFailure(ctx context.Context, failure worker.Failure) {
    slog.WarnContext(
        ctx, "record failed",
        "sequence", failure.Delivery.ID.Sequence,
        "err", failure.Err,
        "dead", failure.Result.Dead,
        "released", failure.Released,
    )
}
```

The first start prints the three orders, in any order. A second start within 7 days submits the same IDs, which changes nothing, so it prints no order that was acknowledged before. After the first signal, the program gives running handlers 20 seconds, then cancels their contexts, and waits until they return. A second signal ends it at once, and the next start counts the attempts that were running as failed.

**Do not submit an ID again more than 7 days after its record finished, or the work runs again.** By then, the queue has removed the receipt. If your source can repeat a submission later than that, [set a longer period](#remove-receipts-automatically).

**Set `MaxReceipts` high enough for all pending records, plus those that finish within 7 days, or shorten the period.** This queue holds 16,384 receipts, enough for about 2,300 records a day if they finish quickly, and refuses new work while it is full. A record that waits for retries or is dead counts until it has finished, and the 7 days start only then.

**Watch for dead records.** A record is dead after 25 failed attempts, or at once if its handler returns `worker.Final`. After 7 days more, the queue deletes its payload for good. [Handle dead records](#handle-dead-records) shows how to notice them in time and how to keep them longer.

The program leaves out `Config.Runtime`, so the queue uses the defaults for its limits. **To change a runtime setting, start from the result of `DefaultRuntime(policy)`.** `Open` uses a `RuntimeConfig` with some fields set as it is, and refuses most fields that are still zero.

### Limits of a store

The store keeps the limits and the durability. In every `Open`, a field of `Config.Policy` that is zero means the value that the store holds, and a field that is set must match it, or `Open` returns `ErrConfigMismatch`. The durability must always match. The store also keeps the periods for receipts and dead records, which `Open` can change. The other settings belong to one session. The comments of `Policy` explain each limit, and `Snapshot().Store.Policy` shows the values that apply.

A new store takes these defaults for the fields that are zero:

| Field | Default |
| --- | --- |
| `Format` | `sqlite-wal-v2` |
| `MaxPayload` | 64 KiB |
| `MaxCodec` | 64 bytes |
| `MaxPendingItems` | 100,000 |
| `MaxPendingPayload` | 1 GiB |
| `MaxReceipts` | 5,000,000, or `MaxPendingItems` if you set that higher |
| `MaxProducers` | 1,024 |
| `DatabaseLimit` | `MaxPendingPayload`, but at least 1 GiB, plus 256 bytes for each of `MaxReceipts`, but at least 7 GiB. This gives 8 GiB with the other defaults. |

A default never becomes lower. If you set a low `MaxReceipts` or `MaxPendingPayload`, also set `MaxPendingItems` or `MaxPayload`, or `Open` returns `ErrInvalidInput`. A new store of `sqlite-wal-v1` has no defaults, so it needs every field except `MaxCodec`.

Choose `sqlite-wal-v1` only for a store that must keep that format. It does not allow higher limits than those in the program above, and it supports neither retries, delayed work, automatic removal of receipts, nor `worker.Run`.

`Open` creates the queue directory with mode 0700 if it does not exist. It does not create the parent directory, and returns `ErrStorage` if that is missing. Use an absolute path, because a relative one creates an empty store if the program starts elsewhere. The resolved path of the directory can be at most 490 bytes. Only one owner at a time can have a directory open. Any other `Open` returns `ErrInUse`, also in the same process.

The [example without types](../examples/durable/main.go) processes a fixed set of records and then ends. Run it from the root of the repository, with a new directory on a supported filesystem:

```sh
go run ./examples/durable -directory /path/on/local/disk/demo-queue
bazelisk run //examples/durable -- -directory /path/on/local/disk/demo-queue
```

## Submit records

`SubmitBatch` stores all entries of a batch in one transaction, or none of them. Its result says what happened:

| Result | Meaning |
| --- | --- |
| `Applied`, nil | The queue has every entry under the selected durability, from this call or an earlier one, except those in `Skipped`. Only an entry with [`SkipIfWaiting`](#skip-work-that-already-waits) can be there. An entry from an earlier call changed nothing, and its record can still be waiting, or already be finished or dead. `Existing` names these entries with their `Status`. A dead one needs [`RetryNow`](#handle-dead-records) to run again. |
| `NotApplied`, error | This call changed nothing. An earlier call can still have stored the records. |
| `Unknown`, error | The call can still run, or it may have committed. Keep the IDs, and [find out](#resolve-an-unknown). |

- Take each ID from a durable position in the source, or store it before you submit. If the source is a database, use an [outbox table](#submit-jobs-with-a-database-transaction). A retry must use the same producer, sequence, codec, and payload. With other bytes, it returns `ErrConflict`, and so does another `SerialKey` while the record is pending. With a new ID, it is a new record, and the work runs again.
- Every value of the producer and the sequence is valid. The codec and the payload can be empty.
- **Do not copy a name longer than 16 bytes into the producer.** Two names with the same first 16 bytes are then the same producer. If both submit the same sequence, codec, and payload, the second submission looks like a repeat, so it returns `Applied` and its job never runs. Use `ProducerID`, which returns the first 16 bytes of the SHA-256 hash of the name. The result for a name never changes, so you can store it:

  ```go
  id := durable.ID{Producer: durable.ProducerID(name), Sequence: sequence}
  ```
- Do not change the entries during the call. After it returns, you can reuse them, even after `Unknown`.

**Use few producers.** Every new producer counts toward `MaxProducers`. If each record gets a producer of its own, such as a random UUID with a sequence of 1, the queue [above](#use-your-own-bytes-and-ids) refuses new producers with `ErrCapacity` after 256 records.

If the queue is full, that is, if a submission would exceed `MaxPendingItems`, `MaxPendingPayload`, `MaxReceipts`, or `MaxProducers`, or if it does not fit in the database, it returns `NotApplied` with `ErrCapacity`. The session continues, and you can submit again once there is room. These submissions return `NotApplied` with `ErrInvalidInput`:

- a payload above `MaxPayload` or a codec above `MaxCodec`
- a batch of more than `Batches.SubmitItems` entries, 256 by default, or above `Batches.SubmitEncoded` bytes, at least 2 MiB by default
- a batch that contains the same ID twice

If an error is about one entry, such as `ErrConflict` or `ErrRetired`, `errors.As` finds a `*durable.RecordError` with its ID.

Limit the number of concurrent callers, because no setting bounds the total memory. The profile lists [what the budgets leave out](PROFILE.md#memory-outside-the-budgets).

A record larger than about 64 MiB can commit and then [stop the session](#when-a-session-stops). If you submit such records, raise `SQLite.WALRefusal` in the [runtime settings](#use-your-own-bytes-and-ids) first.

### Withdraw a record

`Drop` withdraws a pending record that no caller holds, such as an order that was canceled before its processing began. If it returns `Applied`, no later `Receive` or handler gets the record. If a handler already holds the record, `Drop` returns `ErrConflict`, and only the holder can stop the work. Once that attempt is released, snoozed, or failed, `Drop` works again. If submissions were [skipped](#skip-work-that-already-waits) because of the record, `Drop` withdraws them too.

## Process records

`worker.Run` receives records, calls a handler for each one, and reports the result to the queue. It needs the format `sqlite-wal-v2`. In this handler, `send` and `errRejected` stand for your own effect and for an error that no retry can fix:

```go
func handle(ctx context.Context, delivery durable.Delivery) error {
    err := send(ctx, delivery.ID, delivery.Payload)
    if errors.Is(err, errRejected) {
        return worker.Final(err)
    }
    return err
}
```

**The handler can run again after its effect succeeded, such as after a crash before the Ack.** Pass the ID to the destination as an idempotency key, as `send` does here, unless the record was submitted with [`SkipIfWaiting`](#skip-work-that-already-waits). `Run` settles the record, so the delivery that a handler gets has no `Token`.

The first row that applies decides what happens to the record:

| The handler | The record |
| --- | --- |
| returned nil | is acknowledged, even if the context of the handler had ended |
| panicked | failed this attempt, with a `*worker.PanicError` |
| called `runtime.Goexit`, such as through `t.FailNow` | failed this attempt, and `Run` stops with an error |
| returned an error that wraps `worker.Final` | is dead, even if attempts remain |
| returned an error that wraps `worker.Snooze` | waits for the given delay, and the attempt does not count |
| returned an error after a stop had canceled its context | is [released](#stop-the-workers), so it is ready again and the attempt does not count |
| returned any other error | failed this attempt, and [waits for a retry or is dead](#retry-failed-work) |

The context of a handler ends after `Timeout`. If the handler then returns an ordinary error, the attempt failed, so a record that always takes too long becomes dead. The context also ends when the handler returns. Work that must outlive the handler needs a context of its own.

Return `worker.Snooze(retryAfter)` when the work cannot run yet, such as when a service asks you to wait. The record keeps its number of failed attempts and its last error, and nothing limits how often you can snooze it.

After a panic, the process continues, so data that handlers share can be damaged. To stop instead, cancel `ctx` from `OnFailure`, let `Run` return, and exit. The queue stores the text of an error or a panic value, which can hold sensitive data. If a method of the error or the retry policy panics, the record is dead at once, and `HandlerErr` in the `*worker.PanicError` holds the original error.

`OnFailure` does not see attempts that the end of a session interrupted. `ListRecords` finds those.

Several calls to `Run` can share a queue. Each gets any of its records, so every handler must accept every kind of record. If your handlers work on batches, [write your own loop](#write-your-own-loop).

**Set `Deliveries` in `durable.Config` to the number of workers of all calls to `Run` together, or some can stay idle.** `Open` then makes room for that many records of the largest size that the store allows. It returns `ErrInvalidInput` if several need more than 512 MiB in all, at about twice the size of each payload. Without `Deliveries`, the queue loads at most 256 records and 4 MiB at once, or one record if that is larger. With payloads of 64 KiB, 31 of 200 workers were then busy. `jobs.Open` sets `Deliveries` from its `Workers`.

To choose the room yourself, such as more than 512 MiB, or less because few payloads are large, set `Delivery.Items` and `Delivery.Retained` in the `RuntimeConfig` instead:

```go
runtime, err := durable.DefaultRuntime(durable.Policy{})
if err != nil {
    return err
}
runtime.Delivery.Retained = 16 << 20
config.Runtime = runtime
```

`DefaultRuntime` takes the defaults of a new store for zero fields. If your store holds a larger `MaxPayload` or `MaxCodec`, set it there. With typed jobs, assign the result to `Config.Store.Runtime`. The room then no longer follows `Workers`. The profile has [starting values for memory and disk](PROFILE.md#calibration-and-provision), measured with the limits of `sqlite-wal-v1`.

### Stop the workers

To stop one `Run`, cancel its `ctx`. To stop every `Run` on the queue for the rest of the session, call `StopDelivery`. In both cases, `Run` takes no new records and waits for the running handlers. After `StopTimeout`, it cancels their contexts with the cause `worker.ErrStopping`. Without a `StopTimeout`, it waits for as long as they run.

**Close the queue only after `Run` returns, and pass a new context to `Close`.** If `Close`, `Abort`, or a fault ends the session first, the queue refuses to release an interrupted attempt, and the next `Open` counts it as failed. A canceled context, such as the `ctx` that stopped `Run`, can turn `Close` into an `Abort`.

- **Set `StopTimeout` longer than a handler normally takes.** An attempt that a stop cancels does not count, so work that is canceled at every restart never finishes and never becomes dead.
- Return from the handler when its context ends. `Run` cannot end a handler that ignores it, and waits for it. A retry policy that blocks also blocks `Run`.

To finish the remaining work instead, call `StopAdmission`. The queue then accepts no more records, and `Run` returns once the queue is drained. A queue is drained when only four kinds of records remain: dead records, scheduled records that never failed and are not due yet, records whose [limit](#limit-how-often-records-start) is not in the configuration, and records that are blocked behind one of those. It is not drained while such a dead record is due to expire, because the next record of its key can then run. A later session delivers the scheduled ones, and each blocked one after the record before it has ended. A drain does wait for scheduled retries, which can take days, and for records that wait for a limit.

`Run` returns nil after a stop or a drain. The queue is drained only if `ctx.Err()` is nil and the channel from `DeliveryStopped` is still open.

If the queue itself stops, because of `Close`, `Abort`, a fault, or [maintenance](#when-a-session-stops), `Run` cancels the handlers at once and returns the error of the queue. In maintenance, interrupted attempts are still released. The returned error also holds a `*worker.ResultError` for each handler whose result the queue did not confirm. `worker.ResultErrors` returns all of them, while `errors.As` finds only the first. [Reconcile](#resolve-an-unknown) those records before you repeat their effects.

## Retry failed work

Retries need the format `sqlite-wal-v2`. On `sqlite-wal-v1`, `Fail`, `Snooze`, and the other retry methods return `ErrUnsupported`. A nonzero `Config.Retry`, `Config.ReceiptRetention`, `Entry.MaxAttempts`, `Entry.RunAt`, `Entry.SerialKey`, `Entry.LeaveKeyWhenDead`, `Entry.Priority`, `Entry.SkipIfWaiting`, or `Entry.LimitName` returns `ErrInvalidInput`, and so do `Config.PauseRetention` and an entry in `Config.Limits`. To migrate, use [`Resize`](#change-the-limits-or-the-format).

After n failed attempts, a record waits n^4 seconds by default, with 10% jitter either way. The first delays are about 1, 16, 81, and 256 seconds. After 25 failed attempts, about 20 days after the first failure, the record is dead. `worker.Final` makes it dead at once.

To change the delays, set `Config.Retry.Policy`. The policy must support concurrent calls. To change the maximum, set `Config.Retry.MaxAttempts` for the session or `Entry.MaxAttempts` for one record, which takes precedence. A maximum of 1 disables retries.

If you lower the maximum of the session, a ready or scheduled record that has already used it up still gets one more attempt, and is dead if that attempt fails. In that attempt, `Delivery.Attempt` is larger than `Delivery.MaxAttempts`. A record with its own maximum keeps it. Raising the maximum does not revive dead records. Call `RetryNow` for each one before it [expires](#handle-dead-records).

An attempt that is still held when the session ends counts as failed, whether the session ended in a crash, a storage error, `Close`, or `Abort`. The next `Open` counts it, stores the error text `attempt interrupted`, and applies the default delay, not your policy. A record that crashes its process on every attempt therefore becomes dead.

Due times, the retention of dead records, the removal of receipts, and all reported times use the wall clock. If the clock moves back, records wait longer, and `RetryNow` makes them ready. If it moves forward, retries come early, and dead records and receipts go early. **If it jumps forward by more than a retention period, every dead record expires or every receipt of a finished record goes at once, and nothing can undo that.**

### Handle dead records

**A dead record expires 7 days after it became dead. The queue then deletes the payload and the error text, and neither can be recovered.** Until then, a dead record with a `SerialKey` [stops the later records of its key](#run-records-in-order), unless it has [`LeaveKeyWhenDead`](#let-later-records-run). To change the period, set `Config.Retry.DeadRetention`. To keep dead records until you act, set it to a negative value. `Open` [stores the period](#how-the-store-keeps-the-periods), and it applies to records that are already dead.

In every other program that opens the store, such as an operator's tool, set `Config.PauseRetention`. The session then expires no dead records, removes no receipts because of their age, and leaves the stored periods as they are. Also set the `MaxAttempts` of the service, because the store does not keep it and `Open` applies it to attempts that were interrupted.

To act in time, alert when `Snapshot().Store.Retries.Dead` rises above zero. `Records` [lists](#list-the-records) the dead records, the longest dead first, and `ReadPayload` returns the payload of one. `LookupRecord` returns one pending record. Each result has the codec, the failed attempts, and up to 900 bytes of the text of the last error. If the database was almost full, it has the text `error text not stored: database full` instead. For a dead record, `DeadAt` is the time from which the period counts.

List, retry, and drop records from the service itself, such as in an admin endpoint. While the service has the store open, no other program can open it.

Before you act on a dead record, check the destination, because a dead record does not prove that its work had no effect. The session can end after the work succeeds but before its Ack commits. Then choose:

- `RetryNow` makes a scheduled or dead record ready at once. A record with no attempts left runs once more, and is dead again if that attempt fails. A dead record that has [left its key](#let-later-records-run) counts as newly accepted instead. It goes behind the ready records of its priority. While other records of its key wait or run, it is blocked, and otherwise it is ready at once.
- `Drop` gives up on a scheduled or dead record. It deletes the payload and keeps the receipt, so submitting the same entry again changes nothing.

An expired record leaves the same kind of receipt and can no longer be retried. `Lookup` reports it as `StatusExpired`, and a record that you dropped as `StatusDropped`. No method lists expired records, so look them up by ID. `Snapshot().Outcomes.Expired` counts the records that have expired in this session, and the list of dead records no longer has their error text. If you need them, save the count before the session ends and the text while the record is dead.

Expiry runs between commands or at the next `CheckpointInterval`, so it can come slightly late. It continues after `StopAdmission` and `StopDelivery`, and stops when the session needs maintenance. After `StopDelivery`, scheduled records stay scheduled even when they are due.

The period also runs while the store is closed, and records that passed it expire as soon as the store opens. To rescue them after a long outage:

1. Before you open the store, call `Inspect`. It changes no records, and `Store.Retries.Dead` counts the dead ones. It refuses a [restored backup](#back-up-and-restore) without `LOCK`, so skip this step for one.
2. Open the store with `Config.PauseRetention`, and keep the rest of the configuration the same.
3. Retry or drop the records.
4. **Before you end the pause, make sure that every dead record you need is retried or dropped, or set a longer `DeadRetention`.** The period also ran during the pause, so the others expire at once.
5. Close the store, and reopen it without `PauseRetention`.

## Receipts and capacity

Every record keeps its receipt after it has finished, and the receipt counts toward `MaxReceipts`. While that limit is reached, the queue refuses all new work with `ErrCapacity`, even if no record is pending. Receipts go in two ways:

- [Automatically](#remove-receipts-automatically) on `sqlite-wal-v2`, 7 days after the record has finished by default. `MaxReceipts` must hold the receipts of that period, plus those of the pending records.
- When you [retire IDs](#retire-ids), if you know which IDs the source will never submit again. On `sqlite-wal-v1`, this is the only way.

### Retire IDs

With `RetireThrough(producer, n)`, you promise that the source will not submit any ID up to `n` again. This also covers IDs that were never submitted. The queue sets the retirement floor to `n`, refuses later submissions up to it with `ErrRetired`, and deletes the receipts in the background, so the capacity returns a little later. The database file does not become smaller.

- It returns `ErrConflict` if a record up to `n` is still pending. Scheduled and dead records are pending too, so give work with long delays a producer of its own.
- It covers expired records, and `Lookup` then reports `StatusRetired` in place of `StatusExpired`. If the source must know about them, retry or drop its dead records and look for `StatusExpired` before you retire, because a dead record can expire in between.
- It does not refuse IDs whose entries were [skipped](#skip-work-that-already-waits), although their work can still wait under another ID.
- A producer with a retirement floor counts toward `MaxProducers` for the life of the store.
- **Never call it for the producer of a typed job, such as with `Submission.ID`.** All jobs share two producers, the floor is permanent, and `jobs.Open` then refuses the store for good with `ErrRetired`. If it happened, let the old jobs finish with `durable.Open` and `worker.Run`, and use a new directory for `jobs.Open`. The receipts of typed jobs go by their age.

### Remove receipts automatically

On `sqlite-wal-v2`, the queue removes each receipt after its record has been acknowledged, dropped, or expired for 7 days. A producer without a retirement floor goes with its last receipt. Pending records always stay. To change the period, set `Config.ReceiptRetention`. A negative value keeps receipts until you retire their IDs, and without that, the queue ends up refusing all new work.

**The period must be longer than the longest outage plus the longest time after which a source can repeat a submission. If it is shorter, finished work can run twice.** After the removal, `Lookup` reports `StatusAbsent`, and the queue accepts the same ID as new work. The period also runs while the store is closed. After an outage that was too long:

1. Open the store with `Config.PauseRetention`, and keep the rest of the configuration the same.
2. Reconcile the source with the queue.
3. Close the store, and reopen it without `PauseRetention`. The queue then removes the receipts whose period has ended, because it also ran during the pause.

The period applies to receipts that already exist. The queue looks for old receipts at intervals of one tenth of the period, but at least `CheckpointInterval` and at most 1 hour. A receipt can stay longer by that interval and by the length of one search, which grows with the number of receipts and with the load, so leave room for both in `MaxReceipts`. If `MaxReceipts`, `MaxProducers`, or a full database refuses a submission, the queue starts a search early, at most once for each `CheckpointInterval`, so try it again later. `Snapshot().Outcomes.ReceiptsRemoved` counts the receipts removed in this session.

### How the store keeps the periods

`Config.ReceiptRetention` and `Config.Retry.DeadRetention` work in the same way, each on its own:

| Value | Meaning |
| --- | --- |
| zero | the stored period, or 7 days if no session has set one |
| positive, at least 1 millisecond | this period, and `Open` stores it |
| negative | keep forever, and `Open` stores that |

**Removing a period from your code does not bring back the default.** The store keeps the last one. To return to the default, set 7 days. An `Open` that returns an error can also have stored new periods, so check them with `Inspect` if you set a wrong one.

With `Config.PauseRetention`, a session removes no receipts because of their age and expires no dead records, and `Open` stores neither period, even if the configuration sets them. Receipts of retired IDs still go. **A pause does not stop the clock.** The next session without it removes at once whatever came due. Do not leave the pause on in a service, because receipts still count toward `MaxReceipts`. `RetentionPaused` in `Snapshot()` shows it. `ReceiptRetention` and `DeadRetention` in `Snapshot().Store` and in the result of `Inspect` show the stored periods, or the default. A negative value there means forever, which is always so on `sqlite-wal-v1`.

### What fills the store

The text of an `ErrCapacity` names the limit that you reached, and `Snapshot().Store` shows the counts and the pages:

- `MaxPendingItems` and `MaxPendingPayload` count all pending records. Scheduled and dead records keep their payloads, so they can fill the queue.
- `MaxReceipts` counts pending and finished records. A shorter [`ReceiptRetention`](#remove-receipts-automatically) makes room for more.
- `MaxProducers` counts every producer that has a receipt or a retirement floor. A producer with a floor is permanent, and so is every producer if receipts stay forever or the format is `sqlite-wal-v1`.
- `DatabaseLimit` bounds the database file. The WAL and the overhead of the filesystem come on top.

The queue keeps part of `DatabaseLimit` in reserve to finish the work that it has: 32 pages of 4,096 bytes, plus 448 bytes for each pending record, plus 64 bytes for each producer. New records must also leave room for error texts, 1,024 bytes for each pending record, but at most 1/16 of the limit. A submission that does not fit returns `ErrCapacity`, and so does `RetireThrough` for an unknown producer. Submissions succeed again once finished work has freed enough pages. A submission that is too large for an empty store fails every time, and a limit below about 200 KiB accepts no records.

When little more than the reserve is left, the queue still records a failure, but not its error text.

The reserve does not set aside disk space, so a full disk stops the session. If an operation needs a page and none is left in the database, it returns `NotApplied` with `ErrStorage`, and the session stops too. `Open` also returns `ErrStorage` if it has no room to reschedule interrupted attempts. This can happen to a store that an earlier build filled or that `Resize` left without room. The reserve is a margin based on measurements, so an unusual order of operations can also use it up. To recover from a full database, close the queue, call [`Resize`](#change-the-limits-or-the-format) with a larger `DatabaseLimit`, and reopen it with the new limits.

## Run work later

`Entry.RunAt` sets the earliest time of the first delivery. Until then, the record is scheduled, also across restarts. Zero, or a time that has passed, means now. A repeated submission keeps the first accepted time. To change the time, drop the record and submit it under a new ID. `RetryNow` runs it at once.

A due record that is older than the ones of its priority that are now being delivered shares one load in ten of that priority with released and retried records. While a backlog never empties, delayed work above that share falls behind. Many records that become due at the same moment are made ready in the order of their due times, whatever their [priority](#set-priorities).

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

Call it with a sequence of zero when the application starts. In each run, call it before you do the work, so that a run that fails for good does not end the schedule. This handler does both, and `work` stands for your own effect:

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

After any other error, the run does not start its work and waits for a short time. Unlike a failure, a snooze uses up no attempt. If the error lasts, such as `ErrCapacity` from a full `MaxReceipts`, the run is snoozed again and again, and the schedule does no work until you remove the cause. The run never becomes dead, and `OnFailure` does not report a snooze, so log the error and raise an alert for it.

If the application was down or the run was snoozed, the run does its work late. It has submitted the first run after the current time, so the runs that were missed are skipped.

`submitNextRun` never submits a run whose time has passed, so a late retry cannot repeat a finished run. A finished run can still be submitted again if its receipt is removed before the time of the run. That needs a run that ended early, through `RetryNow` or `Drop`, or a clock that moved back. **`Config.ReceiptRetention`, 7 days by default, must be longer than the time between two runs plus the longest step by which the clock can move back.** Set a longer period for a weekly or a monthly schedule. If you use `RetryNow` on several future runs in a row, add the time between two runs for each one.

A function that also submits missed runs needs a longer period than the default, because a late retry can then submit a run that finished long ago. The period must exceed the longest time from the first to the last attempt of one run, about 20 days with the default retries, plus the longest outage.

## Run records in order

Set `SerialKey` to run the records that share a key one at a time, in the order in which the queue accepted them. Records with other keys, or without one, run in parallel as usual. Keys need the format `sqlite-wal-v2`:

```go
entry := durable.Entry{
    ID:        durable.ID{Producer: source, Sequence: number},
    SerialKey: "account-" + account,
    Payload:   payload,
}
```

The next record of a key can run once the one before it is acknowledged, dropped, or expired, or is dead with [`LeaveKeyWhenDead`](#let-later-records-run). A record that waits for a retry, a snooze, or its `RunAt` holds back the later ones of its key. A key belongs to the whole queue, so two producers that use the same key share one line. The queue stores only a hash of the key, so no tool can show it. The hash does not hide a key that can be guessed, such as an account number.

**The order is the order of acceptance.** Submit the records of a key in one batch, or submit each one only after the one before it returned `Applied`. If a submission returns `ErrCapacity` and you submit the next record first, their order is reversed.

**A dead record stops its key**, unless it has [`LeaveKeyWhenDead`](#let-later-records-run). The later records wait until you retry the dead one and it is acknowledged, until you drop it, or until it expires after `DeadRetention`, 7 days by default. If a key must never continue without a decision, set `DeadRetention` to a negative value.

**The line of a stopped key can fill the queue for all others**, because blocked records count toward `MaxPendingItems`, `MaxPendingPayload`, and `MaxReceipts`. Alert when `Snapshot().Store.StoppedKeys` is above zero. It counts the keys that a dead record stops, also those for which nothing waits yet. To find the records that it counts, [list the dead records](#list-the-records) and take those with `StopsKey`. `Blocking` is true if at least one other record waits behind such a record.

- **Do not wait for a later record of the same key while you hold one.** A handler that submits a record with its own key and waits for its result waits forever. So does a loop of your own that keeps a record while it waits in `Receive` for the next one.
- **Do not submit a finished record again after its receipt was removed.** It then runs again, after the records that came after it. To prevent that, [retire its ID](#retire-ids) with `RetireThrough`, or set a longer [`ReceiptRetention`](#remove-receipts-automatically).
- A key runs at most one record for each commit, so many records with few keys are slow. In a test on a laptop with `Synchronized` and batches of 32, 1,000 keys reached about 9,000 records per second, and 10 keys about 1,000.
- With `ProcessCrash`, a power loss can undo recent Acks, so a record can run again after a later one of its key ran. With `Synchronized`, it cannot, if the storage honors sync. A restored backup can repeat records in this way with both settings.
- Repeat a submission with the same key. While the record is pending, another key returns `ErrConflict`.

### Let later records run

Set `LeaveKeyWhenDead` if the later records of a key should run even though one failed for good:

```go
entry := durable.Entry{
    ID:               durable.ID{Producer: source, Sequence: number},
    SerialKey:        "customer-" + customer,
    LeaveKeyWhenDead: true,
    Payload:          order,
}
```

**It fits if the key only keeps two records from running at once, or if a failed record means nothing for the later ones.** In a shop, one charge that failed for good then does not hold back the later orders of the customer. **Do not set it if a later record builds on the result of an earlier one**, such as the steps of one process or the changes of a balance.

- The next record becomes ready, or scheduled if its `RunAt` is still ahead, in the transaction that makes the first one dead. This also holds after `worker.Final` and after a crash during the last attempt, which `OnFailure` does not see.
- The dead record stays until you retry or drop it, or until it [expires](#handle-dead-records). Still alert on `Store.Retries.Dead`, because `Store.StoppedKeys` does not count it.
- **`RetryNow` puts the dead record at the end of the line of its key**, because later records may have run. It counts as newly accepted, so it also goes behind the ready records of its priority, which can take long under a large backlog. It is blocked while other records of the key wait or run, and a blocked record does not expire. If one of those is dead and stops the key, the retried record waits for it too. If it dies again, it leaves again.
- Each record decides for itself, and one without the field still stops the key. Use the same value and the same [priority](#set-priorities) for all records of a key.
- Without a `SerialKey`, the field means nothing, so a function that builds all your entries can always set it. A repeated submission keeps the first value.
- With [`SkipIfWaiting`](#skip-work-that-already-waits), only records with the same value count as equal, and a dead record that you retried makes no entry redundant.

To give up on the dead record too, drop it in `OnFailure`. Without `LeaveKeyWhenDead`, this is also how the later records can run at once. Pass the result of this function to `worker.Config`:

```go
func dropDead(queue *durable.Queue) func(context.Context, worker.Failure) {
    return func(ctx context.Context, failure worker.Failure) {
        if !failure.Result.Dead {
            return
        }
        if _, err := queue.Drop(ctx, failure.Delivery.ID); err != nil {
            slog.ErrorContext(ctx, "drop dead record", "err", err)
        }
    }
}
```

A crash between the failure and the drop leaves the record dead, and without `LeaveKeyWhenDead` also its key stopped. So does an attempt that was interrupted and that `Open` counts as the last one, because `OnFailure` does not see it. List the dead records at each start, and drop them there too.

## Set priorities

Set `Priority` to have urgent records delivered before the others. It needs the format `sqlite-wal-v2`:

```go
entry := durable.Entry{
    ID:       durable.ID{Producer: source, Sequence: number},
    Priority: durable.PriorityHigh,
    Payload:  payload,
}
```

The priorities are `PriorityHigh`, `PriorityNormal`, and `PriorityLow`, and the default is normal. No priority starves another:

| Ready records | Deliveries |
| --- | --- |
| high ones, and any others | nine of ten are high, and one goes to the others |
| normal and low ones | nine of ten are normal, and one is low |
| all three | 90 of 100 are high, 9 are normal, and 1 is low |

An urgent record does not wait for the backlog. When the queue has already loaded its limit of records, it puts loaded ones of a lower priority back. They keep their attempts and load again before later records of their priority, but a released or retried record can still go first. The next `Receive` after the urgent record has loaded returns it, or first one record of a lower priority whose turn it is. If every worker is busy, the urgent record is the first or second to start once a handler ends. Other urgent records that wait go first. A priority never interrupts a handler.

A tenth of the loaded records, rounded up, and at least the last one of each priority stay loaded. If that leaves too little room in `Delivery.Items` or `Delivery.Retained`, such as for very large payloads, the urgent record waits until a handler ends or `Receive` takes more of the loaded records.

- **A large record can hold back urgent ones.** If it is the turn of a less urgent record and that record does not fit in the free part of `Delivery.Retained`, nothing else loads until handlers have freed enough memory. [`Explain`](#find-out-why-a-job-does-not-run) then returns `ReasonMemory` for the records that wait. Raise [`Delivery.Retained`](#process-records), or give large jobs a queue of their own.
- **The shares count records, not time.** Long handlers of low records can hold every worker, and an urgent record then waits for one of them. Give long jobs a queue of their own, in another directory.
- **Use one priority for each `SerialKey`.** An urgent record waits for a less urgent one that comes before it in its key.
- A low record that was released or retried can wait about ten times longer than other low ones, because it shares one load in ten of its priority. Under a full load of all three priorities, that is one delivery in a thousand for all such low records together.
- A repeated submission keeps the first priority. To change it, drop the record and submit it under a new ID. `Priority` in the result of `LookupRecord` and `ListRecords` shows it.
- Alert on the backlog of the priorities that matter to you, with [`BacklogByPriority`](#monitor-the-queue). A backlog of low records is normal under load.

## Limit how often records start

A limit bounds how often records start, how many are held at once, or both. Use it for work that calls an API with a limit of its own. A handler that waits for its turn would hold a worker, and the queue does not do that. Configure the limit at `Open`, and name it in each entry. Limits need the format `sqlite-wal-v2`:

```go
config := durable.Config{Limits: []durable.Limit{
    {Name: "mail-api", Starts: 10, MaxRunning: 3},
    {Name: "daily-report", Starts: 1, Per: 24 * time.Hour},
}}
```

```go
entry := durable.Entry{
    ID:        durable.ID{Producer: source, Sequence: number},
    LimitName: "mail-api",
    Payload:   payload,
}
```

| Field | Meaning |
| --- | --- |
| `Starts` | How many records start in each `Per`, which is one second by default |
| `Burst` | How many can start at once after a pause. The default is one if `Per / Starts` is a second or longer. Otherwise, it is the starts of a tenth of a second, and at least two. |
| `MaxRunning` | How many records callers can hold at once |
| `Unlimited` | Lifts the limit. The other numbers must then be zero. |

**In any span of time T, at most `Burst + Starts * T / Per` records of a limit start.** With `Starts: 10` and the default `Burst`, that is at most 12 in one second. Stay below the real limit of the API, for two reasons. The queue counts when `Receive` chooses a record, and the handler gets it after a commit, so the calls can be closer together than the starts. And every attempt counts, also a retry, a snoozed or released one, and one that never reached the API.

A record that waits for its limit takes no worker and no memory of the queue, and other records go on. Within a limit, the [priorities](#set-priorities) and their shares apply as usual, and retried records get one start in ten. With a slow limit and a long backlog, a retry can therefore wait for ten other starts. `RetryNow` does not go past a limit. **A record that waits for its limit also holds up the later records of its [`SerialKey`](#run-records-in-order),** whatever their limit. If its limit is not configured, they wait until it is.

- **With a `Burst` of one, two starts are never closer together than `Per / Starts`,** but the rate stays a little below the limit, because each delay of the queue is lost. A larger burst makes up for delays.
- **A restart gives no new burst and takes no start away.** The store keeps the state of each rate, so a limit of one start a day also works in a service that restarts every hour. If the wall clock jumps forward between two sessions, one more burst can start. If it jumps back, the limit waits for at most `Burst` times `Per / Starts`. After a machine has slept, a limit can wait longer than it must, by the time of the sleep, until the next restart.
- **`MaxRunning` counts records and not handlers.** It counts from `Receive` until the Ack, `Fail`, `Snooze`, or `Release`. A handler that hangs therefore keeps its place, and one that still runs after its session has ended does not count. `worker.Run` cancels each attempt after its `Timeout`.
- Each queue counts on its own. If two queues call one API, give each a share.
- The records that wait count toward `MaxPendingItems`, so a long line for one API can fill the queue for all others. A [drain](#stop-the-workers) waits for them too, until the last one has started.

A session can have 16 limits. At `Open`, you can change their numbers, add some, and remove some:

- **Records whose limit is missing from the configuration are held back.** Otherwise, a spelling mistake or a rollback of your program would send a whole backlog to the API at once. `SubmitBatch` refuses a new entry with such a name with `ErrUnknownLimit`. [`Queue.Limits`](#monitor-the-queue) shows the limit with `Configured` set to false, and a drain does not wait for its records.
- **To lift a limit,** keep its name and set `Unlimited`. Its records then start like those without a limit.
- **To remove a limit,** first submit no more entries with its name. Remove it from the configuration once `Queue.Limits` shows zero for its `Pending`, which counts all records that have not ended, also the scheduled, blocked, and dead ones.
- **To rename a limit,** configure both names until the records with the old one are gone. Each name has a rate of its own meanwhile, so split the numbers between them.
- The store remembers at most 64 names. `Open` forgets a name that is not configured if no pending record has it and its rate allows a full burst again. If there is no room for a new name, `Open` returns `ErrCapacity`.

A repeated submission keeps the first limit. To change it, drop the record and submit it under a new ID.

### Set the limit of a kind

With typed jobs, name the limit once, where you register the kind. A submission that forgets its limit would otherwise go past it without a sign:

```go
queue, err := jobs.Open(ctx, "/var/lib/shop/queue", jobs.Config{
    OnFailure: jobs.LogFailures(logger),
    Store: durable.Config{Limits: []durable.Limit{
        {Name: "mail-api", Starts: 10, MaxRunning: 3},
    }},
})
if err != nil {
    return err
}
jobs.HandleWith(queue, sendWelcome, jobs.KindOptions{LimitName: "mail-api"})
```

`HandleWith` panics if the configuration does not have the limit. `KindOptions` can also set `MaxAttempts`, `Priority`, and [`LeaveKeyWhenDead`](#let-later-records-run). They apply to every job of the kind from `Submit`, `SubmitWith`, `SubmitBatch`, and [`RelayOutbox`](#relay-typed-jobs).

- **A choice in `jobs.Options` wins, and its zero value means the choice of the kind.** A single submission can therefore name another limit, but it cannot go back to no limit, to the normal priority, to the maximum of attempts of the session, or to stopping its key. To let some jobs past a limit, configure another one with `Unlimited`, and name it in their options.
- **The choices apply when a job is stored.** Jobs that are already in the queue keep their own. If you change or remove the limit of a kind, leave the old one in the configuration until its jobs are gone, or they do not run. If you give a kind its first limit, the jobs that are already stored run without it.
- **After a change, [`SkipIfWaiting`](#skip-work-that-already-waits) does not match older jobs** with another limit, `MaxAttempts`, or `LeaveKeyWhenDead`, or with a lower priority. For a while, one equal job of each form can wait.
- **Kinds that share a `SerialKey` need the same `LeaveKeyWhenDead`,** because each job decides for itself whether it stops the key once it is dead. After a change, an older job still does what it was stored with.
- **If several programs open the store, one after the other, register the kinds in one function that they share.** Otherwise, a program that lacks a choice stores jobs without it, and one that lacks a kind fails its jobs.
- **A submission through `queue.Durable()` knows no kinds,** so its entries need their own `LimitName`. The `Entry` of a `Submission` already has the choices of its kind.

## Skip work that already waits

A source can submit the same piece of work many times, such as "rebuild the index of customer 42" after every change. Set `SkipIfWaiting`, and the queue keeps one waiting record instead of hundreds. This helps when the workers are busy. Set it only for work that repeats, because looking for equal work makes other submissions slower. [When workers are free](#skip-more-when-workers-are-free), combine it with a `SerialKey` or a limit. It needs the format `sqlite-wal-v2`, and it cannot be combined with `RunAt`:

```go
entry := durable.Entry{
    ID:            durable.ID{Producer: source, Sequence: change},
    Payload:       []byte("customer 42"),
    SkipIfWaiting: true,
}
```

The queue skips the entry if an equal record waits. After the last submission that is not a repeat, an attempt of an equal record starts from the beginning, unless you drop the waiting record or it expires. An attempt can count although no handler ran, if the process ends right after its start. A waiting record counts as equal if all of these are true:

- It has the same codec, payload, `SerialKey`, `LeaveKeyWhenDead`, `LimitName`, and `MaxAttempts`, and it was also submitted with `SkipIfWaiting`. Its ID differs. Entries with other bytes are different work, so the payload must name the work and nothing else, such as the customer without a time or a trace ID.
- It is ready, scheduled, or blocked. A record that a handler holds does not count, because the handler may already have read the old state. A dead record does not count either, not even after `RetryNow`.
- Its priority is at least that of the new entry.
- It has not failed yet, or its last failure left it more than one attempt. The maximum at that failure decides, even if a later session has another one.
- With a `SerialKey`, it is the last record in the line of its key. Equal work that alternates with other work of the key is therefore stored each time, because the order requires it.

A skipped entry leaves no record and no receipt, so submissions of equal work alone cannot fill the queue, and a skip succeeds even when it is full. Work that keeps failing with few attempts can still add one record each time a record reaches its last attempt. `Skipped` in the result lists each skipped entry with the ID of the record that made it redundant. That record can be an earlier entry of the same batch.

**Every attempt must read the current state from the beginning**, also after a failure or a snooze. A handler that continues from saved progress, or that only polls an external job, misses changes.

**Do not use `Delivery.ID` as an idempotency key for this work.** After a failed attempt whose effect happened, a second attempt can carry a newer state under the same ID, and the destination would refuse it as a repeat. The effect must overwrite the target with the current state, or deduplicate by the version of the state that it read.

In the source:

- Store the change before you submit. The handler must read the state from a place that already has the change, not from a cache or a replica that lags.
- Give each change a new ID from the same producer. With an ID that names the work, such as "customer 42", every later submission would be a repeat, and its change would be lost.
- Treat a skip as done in your own records. `Lookup` reports `StatusAbsent` for a skipped ID. If you submit the same ID again later, the queue can accept it, and the work runs once more. A source that submits all its IDs again at every start gets such extra runs.
- To know when the work is done, follow `WaitingID`, not the skipped ID.

A new change can have to wait for a record that failed or was snoozed before. After 23 failures, that is about 3.2 days with the default delays, and after a snooze, it is as long as the handler chose. `DueAt` says when the waiting record is due, and is zero if the record is ready or blocked. A blocked record waits for the records before it in its key, whose times `DueAt` does not show, and `RetryNow` does not help it. If an entry without a `SerialKey` would wait too long, call `RetryNow`, as this function does:

```go
// submitChange submits an entry with SkipIfWaiting and without a SerialKey. Its work must not wait
// longer than longest for an earlier record that failed or was snoozed.
func submitChange(
    ctx context.Context,
    queue *durable.Queue,
    entry durable.Entry,
    longest time.Duration,
) error {
    result, err := queue.SubmitBatch(ctx, []durable.Entry{entry})
    if err != nil {
        return err
    }
    for _, skipped := range result.Skipped {
        if time.Until(skipped.DueAt) <= longest {
            continue
        }
        _, err := queue.RetryNow(ctx, skipped.WaitingID)
        finished := errors.Is(err, durable.ErrConflict) ||
            errors.Is(err, durable.ErrRetired) || errors.Is(err, durable.ErrNotFound)
        if err != nil && !finished {
            return err
        }
    }
    return nil
}
```

`ErrConflict` means that an attempt has started and finished meanwhile, which serves the change, or that someone dropped the record, which withdraws the change too. `ErrRetired` and `ErrNotFound` mean the same for a record whose ID was retired or whose receipt is gone.

- **Two equal records can run at the same time**, one that is held and one that was accepted after it started. To prevent that, set a `SerialKey`, and [`LeaveKeyWhenDead`](#let-later-records-run) too, because a dead record otherwise stops the key.
- **`Drop` of a waiting record also withdraws the submissions that were skipped because of it.** The same holds for a dead record that is dropped or expires. To keep the work, first submit it again under a new ID, which the queue accepts because a dead record does not count, and then drop the dead one.
- Without a serial key, about one more equal record waits than handlers have held at the same time, because a held record that is released, snoozed, or failed waits beside a newer one. Each higher priority, each record with one attempt left, and each dead record that you retried can add one.
- With `Synchronized`, a skip survives a power loss like any submission, and so does the record that it relies on. With `ProcessCrash`, a power loss can undo that record, and `Lookup` cannot tell a source that a skipped entry lost it. A restored backup has the same effect with both settings.
- A repeated submission with another value of `SkipIfWaiting` keeps the first one.

### Skip more when workers are free

**`SkipIfWaiting` alone skips little while workers are free.** The waiting record starts at once, so the next equal entry finds none, and several run side by side. A `SerialKey` allows one to run and one to wait, but a dead record stops it unless you also set [`LeaveKeyWhenDead`](#let-later-records-run). A limit also sets how often the work starts. This [test](jobs/skip_test.go) submits the same job 300 times, one every 100 milliseconds, to 16 free workers, and each run takes 450 milliseconds:

| Used with `SkipIfWaiting` | Runs | At the same time |
| --- | --- | --- |
| Nothing else | 300 | 5 |
| A `SerialKey` | 68 | 1 |
| A limit with `Starts: 1` and `Per: 10 * time.Second` | 4 | 1 |

For "at most once in ten seconds", use the [limit](#limit-how-often-records-start):

```go
config := durable.Config{Limits: []durable.Limit{
    {Name: "report", Starts: 1, Per: 10 * time.Second},
}}
```

```go
entry := durable.Entry{
    ID:            durable.ID{Producer: source, Sequence: change},
    Payload:       []byte("report"),
    LimitName:     "report",
    SkipIfWaiting: true,
}
```

The first record starts at once. The others are skipped while one waits for its turn, and that one reads the state of the last change. If a run can take longer than ten seconds, also set `MaxRunning: 1`, or two can run side by side. A limit counts all records with its name, so give each piece of work that needs its own ten seconds a limit of its own. With typed jobs, you can [name the limit for the kind](#set-the-limit-of-a-kind).

## Submit jobs with a database transaction

If a change in your own database needs a job, a crash between the commit and `SubmitBatch` loses the job. To prevent that, write the job into an outbox table in the transaction of the change. The package `durable/outbox` then copies the rows to the queue. If a crash makes it submit a row again, the queue recognizes the ID and keeps one job while it has the [receipt](#receipts-and-capacity). A row that the queue [skipped](#skip-work-that-already-waits) has no receipt, so the queue can accept it then, and its work runs once more. The relay needs the format `sqlite-wal-v2` and `Synchronized`.

This table is for SQLite, and `orders` stands for your own table. The [tested example](outbox/example_test.go) has the complete source, also with the settings of the database:

```sql
CREATE TABLE IF NOT EXISTS outbox(
    sequence INTEGER PRIMARY KEY AUTOINCREMENT CHECK(sequence > 0),
    producer BLOB NOT NULL CHECK(length(producer) = 16),
    codec TEXT NOT NULL,
    payload BLOB NOT NULL,
    serial_key TEXT NOT NULL,
    settled_at INTEGER,
    refused TEXT CHECK(refused IS NULL OR settled_at IS NOT NULL)
) STRICT;
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;
```

If you use `Priority`, `RunAt`, `MaxAttempts`, `LimitName`, `SkipIfWaiting`, or `LeaveKeyWhenDead`, add a column for each, and fill in the field of the entry in `Unsettled`. Otherwise, the job gets the default, or with [typed jobs](#relay-typed-jobs) the choice of its kind.

**Set `synchronous=FULL`, or a power loss can keep the job and lose the change.** The driver `mattn/go-sqlite3` selects `NORMAL` by default. In its data source name, use `?_journal_mode=WAL&_synchronous=FULL&_txlock=immediate`. With `_txlock=immediate`, a transaction waits for the write lock at its start. Without it, one that reads first and then writes fails if the relay or another writer commits in between. On macOS, also run `PRAGMA fullfsync=1` on each connection, as the example does.

Write the change and the row in one transaction. After the commit, wake the relay without blocking. `wake` is a channel with room for one value:

```go
func (s *orderStore) PlaceOrder(ctx context.Context, customer, item string) error {
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    // After a Commit, this does nothing.
    defer func() { _ = tx.Rollback() }()

    _, err = tx.ExecContext(
        ctx, "INSERT INTO orders(customer, item) VALUES(?, ?)", customer, item,
    )
    if err != nil {
        return err
    }
    _, err = tx.ExecContext(
        ctx, "INSERT INTO outbox(producer, codec, payload, serial_key) VALUES(?, ?, ?, ?)",
        s.producer[:], "ship-v1", []byte(item), "customer-"+customer,
    )
    if err != nil {
        return err
    }
    if err := tx.Commit(); err != nil {
        return err
    }

    select {
    case s.wake <- struct{}{}:
    default:
    }
    return nil
}
```

The source reads the rows that are not settled yet, and records what happened to them:

```go
func (s *orderStore) Unsettled(ctx context.Context, limit int) ([]durable.Entry, error) {
    rows, err := s.db.QueryContext(ctx, `
        SELECT producer, sequence, codec, payload, serial_key FROM outbox
        WHERE settled_at IS NULL ORDER BY sequence LIMIT ?`, limit)
    if err != nil {
        return nil, err
    }
    defer func() { _ = rows.Close() }()

    var entries []durable.Entry
    for rows.Next() {
        var entry durable.Entry
        var producer []byte
        err := rows.Scan(
            &producer, &entry.ID.Sequence, &entry.Codec, &entry.Payload, &entry.SerialKey,
        )
        if err != nil {
            return nil, err
        }
        // The schema allows only 16 bytes.
        entry.ID.Producer = [16]byte(producer)
        entries = append(entries, entry)
    }
    return entries, rows.Err()
}

func (s *orderStore) Settle(ctx context.Context, results []outbox.Result) error {
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer func() { _ = tx.Rollback() }()

    for _, result := range results {
        var refused sql.NullString
        if result.Refused != nil {
            refused = sql.NullString{String: result.Refused.Error(), Valid: true}
        }
        // The last condition keeps the first result of a row that is settled again.
        _, err := tx.ExecContext(ctx, `
            UPDATE outbox SET settled_at = unixepoch(), refused = ?
            WHERE producer = ? AND sequence = ? AND settled_at IS NULL`,
            refused, result.ID.Producer[:], result.ID.Sequence)
        if err != nil {
            return err
        }
    }
    return tx.Commit()
}
```

Run one relay beside your workers. `logProblem` stands for your own function, which gets everything that delays or refuses rows:

```go
err := outbox.Run(ctx, queue, outbox.Config{
    Source:    store,
    OnProblem: logProblem,
    Wake:      store.wake,
})
```

`Run` returns nil after `ctx` is canceled and after `StopAdmission`, and otherwise the error of the queue or of the last `Settle`. A stop can take up to about 10 seconds for a call of the source and 10 more for one of `OnProblem`. **Close the queue and the database only after `Run` returns.**

| Problem | What the relay does |
| --- | --- |
| `ProblemReading` | `Unsettled` failed, took longer than 10 seconds, or returned rows that it must not return. The relay submits none of them and reads again after `PollInterval`, 1 second by default. |
| `ProblemSettling` | `Settle` failed. The relay repeats it with the same results after each `PollInterval`, and reads and submits nothing until it succeeds. |
| `ProblemNoRoom` | The queue is full, or it does not have the limit or the [kind](#relay-typed-jobs) of the row. The row and those behind it wait, and the relay tries again after `PollInterval`. If this goes on although the workers keep up, look at [what fills the store](#what-fills-the-store). Some causes do not end by themselves: dead records, receipts or producers at their limit, or a payload that `DatabaseLimit` has no room for. |
| `ProblemRefused` | The queue refused the row with `ErrInvalidInput`, `ErrConflict`, or `ErrRetired`. The relay settles it with the [reason](#refused-rows) and goes on with the next one. |

After each of these problems, the relay waits for `PollInterval` before the next pass. A table with a bad row in every batch therefore moves at most `BatchItems` rows, 64 by default, for each `PollInterval`.

### Relay typed jobs

With typed jobs, write the kind and the JSON from `jobs.Encode` into the codec and the payload, and call `RelayOutbox` in place of `outbox.Run`. It gives each row [the choices of its kind](#set-the-limit-of-a-kind) for the fields that the row leaves at zero, so the table needs a column only for choices that differ between jobs of a kind:

```go
err := queue.RelayOutbox(ctx, outbox.Config{
    Source:    store,
    OnProblem: logProblem,
    Wake:      store.wake,
})
```

Register all kinds before you call it, because `Handle` and `HandleWith` panic afterward. Several calls can run at once, each with a table of its own. `queue.Close` stops `RelayOutbox`, which then returns nil or the error of the last `Settle`, and waits for it. Close your database after the queue. A source or an `OnProblem` that ignores its canceled context blocks `Close`. **Do not call `queue.Close` from the source or from `OnProblem`**, because it would wait for itself.

A row of an unknown kind, such as after a rollback to an older program, waits together with the rows behind it. The relay reports `ProblemNoRoom` with `jobs.ErrUnknownKind` and the ID of the row, until a program that knows the kind starts. In two cases, a row of an unknown kind does not wait. If the queue already has the job of the row, the relay settles it as usual. If the queue would refuse the row for another reason, such as its size, the relay [refuses it](#refused-rows).

**A row whose kind no program will ever register blocks its table for good.** This happens in three cases:

- SQL that you wrote by hand put a misspelled or empty kind into the codec.
- You removed a kind while rows of it were unsettled.
- Only your own wrapper around `queue.Dispatch` handles the kind.

If the work is not owed, mark the row by hand as settled, with the reason in `refused`. Otherwise, register the kind. For a kind that only a wrapper handles, use a table of its own with `outbox.Run`.

### Rules for the outbox table

The relay cannot check these rules. Breaking one can lose, repeat, or reorder jobs:

- **Never use an ID twice** for the life of the queue. The queue takes a second job with an old ID for a repeat and drops it. `AUTOINCREMENT` keeps SQLite from using the number of a deleted row again. **Give each table a producer of its own**, because two tables number their rows alike. After a restored backup, a recreated table, a reset sequence, or a failover to a replica that lagged, use a new producer for new rows.
- **Never change a row after its commit**, except for its mark, and return the stored codec, payload, and serial key from `Unsettled`. If a new release encoded them differently, the queue would refuse a row whose job it already has.
- **Relay each row to one queue only, with one relay at a time for each table.** Two queues would both run a job, because each has its own receipts, and two relays can reorder rows. Only one process can open a queue, so processes that share a table have different queues, and the table needs a column that names the queue. A lock in the database does not replace the column. A process that takes over the lock has another queue and would run the unsettled rows again.
- **With a `SerialKey`, return the rows of each key in the right order.** In SQLite, the numbers follow the commits, because there is only one writer. [Postgres needs a lock](#use-postgres).
- **Select the rows by their mark**, never by a number above the last one, because a row with a lower number can commit later.
- **Keep refused rows, and raise an alert.** What to do depends on the [reason](#refused-rows). A refused row does not stop the later rows of its serial key. To stop there instead, return an error from `Settle` for it, which stops the whole relay.
- **Keep settled rows until they are older than the oldest backup of the queue that you would restore**, because [a restore needs them](#old-rows-and-restores).
- **Do not call [`RetireThrough`](#retire-ids) with a number at or above that of a row that is unsettled or that an open transaction can still commit**, because the queue then refuses the row.
- **Set [`ReceiptRetention`](#remove-receipts-automatically) longer than your database can be away after a crash.** If a row is settled only after the receipt of its job is gone, the job runs again.
- Put constraints into the schema. A row that `Unsettled` cannot decode stops the relay.
- If urgent rows must not wait behind the backlog of the table, use a table and a `Run` for each priority. The tables can share a queue, but each needs its own producer, and the order of a `SerialKey` does not hold across tables.

A row whose `LimitName` is not in `Config.Limits` of the queue is not refused. Like a row that does not fit, it waits together with the rows behind it, and the relay reports `ProblemNoRoom` with `ErrUnknownLimit`, until you open the queue with that [limit](#limit-how-often-records-start).

### Refused rows

| `Refused` wraps | What to do |
| --- | --- |
| `ErrInvalidInput` | The queue does not have the job. Remove the cause, such as a low `MaxPayload`, and set `settled_at` and `refused` to NULL. |
| `ErrConflict` | The queue has or had a job with this ID and other content. Find out why before you do anything else. With a new ID, the work can run twice. |
| `ErrRetired` | The queue never accepts this ID again, and the work may have run. If it is still owed, add a row with a new ID whose payload [carries the original effect key](external-effects.md#keep-source-intent-in-an-outbox). |

### Old rows and restores

If the table has a column for the queue, restrict both statements to one queue.

**Take both times earlier than the backup by more than the clocks can differ.** `settled_at` comes from the clock of the database, and the time of the backup can come from another machine. If a clock lags or was set back, a time that is too late leaves out rows, and their jobs are lost. An hour too early changes nothing for a job whose receipt the queue still has. A row that was [skipped](#skip-work-that-already-waits) has no receipt, so its work can run once more.

This statement deletes old settled rows. `?` is a time in seconds before the oldest backup of the queue that you would restore. It keeps the refused rows. Delete each of those yourself once you have resolved it:

```sql
DELETE FROM outbox WHERE settled_at < ? AND refused IS NULL;
```

**After you restore a backup of the queue, make the rows unsettled again that were settled since the backup.** The restored queue does not have their jobs. Run this statement before you start the relay, where `?` is a time before the backup. A row too many changes nothing while the queue has its receipt, so run the relay in the session with `PauseRetention` until it has settled these rows:

```sql
UPDATE outbox SET settled_at = NULL WHERE settled_at >= ? AND refused IS NULL;
```

Also look again at the rows that were refused with `ErrConflict` since the backup, because the restored queue may not have their jobs anymore.

If the queue is lost and has no backup, nothing shows which settled jobs had finished. Make those rows unsettled again whose work your own database does not show as done. Their jobs can run a second time, so the destination must [recognize the ID](external-effects.md).

**After you restore a backup of your own database, jobs can repeat.** Rows that are unsettled in the backup are submitted again under their old IDs. Their jobs run again if the receipts are gone. The queue also keeps jobs whose change the restore removed. Use a new producer for new rows, because the database gives out the numbers since the backup again.

### Use Postgres

The statements in this section are not tested here. The table and the index are the same except for the types:

```sql
CREATE TABLE IF NOT EXISTS outbox(
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    producer bytea NOT NULL CHECK(octet_length(producer) = 16),
    codec text NOT NULL,
    payload bytea NOT NULL,
    serial_key text NOT NULL,
    settled_at timestamptz,
    refused text CHECK(refused IS NULL OR settled_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;
```

In the queries, write `$1`, `$2`, and so on for each `?`, and `now()` for `unixepoch()`. Pass times as `time.Time`. Leave `synchronous_commit` on. If it is `off`, a crash of the database can lose the change and keep the job.

**With a `SerialKey`, lock before you insert.** Postgres gives out numbers before the commit, so a higher number can commit first. Start the transaction with a lock on what the key stands for, and hold it until the commit. The statement must return a row, because it locks nothing if the row does not exist. `FOR NO KEY UPDATE` is enough, and unlike `FOR UPDATE`, it does not block inserts of rows that refer to this one. Leave the cache of the sequence at 1, its default, because sessions that cache numbers use them out of order:

```sql
SELECT 1 FROM customers WHERE id = $1 FOR NO KEY UPDATE;
```

### Use another database

Nothing here is tested with other databases. Check these points in the documentation of yours:

- The database never gives out a number again, also not after you delete rows and restart it.
- A commit is on the disk before it returns.
- The order of the numbers within a `SerialKey` follows the commits, or a lock sees to that.
- An index finds the unsettled rows without a walk over the settled ones.

## Operate a store

### Monitor the queue

These calls show the state of the queue. `Snapshot` returns cached counts for the whole queue, so use it to monitor the queue and not to reconcile an ID. `Lookup` returns the status of IDs that you know, with the times at which each record was accepted and finished. Both times are zero on `sqlite-wal-v1` and for a record that was accepted there. They come from the wall clock, so after a clock step their difference can be wrong or negative. `LookupRecord` returns the attempts, the times, and the last error of one pending record, and `Held` and `HeldSince` in its result show whether a caller holds the record and since when. [`Explain`](#find-out-why-a-job-does-not-run) says why a record does not run, and [`Records`](#list-the-records) lists them.

| Value in `Snapshot()` | Meaning |
| --- | --- |
| `Store.Counts`, `Store.PageCount`, `Store.FreePages` | [What fills the store](#what-fills-the-store) |
| `Store.Retries.Dead` | Dead records. Alert when it rises above zero, because they expire. |
| `Store.Retries.Scheduled` | Scheduled records with a failed attempt |
| `Store.Delayed` | Scheduled records that never failed |
| `Store.Blocked` | Records that wait for an earlier one with the same `SerialKey` |
| `Store.StoppedKeys` | Keys that a dead record [stops](#run-records-in-order). Alert when it rises above zero, because the later records of these keys do not run. `StopsKey` is true for the dead records that cause it. Records with [`LeaveKeyWhenDead`](#let-later-records-run) do not count. |
| `Store.ReceiptRetention`, `Store.DeadRetention` | [The stored periods](#how-the-store-keeps-the-periods), negative for forever |
| `RetentionPaused` | The session applies neither period. A service should not run this way for long. |
| `Outcomes.Expired`, `Outcomes.ReceiptsRemoved` | Expired records and removed receipts in this session |
| `Outcomes.Skipped` | Entries in this session that were [skipped](#skip-work-that-already-waits), because equal work already waited |
| `Delivery.Receivers` | `Receive` calls that wait. This is not the number of free workers, because `worker.Run` makes one call for all of its free workers. If it stays zero while `BacklogSince` gets older, all workers are busy, or none runs. Once delivery has stopped, it is always zero. |
| `Delivery.Held`, `Delivery.Loaded` | Records that callers hold, and records that the next `Receive` can take. `Delivery.ItemsLimit` limits both together, and `Delivery.RetainedLimit` limits their memory in `Delivery.Retained`. |
| `BacklogSince` | How far delivery is behind |
| `BacklogByPriority` | The same for each [priority](#set-priorities). Alert on those that matter to you. |

`BacklogSince` is the time at which the next record that was not loaded yet became ready, or zero without one. `BacklogByPriority` has this time for each priority, and `BacklogSince` is the oldest of them. Both ignore the records that handlers hold. They also ignore records that became ready behind the current position of their priority, through a release, a retry, a due time, or the end of an earlier record with the same `Entry.SerialKey`, and records that made room for a more urgent one. With serial keys, the age can be too small, because the next record may have been unblocked a moment ago while records behind it have been ready for longer. For one record, `LookupRecord` returns the same time as `ReadyAt`.

Records with a `LimitName` do not count in either, because they wait by design. `Queue.Limits` returns what matters for each [limit](#limit-how-often-records-start), also from cached values: how many records callers hold and since when, when the next start is possible, and `BacklogSince` for its records. If `HeldSince` is long ago and `Held` has reached `MaxRunning`, a handler that hangs stops the limit. `Ready` counts the ready records that no caller holds, and `Limit` has the numbers that apply, so a page can show "3 of 3". `Pending` counts all records of the limit that have not ended. Also alert if `Configured` is false and `Pending` is above zero, because those records do not start in this session. A limit without records can also stay in the list with `Configured` set to false, until the first `Open` after its rate allows a full burst again.

### Find out why a job does not run

`Explain` answers this for one pending record. It needs the format `sqlite-wal-v2`. Call it from the service itself, such as in an admin endpoint, because no other program can open the store meanwhile:

```go
// whyNot returns a sentence such as "scheduled for a retry at 14:05 UTC after 3 failed attempts".
func whyNot(ctx context.Context, queue *durable.Queue, id durable.ID) (string, error) {
    explanation, err := queue.Explain(ctx, id)
    if errors.Is(err, durable.ErrNotFound) {
        // The record is not pending, so Lookup says what became of it.
        statuses, err := queue.Lookup(ctx, []durable.ID{id})
        if err != nil {
            return "", err
        }
        return statuses[0].Kind.String(), nil
    }
    if err != nil {
        return "", err
    }
    return explanation.String(), nil
}
```

The sentence is for people and can change with each release. A program uses `Reason`:

| `Reason` | Meaning | What to do |
| --- | --- | --- |
| `ReasonHeld` | A caller holds the record, since `Record.HeldSince`. | If that is too long ago, look at the handler. An attempt has no time limit of its own, so a loop without a timeout can hold a record until the session ends. |
| `ReasonLoaded` | The record is ready and loaded, and waits for a `Receive`. | If `Delivery.Receivers` is zero, all workers are busy, or none runs. If a `Receive` waits for room to store the start, the sentence says so. More of `RuntimeConfig.Progress` helps then. |
| `ReasonReady` | The record is ready, but the queue has not loaded it yet. | Compare `Held` and `Loaded` with `ItemsLimit` in `Delivery`. If they reach it together, records must end first, or [raise `Delivery.Items`](#process-records). Otherwise, others go first, or the queue loads the record in a moment. |
| `ReasonMemory` | The record is ready, but the next record to load does not fit in the free part of `Delivery.Retained`. The next one can be this record or another one, also of another priority or limit. Nothing else loads before it, even if it would fit. | Held and loaded records must end first, or [raise `Delivery.Retained`](#process-records). |
| `ReasonLimited` | The record is ready, but its [limit](#limit-how-often-records-start) allows no further start now, or none beyond those of its loaded records, which go first. | Look at `LimitCause`. After `LimitCauseRate`, the next start is at `NextStart`. After `LimitCauseLoaded`, the limit has room, and its loaded records wait for a `Receive`. If `Delivery.Receivers` is then zero, all workers are busy, or none runs. After `LimitCauseRunning`, `LongestHeld` is the record that has been held the longest. After `LimitCauseMissing`, add the limit to `Config.Limits`. |
| `ReasonScheduled` | The record waits for `Record.DueAt`, for its `RunAt`, a retry, or a snooze. | To run it at once, call `RetryNow`. |
| `ReasonBlocked` | An earlier record of the same `SerialKey` is not finished. `Head` is the one that holds the key. | Look at `Head`. If it is dead, it [stops its key](#run-records-in-order), and `ExpiresAt` is when it expires. |
| `ReasonDead` | The record has no attempts left. `ExpiresAt` is when it expires, or zero if this session does not expire it. | [Retry or drop it](#handle-dead-records). |

- **If `DeliveryStopped` is true, the record does not run in this session, whatever the reason says.** After `StopDelivery` or in [maintenance](#when-a-session-stops), only a new session delivers records.
- If `AdmissionStopped` is true, a [drain](#stop-the-workers) does not wait for a scheduled record that never failed, nor for one that is blocked behind it. The sentence says so, and a later session runs them.
- The answer describes one moment, and a ready record can start right after it. The queue does not promise a place in line, because the priorities, the released and retried records, and large records change the order all the time.
- The queue cannot know whether a worker process is healthy, or whether a handler for a codec exists. A handler that hangs looks the same as one that is slow.

`Record.LastError` has the text of the last error. It holds whatever the handler put into it, which can be sensitive.

### List the records

`Records` goes through all pending records of one list. Each record has its codec, attempts, times, and last error, but not its payload:

```go
for record, err := range queue.Records(ctx, durable.RecordQuery{List: durable.ListDead}) {
    if err != nil {
        return err
    }
    fmt.Println(record.ID.Sequence, record.Codec, record.DeadAt, record.LastError)
}
```

| `List` | Order |
| --- | --- |
| `ListReady` | the most urgent [priority](#set-priorities) first, and within it as accepted, whatever the limit, without the records that callers hold |
| `ListHeld` | the longest held first |
| `ListScheduled` | due first |
| `ListRetrying` | only the records that failed before, by ID |
| `ListDead` | dead the longest first, which also expire first |
| `ListBlocked` | the records of each `SerialKey` together, in their order. The keys follow in the order of their hashes. |

`Codec` in the query keeps only the records with that codec. An empty one keeps all, so no query finds only the records without a codec. No list has the finished records, so look those up by ID.

To show one page at a time, call `ListRecords`. It returns at most `Limit` records and a cursor for the next page. The most is 256, which is also the default. A page never has more records than fit in a quarter of `Ordinary.Retained` with the largest codec, but at least one. With the default settings, 256 fit if `MaxCodec` is at most 2 KiB. `Records` reads pages of the same size. The cursor is text that fits into a URL. It works only with the same query, except that `Limit` can change, only in the same store, and for `ListHeld` only in the same session. `ListRecords` returns `ErrInvalidInput` for any other cursor and for a damaged one.

- **A page can be short or empty although more records follow**, because of the memory above, and because one call reads at most 1,024 rows, and those that do not match count too. Only an empty `Next` ends the list.
- A list is not a snapshot. A record that changes between two pages can appear twice or not at all. Every other one appears exactly once.
- A loop over `Records` can retry or drop the records that it gets. If records that you retry fail and die again meanwhile, they come back at the end of the list, so the loop can go on without an end. Stop it at the first record whose `DeadAt` is after its start.
- Each call takes a turn between the other commands, so many calls in a row slow them down. The [profile](PROFILE.md#reading-records) has the cost.

`ReadPayload` returns the codec, the first bytes, and the full size of the payload of one pending record, also while a handler holds it. Its last argument limits the bytes that it returns and the memory that it reserves in `Ordinary.Retained`. **It does not limit the time.** SQLite loads the whole payload first, into memory of its own, and no other command runs meanwhile. In a test on a laptop, reading 1 byte took less than 0.1 ms for a payload of 1 MiB, about 1 ms for 16 MiB, and about 85 ms for 256 MiB:

```go
payload, err := queue.ReadPayload(ctx, record.ID, 64<<10)
```

A payload can hold personal data, so do not log it or show it to everyone who can see the queue. After a record has finished, its payload is gone, and `ReadPayload` returns `ErrNotFound`.

### Show a status page

The package `durable/statuspage` has a web page for the people who operate the queue. It shows what this guide describes above: the state and the counts, the [limits](#limit-how-often-records-start), the lists of pending records, and for each record why it does not run and its last error. It needs the format `sqlite-wal-v2`, and it uses no scripts and no external files.

**The page has no sign-in. Put it behind the one of your application, also on localhost.** Without that, everyone who can reach the server can read it, and other programs on the same machine can too. **Any website that an operator visits can then also read the page and retry or drop records**, because it can point its own host name at the address of your server, such as 127.0.0.1. This is called DNS rebinding. The page refuses changes that a browser sends from another site, and it lets other sites only link to it. But after a rebinding the browser takes both for the same site, and the page does not check the host name. A sign-in stops this, because the browser does not send its cookie or password to the other name.

Mount the handler in the server of your application at a path that ends with a slash, and give the same path as `Prefix`. `requireOperator` stands for your own sign-in, and the [tested example](statuspage/example_test.go) has a simple one with a password:

```go
page, err := statuspage.NewHandler(queue, statuspage.Config{Prefix: "/admin/queue"})
if err != nil {
    return err
}
mux.Handle("/admin/queue/", requireOperator(password, page))
```

With typed jobs, pass `queue.Durable()`. The handler expects the full path of each request, so you do not need `http.StripPrefix`.

Your application can link to a record. Its address is `Prefix + "/records/" + ID.String()`, and [`jobs.KeyID`](#repeat-a-submission) returns the ID of a job with a key. For a job from an [outbox table](#submit-jobs-with-a-database-transaction), the ID is the producer and the sequence of its row, and the [shop](../examples/shop/shop.go) links each order to its job this way. After the record has finished, its page says so while the queue has the [receipt](#receipts-and-capacity). Once the receipt is gone, the address has the status 404.

| Field of `Config` | Effect |
| --- | --- |
| `Prefix` | The path of the page. Every link starts with it. Empty means the root of the server. |
| `AllowChanges` | Adds buttons that retry and drop records, also one that retries all dead records of a page. It is off by default, and the page then refuses every change. |
| `TrustedOrigins` | Origins that can also send changes, such as `https://ops.example.com`, in lower case and without a default port, as browsers send them. You need it only behind a proxy that changes the host name of the requests. |
| `OnChange` | Gets each change that someone asked for: the action, the ID, the decision, and the error. Use it to log who did what. |
| `FormatPayload` | Shows the payloads. It gets the context of the request and a `durable.Payload`, and returns the text for the page, which shows at most 256 KiB of it. `Data` has at most the first 64 KiB, and it was cut if it is shorter than `Size`. `statuspage.JSON` indents JSON and quotes everything else, so it suits typed jobs. It shows the beginning of a cut payload as it is. |

- **Payloads are hidden by default, because they can hold personal data.** With `FormatPayload`, everyone who can open the page can read them. Your function can leave out what they should not see.
- **The page of a record always shows the text of its last error.** It holds whatever your handler put into it, which can be sensitive.
- **To log who changed what, set `OnChange` and let your sign-in put the user into the context of the request.** The [tested example](statuspage/example_test.go) shows both. `OnChange` runs after the change and before the answer, also for a change that the queue refused. Its context has the values of the request, but it does not end if the browser leaves and has no deadline, so give slow work a time limit of its own. If the process dies right after a change, `OnChange` does not see it.
- **`AllowChanges` has no roles.** Everyone who can open the page can then drop a record, which deletes its payload for good. To let some people only read, mount two handlers at two paths.
- **Everyone who can open the page can slow the queue down**, because its reads run between the commands of your application. In a test on a busy laptop with `ProcessCrash`, one caller made about 600 submissions a second in the median. Beside one loop that reloaded a filtered list over 33,000 records, it made about 250. The handler lets only one request at a time ask the queue, so 64 such loops were not much worse, with about 240 a second. Each handler has a line of its own, so two of them can ask at the same time.
- With `FormatPayload`, SQLite loads the whole payload for each view of a record, however large it is. This guide has the [times of `ReadPayload`](#list-the-records).
- A change does nothing if the state or the number of failed attempts of the record has changed since the page was shown. The page checks this right before the change, so a retry at the same moment as a drop can slip through, and the drop then deletes work that was about to run again. If the page reports an unknown result, look at the record before you try again.
- The overview comes from `Snapshot` and `Limits`, so it also works under load and after the queue has stopped. Each other request waits for at most 2.5 seconds for its turn, and then for at most 2.5 seconds for the queue. "Retry selected" and "Retry all on this page" stop after that time, and the page says how many records it did not try. If the queue is too busy or has stopped, the page has the status 503.
- **The page cannot know whether a worker process is healthy, or whether a handler for a codec exists.** If many records are ready and no `Receive` call waits, all workers are busy, or none runs.
- These limits do not include how long a client takes to send a form or to read a page. Set `ReadTimeout` and `WriteTimeout` in your `http.Server`.
- It shows only the queue that its own process has open. For a closed store, call [`Inspect`](#offline-operations).

### When a session stops

If the WAL grows above `WALRefusal`, 64 MiB by default, or a checkpoint is blocked, the session needs maintenance. Until you open the queue again, it accepts and delivers no records, and it refuses every other change, including `AckBatch`, `Fail`, `Snooze`, `RetryNow`, `Drop`, and `RetireThrough`. **Work that finishes now cannot be acknowledged, so it can run again after you reopen the queue.** A commit that crosses the threshold still counts. `Lookup`, `LookupRecord`, `Explain`, `ReadPayload`, `ListRecords`, and `Release` still work. A storage error also ends the session. In both cases, the channel from `Stopping` closes:

1. Stop the sources and the workers. Keep a note of the effects that you know succeeded, by ID.
2. After the workers have returned, release the attempts that a loop of your own still holds, and close the queue. `worker.Run` releases its own.
3. Fix the reported cause. For a WAL that is too large or a blocked checkpoint, end other readers of the database and call `Maintain`.
4. Open the queue again.

### Files

The queue directory holds `queue.sqlite3`, `queue.sqlite3-wal`, `queue.sqlite3-shm`, and `LOCK`. It must contain only the files of the queue, except that the queue ignores a regular file named `.DS_Store`, which the macOS Finder writes into folders that a person opens.

- **Do not remove, replace, or hard-link the files of a running queue.** Records can then disappear without an error.
- **Never delete the WAL or `LOCK` to recover from an error.** The WAL can hold the newest records. Remove them only together with the whole store, when you restore a backup or start over.
- **Do not copy the files of an open queue.** [Back up](#back-up-and-restore) a closed one.
- **Do not delete `queue.sqlite3-journal` if `Open` refuses a directory because of it.** It can hold what is needed to undo an unfinished change to the database. Stop every process that uses the directory, and run `sqlite3 queue.sqlite3 'PRAGMA journal_mode=WAL'` in it, which undoes the change and removes the file. If `Open` then reports `database page format`, nothing was ever stored, so delete the directory.

`Open` can notice a lost WAL only until the first checkpoint, and only if the creation of the store had finished. It then returns `ErrStorage`, also if the first commit in the WAL is damaged. After a checkpoint, `queue.sqlite3` is a valid older store without its WAL. If the WAL is damaged after its first commit, SQLite drops the damaged part and everything after it, so later records disappear without an error.

If a crash, a canceled context, or a second process interrupts the first `Open` of a directory, the next `Open` finishes the job. If `queue.sqlite3` is missing from a store that was complete, `Open` returns `ErrStorage`, because a new database would hide the loss. A store from an earlier build gets this protection only after this build has opened it once. The [profile](PROFILE.md#creation-and-validation) describes the steps and such stores.

To start over with an empty queue, close it and delete the whole directory. **This deletes every record, including the pending ones, and every receipt, so finished work that is submitted again runs again.**

### Back up and restore

To back up, close the queue, and then copy `queue.sqlite3` and, if it exists, `queue.sqlite3-wal`. **Keep the service stopped until the copy ends.** No call of this package holds the lock during a copy, so a program that opens the queue before the end can spoil the backup. Copying the files of an open queue is not supported.

A restore also brings back the past. Records submitted after the backup are missing, and work that finished after it runs again, so its effects must be safe to repeat.

**Open a restored store with `Config.PauseRetention` first.** The periods for receipts and dead records also ran while the backup lay on disk. Without the pause, the queue can lose records and repeat work. It can expire dead records at once, which deletes their payloads for good. It can also remove the receipts of finished work, which can then run twice. This can happen even with a recent backup, because each period starts when a record died or finished, not when you made the backup.

To restore a backup:

1. Stop every process that opens the queue.
2. Use an empty directory, or remove all old files from it, including `LOCK`. If a WAL from another moment or another store stays beside the database, SQLite applies it and can replace the records in the database, and `Open` cannot notice this.
3. Copy `queue.sqlite3` and, if the backup has one, `queue.sqlite3-wal` into the directory. Both must come from the same moment. The backup does not need `LOCK`.
4. Open the store with `Config.PauseRetention`, and keep the rest of the configuration the same. For a `sqlite-wal-v1` store, leave it out, because that format removes nothing. Call `Open` before any offline operation, because those refuse a directory without `LOCK`. `Inspect` therefore cannot show the stored durability, so take it from the code of the service. Leave the fields of `Config.Policy` at zero if you do not know the limits.
5. Retry or drop the dead records, and reconcile the source with the queue. If you use an outbox table, [make the rows unsettled again](#old-rows-and-restores) that were settled since the backup, start the relay, and wait until it has settled them.
6. Close the store, and reopen it without `PauseRetention`. **Everything whose period has ended goes then, so retry or drop the dead records that you need first.** The backup also holds the periods of its time, so set yours if they have changed since.

### Upgrade to a later release

**[Back up](#back-up-and-restore) the store before you open it with a later release, because there is no way back.** A later release may add to a `sqlite-wal-v2` store when it opens it, such as a column, a table, or an index. A program with an older release then gets `ErrUnsupported` and changes nothing, so upgrade every program that opens the store together.

Such an addition can need free pages. If the store is nearly full, raise its `DatabaseLimit` with [`Resize`](#change-the-limits-or-the-format) before the upgrade.

`Inspect` never changes the format of a store, and neither does `Open` in this release. Only `Resize` does, from v1 to v2.

### Offline operations

`Inspect`, `Maintain`, `ChangeDurability`, and `Resize` work on a closed queue. Stop and join the workers, and close the queue first. While another owner has the directory open, they return `ErrInUse`, and while they run, no other owner can open it. They never create a store or finish a creation. For a directory without `queue.sqlite3` or without `LOCK`, they return `ErrStorage` and name the missing file.

`Inspect(ctx, directory, ids)` validates and syncs the store, including a WAL that a crash left, and returns its counts and the status of up to 256 IDs. With an error, the whole result is zero. It cannot bring back operations that a power loss undid. Do not open the store between several calls that must agree.

`Maintain(ctx, directory)` empties the WAL and returns free pages to the filesystem, at most 4,096 pages for each call. It changes no records, limits, or durability. It can report finished work together with an error, so check `HasStore` and `HasSizes` before you read the fields that they cover. It needs write access and free disk space. It does not end other readers of the database, and it does not guarantee that the next Ack succeeds. If another call changes nothing, look for the cause in the capacity or the filesystem.

If a `MaintenanceError` comes back, read `WALBytes` only if `WALValid` is set, and the checkpoint fields only if `Checkpoint.Valid` is set. A zero in any other case means unknown.

`ChangeDurability(ctx, directory, expected, next)` syncs the store, checks that `expected` is the stored durability, and commits the change with a sync, whatever the setting. Opening with a different durability returns `ErrConfigMismatch` and never changes it. A change to `Synchronized` protects what the store still has, not operations that were already lost. A change to `ProcessCrash` affects only later operations. After `Unknown`, call `Inspect`.

### Change the limits or the format

`Resize(ctx, directory, request)` changes all limits, the format, or both. `Open` in this release never does. `Resize` keeps the UUID, the records, the retirement floors, their order, and the periods for receipts and dead records.

**A migration from v1 also starts the removal of receipts.** On v1, receipts stayed until you retired their IDs. After the migration, the receipts of finished records go after 7 days, counted from the migration. If a source submits its old work again later than that, such as at each start, all of it runs again. To prevent that, set a longer or a negative `ReceiptRetention` at the first `Open` after the migration.

1. Stop and join the workers, and close the queue.
2. Call `Inspect`. Use its `Store.UUID` as `UUID`, and its `Store.Policy` as `Expected`.
3. Copy `Expected` to `Next`, and edit the limits. To migrate from v1, set `Next.Format` to `durable.FormatV2`. A migration back to v1 is not supported.
4. Call `Resize`.
5. Open the queue. Each field of `Config.Policy` that your program sets must have its new value. If you set `Config.Runtime`, start again from what `DefaultRuntime` returns for them.

If the new limits are lower, they must fit all pending records, all receipts, and all producers. `MaxPayload` and `MaxCodec` can become lower only if no finished record has a receipt left, because the store no longer knows the lengths of finished records. Otherwise, `Resize` returns `ErrCapacity`. In that case, open the queue with the old limits, retire the IDs or let their receipts reach the end of their period, wait until `Snapshot().Store.Counts` shows that their receipts are gone, close the queue, and call `Resize` again. A lower `DatabaseLimit` must fit the pages and the length of the file, and free pages still count. Call `Maintain` first, more than once if needed, to return them.

A migration needs disk space for a second copy of the payloads, plus the v2 index on IDs, and then for one of the receipts, in the database and in the WAL. `WALRefusal` does not limit it. If `DatabaseLimit` leaves too little room, migrate with a higher one, call `Maintain`, and lower the limit in a second `Resize`. Limits that `Resize` accepts do not promise that the disk has the space.

After `Unknown`, do not open the store. Call `Inspect`, and compare the UUID and all limits. If it returns `Next`, the change is done. If it returns `Expected`, the change was not stored, and you can repeat the same request. A repeat is always safe, because a `Next` that is already stored returns `Applied`. After an error or any other limits, find the cause first. Never take an error as success, and never let a program undo a resize on its own. [`ExampleResize`](example_test.go) shows these steps.

### Resolve an Unknown

`Unknown` means that the store may or may not have the change. An error never means that a record is absent.

While the session runs, take the next step in the table. `Lookup`, `LookupRecord`, and a repeated call all run after every earlier call, so their answers include it. `Lookup` and `LookupRecord` show the current state of a record, not which call caused it. If the session has stopped, stop and join the workers, close the queue, and call `Inspect` with the IDs, or reopen the queue.

| Call | Next step |
| --- | --- |
| `SubmitBatch` | Call `Lookup`, or repeat the submission with the same IDs and bytes. If an entry has `SkipIfWaiting`, repeat the submission, because `StatusAbsent` can also mean that the entry was [skipped](#skip-work-that-already-waits). |
| `AckBatch`, session still running | Call `Lookup`, or repeat the Ack with the same token. |
| `AckBatch`, session stopped | Reopen the queue. If the record is still pending, receive it again, and check the destination before you repeat the effect. |
| `Fail`, session still running | Call `LookupRecord`. The failure was recorded if `FailedAttempts` is at least the delivery's `Attempt`. `ErrNotFound` means that the record is no longer pending. |
| `Fail`, session stopped | Reopen the queue. The attempt counts either way. `LookupRecord` shows whether the store kept `Final` and the error text. |
| `Snooze`, session still running | Repeat it. `Applied` means that the first one changed nothing, and `ErrStaleToken` that it was applied. |
| `Snooze`, session stopped | Reopen the queue. If the snooze was not stored, `Open` counted the attempt as failed. |
| `Release`, session still running | Repeat it. `Applied` means that the first one changed nothing, and `ErrStaleToken` that the attempt has ended. This also works while the session needs maintenance. |
| `Release`, session stopped | Reopen the queue. If the release was not stored, `Open` counted the attempt as failed on `sqlite-wal-v2`. |
| `RetryNow` | Call `LookupRecord` before you repeat it, because a repeat can grant another attempt. |
| `Drop`, `RetireThrough` | Repeat it. |

**A failed Ack does not allow you to repeat the effect.** The effect already succeeded. Do not repeat `Fail` to find out either, because a second call returns `ErrStaleToken` even if the first one was applied.

## Write your own loop

`worker.Run` handles everything in this section for you. Write a loop of your own if your handlers work on batches, or if you use `sqlite-wal-v1`. A mistake in such a loop loses or repeats work, so start from the [batch example](../examples/batches/main.go), which needs `sqlite-wal-v2`.

The example receives a batch, calls the handler, and reports the result before it receives the next one. A crash therefore costs only the attempts of the batch in the handler, and a successful batch needs one Ack commit instead of one for each record. An error fails every record of a batch, so one bad record can use up the attempts of the others. To avoid that, report each record on its own if the handler can tell which one failed.

### Receive records

`Receive` returns up to `limit` records, but never more than `Delivery.ReceiveItems`. If you set that above `Batches.AckItems`, 256 by default, acknowledge a full batch in parts. To raise `Batches.AckItems`, raise `Group.Operations` to at least the same value. Above 1,148, `Progress.Retained` must also exceed its default of 256 KiB, and the profile has [its minimum](PROFILE.md#parameterized-working-memory-ledger). Each record comes with a token, which identifies the attempt. A token works only until the attempt ends or the session closes, except that you can repeat an `AckBatch` while the session accepts changes and the receipt exists. It protects the queue from an old worker, but not the destination.

- Only the caller that received a record may work on it. An attempt has no time limit, so the queue never takes a record back during a session.
- Once `Receive` has taken a record, a canceled context does not stop it.
- Call `Receive` from one goroutine or a few, and hand the records to your workers. Each change of the queue wakes every waiting `Receive`, so hundreds of them slow it down.
- On v2, `Receive` commits the start of each attempt before it returns, and `Release` also writes, so a full disk can stop the session in either call. On v1, neither writes.

Records of a higher [priority](#set-priorities) come first, but the others keep a share. Within a priority, ready records load in the order in which they were accepted. A record that was blocked usually loads before those that were accepted later, once the one before it ends. Released or retried records get a share of the loads. Each of them loads eventually, even under a backlog that never empties, but the wait grows with their number.

**Report the records that you hold without waiting to receive more.** If the next record does not fit in the free part of `Delivery.Retained`, the queue makes room with loaded records of lower priorities. If that is not enough, nothing else loads until an Ack, `Fail`, `Snooze`, `Release`, or `Drop` frees enough space for it, or until a further `Receive` lets more records of lower priorities make room. To hold more large records at once, set [`Deliveries`](#process-records).

### Resolve each attempt

Resolve every attempt that you do not acknowledge:

- Call `Fail` when you tried the work and it failed. The attempt counts, and the record waits before its next attempt. With `Final` in the request, the record is dead at once. An error from `worker.Final` has no such effect here.
- Call `Snooze` when the work cannot run yet. The attempt does not count, and the record waits for the delay that you choose.
- Call `Release` when you did not try the work, or stopped it because of a shutdown. The attempt does not count, and the record is ready at once.

**Stop using the delivery before any of these calls, because another attempt can start.**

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
        _, err := queue.Release(ctx, delivery.Token)
        return err
    }
    _, err := queue.Fail(ctx, durable.FailRequest{
        Token: delivery.Token,
        Err:   workErr,
        Final: errors.Is(workErr, errRejected),
    })
    return err
}
```

This call waits for as long as a service asked for:

```go
_, err := queue.Snooze(ctx, durable.SnoozeRequest{Token: delivery.Token, Delay: retryAfter})
```

On v1, `Fail` and `Snooze` are unsupported, so a loop has two choices for a failed record. It can call `Release`, which delivers the record again without a delay and without a limit on attempts. Or it can stop and report the error, and the record stays pending for the next session.

### Stop your loop

To drain the queue, stop the sources, call `StopAdmission`, and process records until `Receive` returns `ErrDrained`. The queue is then [drained](#stop-the-workers), as for `worker.Run`.

To stop without waiting for the remaining work, call `StopDelivery`, cancel and join your workers, and release the unfinished attempts. **Pass `Release` a context that the stop does not cancel, or it releases nothing.** The channel from `DeliveryStopped` closes once `Receive` takes no more records, for this or any other reason, so a goroutine that is not in `Receive` also notices the stop.

**Close the queue only after every worker and callback has finished.** Otherwise, the next `Open` counts the attempts that they still held. Also join old workers before you reopen the queue, because a token cannot stop the external effects of a worker that still runs. `Close` does not need an empty queue.

### Join the queue with a runner

You can also join the queue with [`runner`](../runner/README.md), but it holds more records than its handlers use:

1. A feeder goroutine calls `Receive` and passes the records to the `SubmitBatch` of the runner.
2. That call returns how many records the runner accepted, also with an error. The runner owns those until its terminal callbacks finish. Stop using the records that it did not accept, and release only them, with a context that the stop does not cancel.
3. In `OnTerminal`, acknowledge only records whose handler succeeded, call `Fail` for failed work, and call `Release` for abandoned work. If one of these calls fails, return the error, which aborts the runner.
4. A second goroutine watches `Stopping` and aborts the runner, because the feeder does not notice that the queue stopped while it waits in `SubmitBatch`.

Avoid these mistakes:

- If an abort interrupts a handler, it must return `runner.PeerCanceled(ctx)` for its records. `ctx.Err()` is an ordinary failure and costs an attempt, and `runner.WholeBatch` turns every error into one.
- The runner does not recover panics. A panic ends the process, and every record that the feeder and the runner hold loses an attempt, not only the one that caused it. Recover inside the handler.
- `Wait` and `Shutdown` return at most `ErrorLimit` failures, 16 by default, and handler failures count too. Record each result that the queue did not confirm on your own.
- A callback must never join its own runner.
- The success counters of the runner do not prove that the queue stored an Ack.
