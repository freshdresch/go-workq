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

By default, 16 functions run at the same time, and the context of each attempt ends after 1 minute. A stop waits 20 seconds before it cancels the functions that still run. An attempt that a stop canceled does not count, and the next start runs the job again. `Workers`, `Timeout`, and `StopTimeout` in `jobs.Config` change this. If one kind needs a shorter time, call `context.WithTimeout` in its function. **If you raise `Timeout`, raise `StopTimeout` too**, or a long job is canceled at every restart and never finishes. `Open` makes room for the largest jobs of all workers, and returns an error if several need more than [512 MiB](#process-records).

**You need few of the options at first.** `jobs.Config` needs only `OnFailure`, and its defaults suit most services. [Choose your settings](#choose-your-settings) lists the questions that lead to the others. Leave an option at zero until you have a reason to set it.

The [runnable example](../examples/jobs/main.go) is a similar program that takes the users as arguments:

```sh
go run ./examples/jobs -directory /path/on/local/disk/welcome-queue 42 43
bazelisk run //examples/jobs -- -directory /path/on/local/disk/welcome-queue 42 43
```

The [shop](../examples/shop/main.go) shows how the features work together. It is a small web server that stores each order together with its job in an [outbox table](#submit-jobs-with-a-database-transaction), charges cards through a payment API with a [limit](#limit-how-often-records-start), sends receipts, and has the [status page](operations.md#show-a-status-page) and [metrics](operations.md#export-metrics) at `/metrics`. A refused card is a normal result, so its job is done. If a charge fails for good, its job is dead, the order needs attention, and the later orders of the customer [still run](#let-later-records-run). With `-every`, it places orders by itself, so there is something to see at once. It prints its address and the password of the status page, which is random unless you set `SHOP_PASSWORD`:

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
| `FreeSerialKeyWhenDead` | Lets the later jobs of the key run [once this one is dead](#let-later-records-run) |
| `LimitName` | [Limits how often or how many](#limit-how-often-records-start) jobs of that name start, such as for one API |
| `SkipIfWaiting` | [Skips the job](#skip-work-that-already-waits) if an equal one waits |

To set `MaxAttempts`, `Priority`, `LimitName`, or `FreeSerialKeyWhenDead` for all jobs of a kind, register the kind with `HandleWith` in place of `Handle`. No submission can then forget them, such as [the limit of an API](#set-the-limit-of-a-kind).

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

Each kind has keys of its own. `jobs.KeyID("send_invoice", "order-123")` returns the ID of the job of that kind with that key, so you need not store the ID. Use it to [look the job up](operations.md#find-out-why-a-job-does-not-run) or to link to it on the [status page](operations.md#show-a-status-page).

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

A new store also holds at most 100,000 pending jobs with 1 GiB of data, 64 KiB for each job, and a database of 8 GiB. To choose [other limits](#limits-of-a-store), set them in `Config.Store.Policy` before the first start, with a `MaxProducers` of at least 2, or change them later with [`Resize`](operations.md#change-the-limits).

## Choose your settings

| Question | Setting |
| --- | --- |
| Can a submission be repeated, such as after a restart or from another job? | A [`Key`](#repeat-a-submission), and a [`ReceiptRetention`](#remove-receipts-automatically) longer than the time after which it can be repeated |
| Must two jobs for the same thing not run at once, or keep their order? | A [`SerialKey`](#run-records-in-order). If a bad job must not stop the later ones, also [`FreeSerialKeyWhenDead`](#let-later-records-run) and few attempts. |
| Can the destination be down, or a job be bad? | [Return an error, `Final`, or `Snooze`](#the-destination-is-down-or-the-record-is-bad) |
| Does an API allow only a certain rate? | [A limit for the kind](#set-the-limit-of-a-kind) |
| Do jobs take longer than 1 minute? | `Timeout`, and a longer `StopTimeout` |
| Do more than 8 jobs arrive a second on average, or can more than 100,000 wait? | [`ReceiptRetention`, `MaxReceipts`, and `MaxPendingItems`](#process-more-jobs) |
| Can your source repeat everything that a power loss undid? | If so, [`ProcessCrash`](#guarantees-and-requirements) is faster. Otherwise, keep `Synchronized`. |

## Read on

To use your own bytes and IDs in place of types, read [use your own bytes and IDs](#use-your-own-bytes-and-ids), [submit records](#submit-records), and [process records](#process-records). Read the other sections when you need them:

- [Retry failed work](#retry-failed-work) and handle dead records
- [Receipts and capacity](#receipts-and-capacity), before you use the queue in production
- [Run work later](#run-work-later), or [on a schedule](#run-a-periodic-job)
- [Run records in order](#run-records-in-order), one at a time for each key
- [Set priorities](#set-priorities), so that urgent records do not wait for the others
- [Limit how often records start](#limit-how-often-records-start), such as those that call one API
- [Skip work that already waits](#skip-work-that-already-waits), so that many changes of one thing need one record
- [Submit jobs with a database transaction](#submit-jobs-with-a-database-transaction), so that a change in your database and its job both happen or neither does
- [Find out why a job does not run](operations.md#find-out-why-a-job-does-not-run), and list what is in the queue
- [Show a status page](operations.md#show-a-status-page) to the people who operate the queue
- [Export metrics](operations.md#export-metrics) for Prometheus, with tested alerts
- [Operate a store](operations.md): monitoring, backup and restore, upgrades, and offline changes
- [Write your own loop](own-loop.md) in place of `worker.Run`

## Terms

| Term | Meaning |
| --- | --- |
| Record | One job. You submit it as a `durable.Entry` with an ID, a codec, and a payload. With a `SerialKey`, it also [runs in order](#run-records-in-order) with the other records of that key. Its [`Priority`](#set-priorities) says how urgent it is. Its `LimitName` names a [limit](#limit-how-often-records-start) for starts. With `SkipIfWaiting`, the queue [skips the entry](#skip-work-that-already-waits) if an equal record already waits. |
| ID | A producer and a sequence. The producer is 16 bytes that name a source, such as a table, a stream, or a schedule. The sequence is a 64-bit number, usually the position of the record in that source. |
| Payload and codec | Your bytes, and your own label for their encoding. The queue stores both and returns them, but interprets neither. |
| Attempt | One delivery of a record to a handler. |
| Ack | The report that an attempt succeeded. The record is then acknowledged. |
| Ready | The record can be delivered now. |
| Scheduled | The record waits for a due time, before its first attempt, after a failure, or after a snooze. |
| Dead | An attempt failed and none are left, or its error was final. The queue does not deliver it again unless you ask, and by default it deletes the payload after 7 days. |
| Pending | Not finished. Ready, scheduled, dead, and blocked records are pending, and so is a record that a handler holds. A blocked record waits for an earlier one with the same `Entry.SerialKey`. A record is finished when it is acknowledged, dropped, or expired. |
| Receipt | What the queue keeps about an ID, also after the record has finished. Because of it, submitting the same record again changes nothing. By default, the receipt of a finished record goes after 7 days. |
| Retirement floor | A sequence that you set for a producer. No ID up to it is accepted again, so the queue can delete their receipts. |
| Session | The time from `Open` to the end of `Close` or `Abort`. |
| Format | The layout of the stored data, `sqlite-wal-v1`. |
| Limits | The fields of `Policy`, such as `MaxReceipts`. |
| WAL | The write-ahead log of SQLite, in the file `queue.sqlite3-wal`. It can hold the newest records. |

## Guarantees and requirements

Delivery is at least once: a crash, a fault, or a failed attempt can repeat it. The queue cannot guarantee that an external effect happens exactly once.

Two durability settings decide what a crash can undo:

- With `Synchronized`, the default, operations that returned `Applied` survive a crash of the application or of the system, if the storage honors sync.
- With `ProcessCrash`, an OS crash or a power loss can undo recent operations that returned `Applied`: submissions, Acks, failures, and retirement floors. Nothing limits how far back the loss reaches. A crash of only the application loses nothing, and a batch is never stored in part.

**Keep `Synchronized` unless your source can submit everything again.** On an Apple M3 Pro, one caller stored about 260 records of 256 bytes a second with `Synchronized` and 7,900 with `ProcessCrash`, each in a call of its own. With 16 callers, it was 2,200 and 13,600, because calls that arrive together share a commit. The profile has [the details of this measurement](PROFILE.md#requirements-and-scope). `SubmitBatch` with many entries narrows the gap too.

With both settings, a power loss can also undo the start or the release of an attempt, so an attempt can go uncounted or count once too often. The [profile](PROFILE.md#retries) says which operation syncs in which mode.

The queue supports Linux on local ext4 and macOS on local APFS, on amd64 or arm64. It needs the Go toolchain of the module, cgo, a C compiler, a private directory, working file locks, and storage that honors sync. On other operating systems and architectures, `Open` returns `ErrUnsupported`. Without cgo, the package does not compile.

**`Open` does not check the filesystem. On an unsupported one, it can succeed and later lose data.** Network filesystems, Windows-mounted WSL paths, and unqualified overlay or FUSE filesystems are not supported. Do not put the queue into a folder that iCloud Drive or another sync client manages, such as `Documents` on many Macs, because the client can copy the database and its WAL at different moments.

A finite set of tests qualified an earlier development format on Linux amd64, on WSL2 with local ext4. The memory measurements also covered only Linux amd64. No platform has been tested with a physical power loss. The [profile](PROFILE.md) has the details, and the [benchmark report](../benchmark/workq/durable.md) has the resource and performance measurements.

On macOS, `Synchronized` commits are slower, because each one flushes the cache of the drive. The profile gives a [measurement](PROFILE.md#requirements-and-scope).

## Use your own bytes and IDs

Use `durable` with `durable/worker` directly if your source numbers its records, such as a table or a stream, or if you want to choose the ID and the codec of each record. **If your IDs are strings or UUIDs, [typed jobs](#submit-typed-jobs) need less code**, also for bytes of your own. Put the bytes into a `[]byte` field, and use the ID as the [`Key`](#repeat-a-submission). JSON stores such a field as base64, which takes a third more space.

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
        MaxPayload: 16 << 10, MaxCodec: 64,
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

The store keeps the limits and the durability. In every `Open`, a field of `Config.Policy` that is zero means the value that the store holds, and a field that is set must match it, or `Open` returns `ErrConfigMismatch`. The durability must always match. The store also keeps the periods for receipts and dead records, which `Open` can change. The other settings belong to one session. **Set the fields of `Policy` only to create a store, and leave them at zero in a service whose store exists.** Otherwise, the service does not start after an operator has [changed a limit](operations.md#change-the-limits). The comments of `Policy` explain each limit, and `Snapshot().Store.Policy` shows the values that apply.

A new store takes these defaults for the fields that are zero:

| Field | Default |
| --- | --- |
| `MaxPayload` | 64 KiB |
| `MaxCodec` | 64 bytes |
| `MaxPendingItems` | 100,000 |
| `MaxPendingPayload` | 1 GiB |
| `MaxReceipts` | 5,000,000, or `MaxPendingItems` if you set that higher |
| `MaxProducers` | 1,024 |
| `DatabaseLimit` | `MaxPendingPayload`, but at least 1 GiB, plus 256 bytes for each of `MaxReceipts`, but at least 7 GiB. This gives 8 GiB with the other defaults. |

A default never becomes lower. If you set a low `MaxReceipts` or `MaxPendingPayload`, also set `MaxPendingItems` or `MaxPayload`, or `Open` returns `ErrInvalidInput`.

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
| `Unknown`, error | The call can still run, or it may have committed. Keep the IDs, and [find out](operations.md#resolve-an-unknown). |

- Take each ID from a durable position in the source, or store it before you submit. If the source is a database, use an [outbox table](#submit-jobs-with-a-database-transaction). A retry must use the same producer, sequence, codec, and payload. With other bytes, it returns `ErrConflict`, and so does another `SerialKey` while the record is pending. With a new ID, it is a new record, and the work runs again.
- Every value of the producer and the sequence is valid. The codec and the payload can be empty.
- **Do not copy a name longer than 16 bytes into the producer.** Two names with the same first 16 bytes are then the same producer. If both submit the same sequence, codec, and payload, the second submission looks like a repeat, so it returns `Applied` and its job never runs. Use `ProducerID`, which returns the first 16 bytes of the SHA-256 hash of the name. The result for a name never changes, so you can store it:

  ```go
  id := durable.ID{Producer: durable.ProducerID(name), Sequence: sequence}
  ```
- Do not change the entries during the call. After it returns, you can reuse them, even after `Unknown`.

**Use few producers.** Every new producer counts toward `MaxProducers`. If each record gets a producer of its own, such as a random UUID with a sequence of 1, the queue [above](#use-your-own-bytes-and-ids) refuses new producers with `ErrCapacity` after 256 records.

**If your IDs are strings or UUIDs, make the sequence from a hash.** Use one producer for the whole source:

```go
// eventID returns the ID of an event whose source names it with a string, such as a UUID.
func eventID(name string) durable.ID {
    hash := sha256.Sum256([]byte(name))
    return durable.ID{
        Producer: durable.ProducerID("events"), Sequence: binary.BigEndian.Uint64(hash[:8]),
    }
}
```

Put the whole name into the payload too. If two names ever have the same 64 bits, the payloads then differ, and the second submission returns `ErrConflict`. With equal payloads, the queue would take the second record for a repeat and never run it. Do not call [`RetireThrough`](#retire-ids) for such a producer, because its sequences have no order. The [tested example](example_test.go) submits an event twice.

If the queue is full, that is, if a submission would exceed `MaxPendingItems`, `MaxPendingPayload`, `MaxReceipts`, or `MaxProducers`, or if it does not fit in the database, it returns `NotApplied` with `ErrCapacity`. The session continues, and you can submit again once there is room. These submissions return `NotApplied` with `ErrInvalidInput`:

- a payload above `MaxPayload` or a codec above `MaxCodec`
- a batch of more than `Batches.SubmitItems` entries, 256 by default, or above `Batches.SubmitEncoded` bytes, at least 2 MiB by default
- a batch that contains the same ID twice

If an error is about one entry, such as `ErrConflict` or `ErrRetired`, `errors.As` finds a `*durable.RecordError` with its ID.

Limit the number of concurrent callers, because no setting bounds the total memory. The profile lists [what the budgets leave out](PROFILE.md#memory-outside-the-budgets).

A record larger than about 64 MiB can commit and then [stop the session](operations.md#when-a-session-stops). If you submit such records, raise `SQLite.WALRefusal` in the [runtime settings](#use-your-own-bytes-and-ids) first.

### Cancel a record

`Cancel` gives up on a pending record, also while a handler works on it, such as one that hangs. With typed jobs, call it on the durable queue:

```go
result, err := queue.Durable().Cancel(ctx, submission.ID)
```

If nobody holds the record, it is dropped at once, and no handler gets it. If a handler holds it, `Cancel` stores the request, ends the context of the handler with the cause `worker.ErrCanceled`, and returns with `Held` set to true. What the handler returns then decides:

- After nil, the record is acknowledged, because its work is done.
- After any other end, the record is dropped, whatever attempts remain. This also covers a panic, a snooze, and a stop.
- If the session ends first, such as in a crash, the next `Open` drops the record.

**After `Applied`, the record does not start again, also not after a restart.** But a handler that ignores its context runs on, because nothing can stop it from outside. `Cancel` does not wait for it. Until it returns, the record keeps its worker, its [`SerialKey`](#run-records-in-order), and its place in [`MaxRunning`](#limit-how-often-records-start). `Record.Canceled` shows that the request is stored, and `Lookup` says what became of the record. If the program restarts, the record is dropped and holds nothing anymore.

`Drop` does the same for a record that nobody holds, such as an order that was canceled before its processing began. It never disturbs a running handler, and returns `ErrConflict` for a record that one holds. Once that attempt is released, snoozed, or failed, `Drop` works again.

- **Neither can cancel a row of an [outbox table](#submit-jobs-with-a-database-transaction) that is not settled yet.** The queue does not have its record, so both return `ErrNotFound`, and the record runs later. Let the handler check in your own database whether the work is still wanted.
- Both keep the receipt, so submitting the same entry again changes nothing.
- If submissions were [skipped](#skip-work-that-already-waits) because of the record, both withdraw them too. An equal entry that you submit while the record runs is stored.
- You can repeat both, such as after `Unknown`. For a record that is already dropped, they change nothing and return `Applied`. For an acknowledged one, they return `ErrConflict`.
- After a `Cancel`, the work can have had its effect, or a part of it. Check the destination if that matters.
- `RetryNow` of a canceled record returns `ErrConflict`.

## Process records

`worker.Run` receives records, calls a handler for each one, and reports the result to the queue. In this handler, `send` and `errRejected` stand for your own effect and for an error that no retry can fix:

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

The first row that applies decides what happens to the record. If it was [canceled](#cancel-a-record), every row but the first one drops it:

| The handler | The record |
| --- | --- |
| returned nil | is acknowledged, even if the context of the handler had ended |
| panicked | failed this attempt, with a `*worker.PanicError` |
| called `runtime.Goexit`, such as through `t.FailNow` | failed this attempt, and `Run` stops with an error |
| returned an error that wraps `worker.Final` | is dead, even if attempts remain |
| returned an error that wraps `worker.Snooze` | waits for the given delay, and the attempt does not count |
| returned an error after a stop had canceled its context | is [released](#stop-the-workers), so it is ready again and the attempt does not count |
| returned any other error | failed this attempt, and [waits for a retry or is dead](#retry-failed-work) |

The context of a handler ends after `Timeout`, which is 1 minute by default, and when someone [cancels](#cancel-a-record) the record. If the handler returns an ordinary error after `Timeout`, the attempt failed, so a record that always takes too long becomes dead. The context also ends when the handler returns. Work that must outlive the handler needs a context of its own.

After a panic, the process continues, so data that handlers share can be damaged. To stop instead, cancel `ctx` from `OnFailure`, let `Run` return, and exit. The queue stores the text of an error or a panic value, which can hold sensitive data. If a method of the error or the retry policy panics, the record is dead at once, and `HandlerErr` in the `*worker.PanicError` holds the original error.

`OnFailure` is also called when an attempt ended a canceled record. `Failure.Canceled` is then true, so check it before the other fields. `OnFailure` does not see attempts that the end of a session interrupted. `ListRecords` finds the records of those, except canceled ones, which `Open` has dropped. `Snapshot().Outcomes.Canceled` counts the records that this session dropped in this way, and `Snapshot().Recovered` what `Open` did with the attempts that the last session left unresolved.

`OnAttempt` in `worker.Config` and in `jobs.Config` is called for each attempt whose function was called and whose result the queue stored, also for a successful one. It gets the delivery, the start, the duration, the outcome, and the error. Use it to measure your jobs, or let a `metrics.Recorder` [do that](operations.md#export-metrics).

Several calls to `Run` can share a queue. Each gets any of its records, so every handler must accept every kind of record. If your handlers work on batches, [write your own loop](own-loop.md).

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

`DefaultRuntime` takes the defaults of a new store for zero fields. If your store holds a larger `MaxPayload` or `MaxCodec`, set it there. With typed jobs, assign the result to `Config.Store.Runtime`. The room then no longer follows `Workers`. The profile has [starting values for memory and disk](PROFILE.md#calibration-and-provision), measured with an earlier development format and with lower limits.

### The destination is down or the record is bad

The queue cannot tell these cases apart, so the handler must:

- **The record is bad**, and no retry can fix it: return `worker.Final(err)`. The record is dead at once.
- **The destination is down, or it asks you to wait:** return `worker.Snooze(delay)`. The attempt does not count, so an outage makes no record dead, and nothing limits how often you can snooze a record.
- **You do not know:** return the error. With the default 25 attempts, a record survives an outage of days. With 5, it is dead after about 6 minutes, and an outage then kills every record that needs the destination.

**The queue does not store why a record was snoozed**, and it does not call `OnFailure`. The record keeps its last error, and [`Explain`](operations.md#find-out-why-a-job-does-not-run) says only until when it waits. Wrap the reason, such as in `fmt.Errorf("mail server is down: %w", worker.Snooze(time.Minute))`, and log `Err` in `OnAttempt` if the outcome is `worker.OutcomeSnoozed`. Also raise an alert there if the outage lasts. With typed jobs, use `jobs.Final` and `jobs.Snooze`.

### Stop the workers

To stop one `Run`, cancel its `ctx`. To stop every `Run` on the queue for the rest of the session, call `StopDelivery`. In both cases, `Run` takes no new records and waits for the running handlers. After `StopTimeout`, it cancels their contexts with the cause `worker.ErrStopping`. It is 20 seconds by default. With a negative `StopTimeout`, `Run` waits for as long as they run.

**Close the queue only after `Run` returns, and pass a new context to `Close`.** If `Close`, `Abort`, or a fault ends the session first, the queue refuses to release an interrupted attempt, and the next `Open` counts it as failed. A canceled context, such as the `ctx` that stopped `Run`, can turn `Close` into an `Abort`.

- **Set `StopTimeout` longer than a handler normally takes.** An attempt that a stop cancels does not count, so work that is canceled at every restart never finishes and never becomes dead.
- Return from the handler when its context ends. `Run` cannot end a handler that ignores it, and waits for it. A retry policy that blocks also blocks `Run`.

To finish the remaining work instead, call `StopAdmission`. The queue then accepts no more records, and `Run` returns once the queue is drained. A queue is drained when only four kinds of records remain: dead records, scheduled records that never failed and are not due yet, records whose [limit](#limit-how-often-records-start) is not in the configuration, and records that are blocked behind one of those. It is not drained while such a dead record is due to expire, because the next record of its key can then run. A later session delivers the scheduled ones, and each blocked one after the record before it has ended. A drain does wait for scheduled retries, which can take days, and for records that wait for a limit.

`Run` returns nil after a stop or a drain. The queue is drained only if `ctx.Err()` is nil and the channel from `DeliveryStopped` is still open.

If the queue itself stops, because of `Close`, `Abort`, a fault, or [maintenance](operations.md#when-a-session-stops), `Run` cancels the handlers at once and returns the error of the queue. In maintenance, interrupted attempts are still released. The returned error also holds a `*worker.ResultError` for each handler whose result the queue did not confirm. `worker.ResultErrors` returns all of them, while `errors.As` finds only the first. [Reconcile](operations.md#resolve-an-unknown) those records before you repeat their effects.

## Retry failed work

After n failed attempts, a record waits n^4 seconds by default, with 10% jitter either way. The first delays are about 1, 16, 81, and 256 seconds. After 25 failed attempts, about 20 days after the first failure, the record is dead. `worker.Final` makes it dead at once.

To change the delays, set `Config.Retry.Policy`. The policy must support concurrent calls. `FailedAttempt.Codec` tells it what kind of work failed, and for a typed job, it is the kind that was stored. To change the maximum, set `Config.Retry.MaxAttempts` for the session or `Entry.MaxAttempts` for one record, which takes precedence. A maximum of 1 disables retries.

If you lower the maximum of the session, a ready or scheduled record that has already used it up still gets one more attempt, and is dead if that attempt fails. In that attempt, `Delivery.Attempt` is larger than `Delivery.MaxAttempts`. A record with its own maximum keeps it. Raising the maximum does not revive dead records. Call `RetryNow` for each one before it [expires](#handle-dead-records).

An attempt that is still held when the session ends counts as failed, whether the session ended in a crash, a storage error, `Close`, or `Abort`. The next `Open` counts it, stores the error text `attempt interrupted`, and applies the default delay, not your policy. A record that crashes its process on every attempt therefore becomes dead.

Due times, the retention of dead records, the removal of receipts, and all reported times use the wall clock. If the clock moves back, records wait longer, and `RetryNow` makes them ready. If it moves forward, retries come early, and dead records and receipts go early. **If it jumps forward by more than a retention period, every dead record expires or every receipt of a finished record goes at once, and nothing can undo that.**

### Handle dead records

**A dead record expires 7 days after it became dead. The queue then deletes the payload and the error text, and neither can be recovered.** Until then, a dead record with a `SerialKey` [stops the later records of its key](#run-records-in-order), unless it has [`FreeSerialKeyWhenDead`](#let-later-records-run). To change the period, set `Config.Retry.DeadRetention`. To keep dead records until you act, set it to a negative value. `Open` [stores the period](#how-the-store-keeps-the-periods), and it applies to records that are already dead.

In every other program that opens the store, such as an operator's tool, set `Config.PauseRetention`. The session then expires no dead records, removes no receipts because of their age, and leaves the stored periods as they are. Also set the `MaxAttempts` of the service, because the store does not keep it and `Open` applies it to attempts that were interrupted.

To act in time, alert when `Snapshot().Store.Retries.Dead` rises above zero, such as with the [metrics](operations.md#export-metrics). `Records` [lists](operations.md#list-the-records) the dead records, the longest dead first, and `ReadPayload` returns the payload of one. `LookupRecord` returns one pending record. Each result has the codec, the failed attempts, and up to 900 bytes of the text of the last error. If the database was almost full, it has the text `error text not stored: database full` instead. For a dead record, `DeadAt` is the time from which the period counts.

**`OnFailure` does not see every dead record.** It misses those whose last attempt a crash interrupted, and those whose process ended before the call. The metric and the list have them all, but the list also has the old ones at each start. With typed jobs, let both places submit an alert as a job, whose `Key` names this death of the job. `DeadJob` stands for your own type, and its function sends the alert:

```go
// reportDead submits one alert for each death of a job, however often it is called for it.
func reportDead(
    ctx context.Context,
    queue *jobs.Queue,
    id durable.ID,
    kind string,
    attempts durable.Count,
) error {
    if kind == (DeadJob{}).Kind() {
        return nil // An alert that fails must not cause another one.
    }
    key := fmt.Sprintf("%s/%d", id, attempts)
    _, err := queue.SubmitWith(ctx, DeadJob{ID: id.String()}, jobs.Options{Key: key})
    if errors.Is(err, durable.ErrConflict) {
        return nil // An earlier release has reported it with other JSON.
    }
    return err
}

// reportDeadJobs also finds the jobs that died without a call of OnFailure.
func reportDeadJobs(ctx context.Context, queue *jobs.Queue) error {
    dead := durable.RecordQuery{List: durable.ListDead}
    for record, err := range queue.Durable().Records(ctx, dead) {
        if err != nil {
            return err
        }
        err := reportDead(ctx, queue, record.ID, record.Codec, record.FailedAttempts)
        if err != nil {
            return err
        }
    }
    return nil
}
```

Call `reportDead` in `OnFailure` if `failure.Result.Dead` is true, with the `ID`, the `Codec`, and the `Attempt` of `failure.Delivery`. Call `reportDeadJobs` at each start, after you have registered the kinds. Each death then causes one alert, and a job that dies again after `RetryNow` causes another. **Log an error of either call and go on**, because a full queue refuses the alert, and the program must still start to empty it. The next start reports what is missing. If dead jobs stay longer than [receipts](#how-the-store-keeps-the-periods), a start can repeat an old alert. The [tested example](jobs/example_test.go) has the whole setup.

List, retry, and drop records from the service itself, such as in an admin endpoint. While the service has the store open, no other program can open it.

Before you act on a dead record, check the destination, because a dead record does not prove that its work had no effect. The session can end after the work succeeds but before its Ack commits. Then choose:

- `RetryNow` makes a scheduled or dead record ready at once. A record with no attempts left runs once more, and is dead again if that attempt fails. A dead record that has [freed its key](#let-later-records-run) counts as newly accepted instead. It goes behind the ready records of its priority. While other records of its key wait or run, it is blocked, and otherwise it is ready at once.
- `Drop` gives up on a scheduled or dead record, and so does [`Cancel`](#cancel-a-record). It deletes the payload and keeps the receipt, so submitting the same entry again changes nothing.

An expired record leaves the same kind of receipt and can no longer be retried. `Lookup` reports it as `StatusExpired`, and a record that you dropped or canceled as `StatusDropped`. No method lists expired records, so look them up by ID. `Snapshot().Outcomes.Expired` counts the records that have expired in this session, and the list of dead records no longer has their error text. If you need them, save the count before the session ends and the text while the record is dead.

Expiry runs between commands or at the next `CheckpointInterval`, so it can come slightly late. It continues after `StopAdmission` and `StopDelivery`, and stops when the session needs maintenance. After `StopDelivery`, scheduled records stay scheduled even when they are due.

The period also runs while the store is closed, and records that passed it expire as soon as the store opens. To rescue them after a long outage:

1. Before you open the store, call `Inspect`. It changes no records, and `Store.Retries.Dead` counts the dead ones. It refuses a [restored backup](operations.md#back-up-and-restore) without `LOCK`, so skip this step for one.
2. Open the store with `Config.PauseRetention`, and keep the rest of the configuration the same.
3. Retry or drop the records.
4. **Before you end the pause, make sure that every dead record you need is retried or dropped, or set a longer `DeadRetention`.** The period also ran during the pause, so the others expire at once.
5. Close the store, and reopen it without `PauseRetention`.

## Receipts and capacity

Every record keeps its receipt after it has finished, and the receipt counts toward `MaxReceipts`. While that limit is reached, the queue refuses all new work with `ErrCapacity`, even if no record is pending. Receipts go in two ways:

- [Automatically](#remove-receipts-automatically), 7 days after the record has finished by default. `MaxReceipts` must hold the receipts of that period, plus those of the pending records.
- When you [retire IDs](#retire-ids), if you know which IDs the source will never submit again.

### Retire IDs

With `RetireThrough(producer, n)`, you promise that the source will not submit any ID up to `n` again. This also covers IDs that were never submitted. The queue sets the retirement floor to `n`, refuses later submissions up to it with `ErrRetired`, and deletes the receipts in the background, so the capacity returns a little later. The database file does not become smaller.

- It returns `ErrConflict` if a record up to `n` is still pending. Scheduled and dead records are pending too, so give work with long delays a producer of its own.
- It covers expired records, and `Lookup` then reports `StatusRetired` in place of `StatusExpired`. If the source must know about them, retry or drop its dead records and look for `StatusExpired` before you retire, because a dead record can expire in between.
- It does not refuse IDs whose entries were [skipped](#skip-work-that-already-waits), although their work can still wait under another ID.
- A producer with a retirement floor counts toward `MaxProducers` for the life of the store.
- **Never call it for the producer of a typed job, such as with `Submission.ID`.** All jobs share two producers, the floor is permanent, and `jobs.Open` then refuses the store for good with `ErrRetired`. If it happened, let the old jobs finish with `durable.Open` and `worker.Run`, and use a new directory for `jobs.Open`. The receipts of typed jobs go by their age.

### Remove receipts automatically

The queue removes each receipt after its record has been acknowledged, dropped, or expired for 7 days. A producer without a retirement floor goes with its last receipt. Pending records always stay. To change the period, set `Config.ReceiptRetention`. A negative value keeps receipts until you retire their IDs, and without that, the queue ends up refusing all new work.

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

With `Config.PauseRetention`, a session removes no receipts because of their age and expires no dead records, and `Open` stores neither period, even if the configuration sets them. Receipts of retired IDs still go. **A pause does not stop the clock.** The next session without it removes at once whatever came due. Do not leave the pause on in a service, because receipts still count toward `MaxReceipts`. `RetentionPaused` in `Snapshot()` shows it. `ReceiptRetention` and `DeadRetention` in `Snapshot().Store` and in the result of `Inspect` show the stored periods, or the default. A negative value there means forever.

### What fills the store

The text of an `ErrCapacity` names the limit that you reached, and `Snapshot().Store` shows the counts and the pages:

- `MaxPendingItems` and `MaxPendingPayload` count all pending records. Scheduled and dead records keep their payloads, so they can fill the queue.
- `MaxReceipts` counts pending and finished records. A shorter [`ReceiptRetention`](#remove-receipts-automatically) makes room for more.
- `MaxProducers` counts every producer that has a receipt or a retirement floor. A producer with a floor is permanent, and so is every producer if receipts stay forever.
- `DatabaseLimit` bounds the database file. The WAL and the overhead of the filesystem come on top.

The queue keeps part of `DatabaseLimit` in reserve to finish the work that it has: 32 pages of 4,096 bytes, plus 448 bytes for each pending record, plus 64 bytes for each producer. New records must also leave room for error texts, 1,024 bytes for each pending record, but at most 1/16 of the limit. A submission that does not fit returns `ErrCapacity`, and so does `RetireThrough` for an unknown producer. `Snapshot().Store.RecordLimit` is the part of the limit that is left for new records, so compare the pages in use with it. Submissions succeed again once finished work has freed enough pages. A submission that is too large for an empty store fails every time, and a limit below about 200 KiB accepts no records.

When little more than the reserve is left, the queue still records a failure, but not its error text.

The reserve does not set aside disk space, so a full disk stops the session. If an operation needs a page and none is left in the database, it returns `NotApplied` with `ErrStorage`, and the session stops too. `Open` also returns `ErrStorage` if it has no room to reschedule interrupted attempts. This can happen to a store that `Resize` left without room. The reserve is a margin based on measurements, so an unusual order of operations can also use it up. To recover from a full database, close the queue, call [`Resize`](operations.md#change-the-limits) with a larger `DatabaseLimit`, and reopen it with the new limits.

## Run work later

`Entry.RunAt` sets the earliest time of the first delivery. Until then, the record is scheduled, also across restarts. Zero, or a time that has passed, means now. A repeated submission keeps the first accepted time. To change the time, drop the record and submit it under a new ID. `RetryNow` runs it at once.

`Delivery.RunAt` and `Record.RunAt` keep the accepted time, rounded up to a millisecond, in every attempt and also after a retry, a snooze, `RetryNow`, or a restart. They keep a time that had passed too, and they are zero without one.

A due record that is older than the ones of its priority that are now being delivered shares one load in ten of that priority with released and retried records. While a backlog never empties, delayed work above that share falls behind. Many records that become due at the same moment are made ready in the order of their due times, whatever their [priority](#set-priorities).

**With a `SerialKey`, a record holds its key from its submission on, and not only from its `RunAt` on.** A reminder for tomorrow with the key of a customer therefore holds back all later work with that key until then. To run work at a certain time and then in order, submit a job with `RunAt` and no `SerialKey`. Its function submits the real job with the `SerialKey`, and with a [`Key`](#repeat-a-submission) made from the ID of the running job.

### Skip a job that comes too late

A job can run long after its time, such as after a downtime or a failure. With typed jobs, `job.ScheduledAt` is the time for which the job was planned, so the function can compare it with the clock:

```go
jobs.Handle(queue, func(ctx context.Context, job jobs.Job[MorningNews]) error {
    planned := job.ScheduledAt
    if !planned.IsZero() && time.Since(planned) > 2*time.Hour {
        return nil // The morning is over.
    }
    return sendNews(ctx, job.Args.UserID)
})

_, err := queue.SubmitWith(ctx, MorningNews{UserID: user.ID}, jobs.Options{
    RunAt: user.NextMorning(),
})
```

- It is `Options.RunAt`, the `RunAt` of an [outbox row](#submit-jobs-with-a-database-transaction), or the time of a run of a [schedule](#run-a-periodic-job), in `time.Local`. It is zero for a job without one. A time that is not zero therefore does not mean a run of a schedule. `queue.PeriodicRun(job.ID)` recognizes one.
- After `RetryNow`, the planned time can still be ahead.
- **For something that can move, such as a meeting, read its present time from your own data.** A repeated submission with the same `Options.Key` keeps the first time.

### Run a periodic job

With typed jobs, give the queue a schedule after you register the function and before you call `Run`. To change it later, see [Change schedules while the program runs](#change-schedules-while-the-program-runs).

```go
queue, err := jobs.Open(ctx, directory, jobs.Config{
    OnFailure: jobs.LogFailures(logger),
    OnScheduleProblem: func(ctx context.Context, problem jobs.ScheduleProblem) {
        logger.WarnContext(
            ctx, "schedule", "name", problem.Name, "at", problem.ScheduledAt, "err", problem.Err,
        )
    },
})
if err != nil {
    return err
}
jobs.Handle(queue, buildReport)
queue.Schedule(jobs.Periodic{
    Name:  "nightly-report",
    Times: jobs.Daily(3, 0, time.UTC),
    Args:  Report{},
})
```

**The next run is always in the queue, so a restart or a crash does not lose it.** It is a scheduled job, and the [status page](operations.md#show-a-status-page) shows it. A run is a job like any other, with retries and a time limit. It has the maximum of attempts, the priority, and the limit [of its kind](#set-the-limit-of-a-kind).

| Rule | Times |
| --- | --- |
| `jobs.Every(15*time.Minute)` | Multiples of the interval since midnight UTC on January 1, 1970, here at 0, 15, 30, and 45 minutes past each hour. A restart does not move them. |
| `jobs.Daily(3, 0, location)` | Once a day. If a change of the clocks skips the time, the run is at the first moment after the gap. If a day has the time twice, the run is at the first one. |
| a schedule of [`robfig/cron`](https://pkg.go.dev/github.com/robfig/cron/v3), such as from `cron.ParseStandard("CRON_TZ=UTC 0 9 * * MON")` | Those of the expression. Without `CRON_TZ`, it means local time. When the clocks change, this library skips a time that does not exist, and runs twice at one that repeats. `Schedule` refuses `@every`, because its times depend on the moment of the start. Use `jobs.Every`. |

You can write a rule of your own with one method, `Next(after time.Time) time.Time`. It must return soon, because a stop of the queue waits for it.

- **After a downtime, a schedule runs once, late, and not once for each missed time.** If the program ended up to an hour before a run and stayed down past the next one, two runs are late. `job.ScheduledAt` is the planned time, so a function can skip a run that comes too late. The first start runs nothing at once.
- **By default, runs are independent and can overlap**, which fits a report for each day. For a function that does all work that there is, such as a cleanup, set `LatestOnly`. A run then does nothing while another one of the schedule is running, or once a later one has started. **Set it for a frequent schedule**, because failed runs otherwise pile up. With the default retries, a job that runs every second and always fails fills a queue of 100,000 records in about 28 hours. Also when all goes well, `jobs.Every(time.Second)` leaves about 600,000 [receipts](#receipts-and-capacity) in 7 days.
- A run that must not overlap with other jobs can submit an ordinary job with a [`SerialKey`](#run-records-in-order). A schedule has no such key, because its next run would hold the key until its time.
- **A new release applies to runs that are already stored.** They call the function and use the `Args` that the schedule has now. If a schedule is gone, or a stored run that is still ahead does not fit its new times, the run finishes without a call. The options of the kind stay as stored. If you remove a limit, a stored run that names it [waits until the limit is configured again](#limit-how-often-records-start), while the schedule goes on.
- Do not change the name of a schedule, because the queue knows it only by its name.

`OnScheduleProblem` tells you what `OnFailure` cannot, because no function failed:

| `problem.Err` matches | Meaning | What to do |
| --- | --- | --- |
| `jobs.ErrSkippedRun` | A time passed without a call, because an earlier run waits for a worker or for its limit, or with `LatestOnly` because another run is still running | If it happens often, the job takes longer than its interval, or it hangs. |
| `jobs.ErrStaleRun` | A stored run did not fit the schedules of this program and was finished | Nothing, after a schedule was changed or removed. Otherwise, the program did not set the schedule before `Run`, or another program or an older release used this store. |
| an error without a `problem.Name` | `Dispatch` was called without the `Run` of the typed queue, so nothing stores the runs | Call `Run`. |
| any other error | The queue could not store a run, such as with `durable.ErrCapacity`, or the rule gave no time when the schedule started, one that cannot be used, or no answer about a run that is due. The queue tries again after at most a minute, and the run that is due waits. | Remove the cause. No further runs of this schedule are stored until then. |

In `OnFailure`, `queue.PeriodicRun(failure.Delivery.ID)` returns the name of the schedule and the time of the run. `jobs.PeriodicID(name, at)` returns the ID, such as for `Lookup`. **The ID is the same in every store**, so services that send it to one destination as an idempotency key need different names for their schedules.

Schedules need a `MaxProducers` of at least 3 and a `Config.ReceiptRetention` of at least 1 hour, which the defaults meet. A finished run can run again if it ran before its time, such as through `RetryNow`, and its receipt is removed before that time. Only `Run` of the typed queue stores the runs, and not `worker.Run`.

### Change schedules while the program runs

When operators edit the schedules, such as in an admin page or a table, change them without a restart. `queue.SetSchedule(ctx, periodic)` adds a schedule or replaces the one with the same name, `queue.RemoveSchedule(name)` removes one, and `queue.Schedules()` returns the names. All three also work before `Run` and from a function of a job. Make the changes from one goroutine, because concurrent ones take effect in no promised order.

**The queue does not store the schedules, so after a restart, set them again before you call `Run`.** Otherwise, a stored run that comes due finishes without a call, also the late run after a downtime.

This example reads a table with cron expressions. `readSchedules` returns its rows, and only once it has read all of them without an error:

```go
const operatorPrefix = "operator/"

func setFromRow(ctx context.Context, queue *jobs.Queue, row scheduleRow) error {
    times, err := cron.ParseStandard(row.expression)
    if err != nil {
        return err
    }
    return queue.SetSchedule(ctx, jobs.Periodic{
        Name: operatorPrefix + row.name, Times: times, Args: AllReports{},
    })
}

// applyTable gives the queue the schedules of the table. Call it before Run and after each change.
func applyTable(
    ctx context.Context,
    queue *jobs.Queue,
    db *sql.DB,
    logger *slog.Logger,
) error {
    table, err := readSchedules(ctx, db)
    if err != nil {
        return err // Part of a table must not remove the other schedules.
    }

    inTable := make(map[string]bool)
    for _, row := range table {
        inTable[operatorPrefix+row.name] = true
        err := setFromRow(ctx, queue, row)
        if ctx.Err() != nil {
            return ctx.Err()
        }
        if errors.Is(err, durable.ErrStopped) {
            return err // The other rows would fail, too.
        }
        if err != nil {
            logger.WarnContext(ctx, "schedule refused", "name", row.name, "err", err)
        }
    }

    for _, name := range queue.Schedules() {
        if strings.HasPrefix(name, operatorPrefix) && !inTable[name] {
            queue.RemoveSchedule(name)
        }
    }
    return nil
}
```

- **Give the names of operators a prefix**, because all schedules share one set of names. Without one, a row can replace a schedule from the source code.
- **You can set all rows again and again.** If the next two times stay the same, the times count as unchanged, and only the `Args`, the function, and `LatestOnly` are replaced. They apply at once, also to stored runs and to retries.
- **If the times change, the schedule starts again from now**, as after a restart of the program. A stored run of the old times that is still ahead finishes without a call when it comes due, and `OnScheduleProblem` gets `jobs.ErrStaleRun`. One that is late still runs, and the schedule stores no further run until then. A run that has failed before keeps its retries. If a late run is stuck, such as behind a limit, free the schedule with `queue.Durable().Drop(ctx, jobs.PeriodicID(name, at))`.
- To replace a schedule, call only `SetSchedule`. If you remove it first, a run that comes due in between is lost.
- After `RemoveSchedule` has returned, no further run of the schedule starts, and one that is just starting counts as running. Functions that are running go on. A failed run gets no further attempts, unless you set the name again before the next one is due.
- Check a value from a table before you pass it to `jobs.Every` or `jobs.Daily`, because they panic for one that is out of range.
- **A rule must keep its past times while their runs can still wait.** Otherwise, a run that is late or snoozed can finish without a call. A list of dates must therefore not lose its past dates at once. A change from daily to weekdays loses nothing by itself, because the rule from the last start of the schedule still counts for past times. But on a Monday, a change from weekdays to daily leaves the next two times as they are and does not start the schedule again. If you change it back to weekdays on the next Monday, Sunday's run finishes without a call if it is still late or snoozed.
- Each change of the times can leave two runs of the old times in the store until they come due, and they count toward `MaxPendingItems`. To move a single job again and again, use [`Submit` with `Options.RunAt`](#run-work-later) and not a schedule.
- **A rule that hangs stops the storing for all schedules**, without a report, until it returns or the program restarts. Removing the schedule does not help. `SetSchedule` for it hangs too, because it asks the old rule.
- The queue keeps a small state for each name until it is closed, also after a removal. Do not generate names without end, such as one with a date for each day.

After an error, `SetSchedule` has changed nothing, and an old schedule with the name goes on:

| The error matches | Meaning |
| --- | --- |
| `durable.ErrInvalidInput` | A mistake for which `Schedule` panics, such as an empty name, a rule that breaks its contract, or no `OnScheduleProblem`, or a store with a `MaxProducers` below 3 or a `ReceiptRetention` below 1 hour. Rarely, the name shares a hash with another one that the queue has had since `Open`, and a different name then helps. |
| `jobs.ErrUnknownKind` | The kind has no function. Register it before `Run`. |
| `durable.ErrRetired` | `RetireThrough` was called for the producer of the runs. |
| `durable.ErrStopped` or the error of `ctx` | The queue accepts no more records, or the context ended. |

**Do not make a schedule for each of thousands of customers.** One goroutine stores the runs of all schedules, one after the other, and the first runs of 1,000 schedules take about 3 seconds on a Mac. Use one schedule whose function submits a job for each customer. The key makes a retry safe:

```go
// submitReports is the function of one schedule that serves all customers.
func submitReports(
    ctx context.Context,
    queue *jobs.Queue,
    run jobs.Job[AllReports],
    customers []string,
) error {
    for _, customer := range customers {
        options := jobs.Options{Key: run.ID.String() + "/" + customer}
        if _, err := queue.SubmitWith(ctx, CustomerReport{Customer: customer}, options); err != nil {
            return err
        }
    }
    return nil
}
```

### Run a periodic job without typed jobs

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

- **Do not snooze the run after `ErrStopped`.** The queue accepts no more records in this session, and a drain would wait for the snoozed run forever. The run does its work, and the next start of the application submits the next run.
- After any other error, the run waits and does no work. If the error lasts, such as `ErrCapacity`, the schedule stands still, and `OnFailure` does not report a snooze. Log the error and raise an alert for it.
- After a downtime, the run does its work late, and the runs that were missed are skipped.
- **`Config.ReceiptRetention`, 7 days by default, must be longer than the time between two runs plus the longest step by which the clock can move back.** Otherwise, a run that ended early, through `RetryNow` or `Drop`, can be submitted again. A function that also submits missed runs needs a period above the longest time from the first to the last attempt of a run, about 20 days with the default retries, plus the longest outage.

## Run records in order

Set `SerialKey` to run the records that share a key one at a time, in the order in which the queue accepted them. Records with other keys, or without one, run in parallel as usual:

```go
entry := durable.Entry{
    ID:        durable.ID{Producer: source, Sequence: number},
    SerialKey: "account-" + account,
    Payload:   payload,
}
```

The next record of a key can run once the one before it is acknowledged, dropped, or expired, or is dead with [`FreeSerialKeyWhenDead`](#let-later-records-run). A record that waits for a retry, a snooze, or its `RunAt` holds back the later ones of its key. A key belongs to the whole queue, so two producers that use the same key share one line. The queue stores only a hash of the key, so no tool can show it. The hash does not hide a key that can be guessed, such as an account number.

**The order is the order of acceptance.** Submit the records of a key in one batch, or submit each one only after the one before it returned `Applied`. If a submission returns `ErrCapacity` and you submit the next record first, their order is reversed.

**A dead record stops its key**, unless it has [`FreeSerialKeyWhenDead`](#let-later-records-run). The later records wait until you retry the dead one and it is acknowledged, until you drop it, or until it expires after `DeadRetention`, 7 days by default. If a key must never continue without a decision, set `DeadRetention` to a negative value.

**The line of a stopped key can fill the queue for all others**, because blocked records count toward `MaxPendingItems`, `MaxPendingPayload`, and `MaxReceipts`. Alert when `Snapshot().Store.StoppedKeys` is above zero. It counts the keys that a dead record stops, also those for which nothing waits yet. To find the records that it counts, [list the dead records](operations.md#list-the-records) and take those with `StopsKey`. `Blocking` is true if at least one other record waits behind such a record.

- **Do not wait for a later record of the same key while you hold one.** A handler that submits a record with its own key and waits for its result waits forever. So does a loop of your own that keeps a record while it waits in `Receive` for the next one.
- **Do not submit a finished record again after its receipt was removed.** It then runs again, after the records that came after it. To prevent that, [retire its ID](#retire-ids) with `RetireThrough`, or set a longer [`ReceiptRetention`](#remove-receipts-automatically).
- A key runs at most one record for each commit, so many records with few keys are slow. In a test on a laptop with `Synchronized` and batches of 32, 1,000 keys reached about 9,000 records per second, and 10 keys about 1,000.
- With `ProcessCrash`, a power loss can undo recent Acks, so a record can run again after a later one of its key ran. With `Synchronized`, it cannot, if the storage honors sync. A restored backup can repeat records in this way with both settings.
- Repeat a submission with the same key. While the record is pending, another key returns `ErrConflict`.

### Let later records run

Set `FreeSerialKeyWhenDead` if the later records of a key should run even though one failed for good:

```go
entry := durable.Entry{
    ID:                    durable.ID{Producer: source, Sequence: number},
    SerialKey:             "customer-" + customer,
    FreeSerialKeyWhenDead: true,
    Payload:               order,
}
```

**The key is free only once the record is dead. Until then, its retries hold the key, for about 20 days with the defaults.** If the later records must run sooner, also set a low `MaxAttempts`, or return [`worker.Final`](#the-destination-is-down-or-the-record-is-bad) for an error that no retry can fix.

**It fits if the key only keeps two records from running at once, or if a failed record means nothing for the later ones.** In a shop, one charge that failed for good then does not hold back the later orders of the customer. **Do not set it if a later record builds on the result of an earlier one**, such as the steps of one process or the changes of a balance.

- The next record becomes ready, or scheduled if its `RunAt` is still ahead, in the transaction that makes the first one dead. This also holds after `worker.Final` and after a crash during the last attempt, which `OnFailure` does not see.
- The dead record stays until you retry or drop it, or until it [expires](#handle-dead-records). Still alert on `Store.Retries.Dead`, because `Store.StoppedKeys` does not count it.
- **`RetryNow` puts the dead record at the end of the line of its key**, because later records may have run. It counts as newly accepted, so it also goes behind the ready records of its priority, which can take long under a large backlog. It is blocked while other records of the key wait or run, and a blocked record does not expire. If one of those is dead and stops the key, the retried record waits for it too. If it dies again, it frees its key again.
- Each record decides for itself, and one without the field still stops the key. Use the same value and the same [priority](#set-priorities) for all records of a key.
- Without a `SerialKey`, the field means nothing, so a function that builds all your entries can always set it. A repeated submission keeps the first value.
- With [`SkipIfWaiting`](#skip-work-that-already-waits), only records with the same value count as equal, and a dead record that you retried makes no entry redundant.

To give up on the dead record too, drop it in `OnFailure`. Without `FreeSerialKeyWhenDead`, this is also how the later records can run at once. Pass the result of this function to `worker.Config`:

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

A crash between the failure and the drop leaves the record dead, and without `FreeSerialKeyWhenDead` also its key stopped. So does an attempt that was interrupted and that `Open` counts as the last one, because `OnFailure` does not see it. List the dead records at each start, and drop them there too.

Do not wait in `OnFailure` for the record that the drop unblocks. During a drain, it starts only after a handler that still runs has finished, together with its `OnFailure`.

## Set priorities

Set `Priority` to have urgent records delivered before the others:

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

- **A large record can hold back urgent ones.** If it is the turn of a less urgent record and that record does not fit in the free part of `Delivery.Retained`, nothing else loads until handlers have freed enough memory. [`Explain`](operations.md#find-out-why-a-job-does-not-run) then returns `ReasonMemory` for the records that wait. Raise [`Delivery.Retained`](#process-records), or give large jobs a queue of their own.
- **The shares count records, not time.** Long handlers of low records can hold every worker, and an urgent record then waits for one of them. Give long work a queue of its own, in another directory.
- **Use one priority for each `SerialKey`.** An urgent record waits for a less urgent one that comes before it in its key.
- A low record that was released or retried can wait about ten times longer than other low ones, because it shares one load in ten of its priority. Under a full load of all three priorities, that is one delivery in a thousand for all such low records together.
- A repeated submission keeps the first priority. To change it, drop the record and submit it under a new ID. `Priority` in the result of `LookupRecord` and `ListRecords` shows it.
- Alert on the backlog of the priorities that matter to you, with [`BacklogByPriority`](operations.md#monitor-the-queue). A backlog of low records is normal under load.

## Limit how often records start

A limit bounds how often records start, how many are held at once, or both. Use it for work that calls an API with a limit of its own. A handler that waits for its turn would hold a worker, and the queue does not do that. Configure the limit at `Open`, and name it in each entry:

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
| `Burst` | How many can start at once after a pause. The default is one if `Per / Starts` is 200 ms or longer, so for at most 5 starts a second. Otherwise, it is the starts of a tenth of a second, and at least two. |
| `MaxRunning` | How many records callers can hold at once |
| `Unlimited` | Lifts the limit. The other numbers must then be zero. |

**In any span of time T, at most `Burst + Starts * T / Per` records of a limit start.** With `Starts: 10` and the default `Burst`, that is at most 12 in one second. If an API must never get more than N calls in a span, set `Per` to that span, `Burst: 1`, and `Starts` to at most N - 1, such as `Starts: 9` for 10 a second. For one call in a span, set `Starts: 1` and a `Per` that is longer than the span. Leave a margin below that too, for two reasons. The queue counts when `Receive` chooses a record, and the handler gets it after a commit, so the calls can be closer together than the starts. And every attempt counts, also a retry, a snoozed or released one, and one that never reached the API.

A record that waits for its limit takes no worker and no memory of the queue, and other records go on. Within a limit, the [priorities](#set-priorities) and their shares apply as usual, and retried records get one start in ten. With a slow limit and a long backlog, a retry can therefore wait for ten other starts. `RetryNow` does not go past a limit. **A record that waits for its limit also holds up the later records of its [`SerialKey`](#run-records-in-order),** whatever their limit. If its limit is not configured, they wait until it is.

- **With a `Burst` of one, two starts are never closer together than `Per / Starts`,** but the rate stays a little below the limit, because each delay of the queue is lost. In a [measurement](PROFILE.md#retries), a limit of 5 a second lost 1%, and 10% to 20% while other records used all the places of `Delivery.Items`. If the full rate matters more than the distance between two starts, set a `Burst` of two, which makes up for delays.
- **A restart gives no new burst and takes no start away.** The store keeps the state of each rate, so a limit of one start a day also works in a service that restarts every hour. If the wall clock jumps forward between two sessions, one more burst can start. If it jumps back, the limit waits for at most `Burst` times `Per / Starts`. After a machine has slept, a limit can wait longer than it must, by the time of the sleep, until the next restart.
- **`MaxRunning` counts records and not handlers.** It counts from `Receive` until the Ack, `Fail`, `Snooze`, or `Release`. A handler that hangs therefore keeps its place, also after a [`Cancel`](#cancel-a-record), and one that still runs after its session has ended does not count. `worker.Run` cancels each attempt after its `Timeout`, unless that is negative.
- Each queue counts on its own. If two queues call one API, give each a share.
- The records that wait count toward `MaxPendingItems`, so a long line for one API can fill the queue for all others. A [drain](#stop-the-workers) waits for them too, until the last one has started.

A session can have 16 limits. At `Open`, you can change their numbers, add some, and remove some:

- **Records whose limit is missing from the configuration are held back.** Otherwise, a spelling mistake or a rollback of your program would send a whole backlog to the API at once. `SubmitBatch` refuses a new entry with such a name with `ErrUnknownLimit`. [`Queue.Limits`](operations.md#monitor-the-queue) shows the limit with `Configured` set to false, and a drain does not wait for its records.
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

`HandleWith` panics if the configuration does not have the limit. `KindOptions` can also set `MaxAttempts`, `Priority`, and [`FreeSerialKeyWhenDead`](#let-later-records-run). They apply to every job of the kind from `Submit`, `SubmitWith`, `SubmitBatch`, and [`RelayOutbox`](#relay-typed-jobs).

- **An option in `jobs.Options` wins, and its zero value means that of the kind.** A single submission can therefore name another limit, but it cannot go back to no limit, to the normal priority, to the maximum of attempts of the session, or to stopping its key. To let some jobs past a limit, configure another one with `Unlimited`, and name it in their options.
- **The options apply when a job is stored.** Jobs that are already in the queue keep their own. If you change or remove the limit of a kind, leave the old one in the configuration until its jobs are gone, or they do not run. If you give a kind its first limit, the jobs that are already stored run without it.
- **After a change, [`SkipIfWaiting`](#skip-work-that-already-waits) does not match older jobs** with another limit, `MaxAttempts`, or `FreeSerialKeyWhenDead`, or with a lower priority. For a while, one equal job of each form can wait.
- **Kinds that share a `SerialKey` need the same `FreeSerialKeyWhenDead`,** because each job decides for itself whether it stops the key once it is dead. After a change, an older job still does what it was stored with.
- **If several programs open the store, one after the other, register the kinds in one function that they share.** Otherwise, a program that lacks an option stores jobs without it, and one that lacks a kind fails its jobs.
- **A submission through `queue.Durable()` knows no kinds,** so its entries need their own `LimitName`. The `Entry` of a `Submission` already has the options of its kind.

## Skip work that already waits

A source can submit the same piece of work many times, such as "rebuild the index of customer 42" after every change. Set `SkipIfWaiting`, and the queue keeps one waiting record instead of hundreds. This helps when the workers are busy. Set it only for work that repeats, because looking for equal work makes other submissions slower. [When workers are free](#skip-more-when-workers-are-free), combine it with a `SerialKey` or a limit. It cannot be combined with `RunAt`:

```go
entry := durable.Entry{
    ID:            durable.ID{Producer: source, Sequence: change},
    Payload:       []byte("customer 42"),
    SkipIfWaiting: true,
}
```

The queue skips the entry if an equal record waits. After the last submission that is not a repeat, an attempt of an equal record starts from the beginning, unless you drop or [cancel](#cancel-a-record) the record that caused the skip, or it expires. An attempt can count although no handler ran, if the process ends right after its start. A waiting record counts as equal if all of these are true:

- It has the same codec, payload, `SerialKey`, `FreeSerialKeyWhenDead`, `LimitName`, and `MaxAttempts`, and it was also submitted with `SkipIfWaiting`. Its ID differs. Entries with other bytes are different work, so the payload must name the work and nothing else, such as the customer without a time or a trace ID.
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

`ErrConflict` means that an attempt has started and finished meanwhile, which serves the change, or that someone dropped or [canceled](#cancel-a-record) the record, which withdraws the change too. `Lookup` tells them apart once the record has ended. `ErrRetired` and `ErrNotFound` mean the same for a record whose ID was retired or whose receipt is gone.

- **Two equal records can run at the same time**, one that is held and one that was accepted after it started. To prevent that, set a `SerialKey`, and [`FreeSerialKeyWhenDead`](#let-later-records-run) too, because a dead record otherwise stops the key.
- **`Drop` or `Cancel` of a record also withdraws the submissions that were skipped because of it.** This includes a `Cancel` while a handler already works on the record. The same holds for a dead record that is dropped or expires. To keep the work, first submit it again under a new ID, which the queue accepts because a dead record does not count, and then drop the dead one.
- Without a serial key, about one more equal record waits than handlers have held at the same time, because a held record that is released, snoozed, or failed waits beside a newer one. Each higher priority, each record with one attempt left, and each dead record that you retried can add one.
- With `Synchronized`, a skip survives a power loss like any submission, and so does the record that it relies on. With `ProcessCrash`, a power loss can undo that record, and `Lookup` cannot tell a source that a skipped entry lost it. A restored backup has the same effect with both settings.
- A repeated submission with another value of `SkipIfWaiting` keeps the first one.

### Skip more when workers are free

**`SkipIfWaiting` alone skips little while workers are free.** The waiting record starts at once, so the next equal entry finds none, and several run side by side. A `SerialKey` allows one to run and one to wait, but a dead record stops it unless you also set [`FreeSerialKeyWhenDead`](#let-later-records-run). A limit also sets how often the work starts. This [test](jobs/skip_test.go) submits the same job 300 times, one every 100 milliseconds, to 16 free workers, and each run takes 450 milliseconds:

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

If a change in your own database needs a job, a crash between the commit and `SubmitBatch` loses the job. To prevent that, write its record into an outbox table in the transaction of the change. The package `durable/outbox` then copies the rows to the queue. If a crash makes it submit a row again, the queue recognizes the ID and keeps one record while it has the [receipt](#receipts-and-capacity). A row that the queue [skipped](#skip-work-that-already-waits) has no receipt, so the queue can accept it then, and its work runs once more. The relay needs `Synchronized`.

This table is for SQLite, and `orders` stands for your own table. The [tested example](outbox/example_test.go) has the complete source, also with the settings of the database:

```sql
CREATE TABLE IF NOT EXISTS outbox(
    sequence INTEGER PRIMARY KEY AUTOINCREMENT CHECK(sequence > 0),
    producer BLOB NOT NULL CHECK(length(producer) = 16),
    codec TEXT NOT NULL,
    payload BLOB NOT NULL,
    serial_key TEXT NOT NULL,
    run_at INTEGER,
    settled_at INTEGER,
    refused TEXT CHECK(refused IS NULL OR settled_at IS NOT NULL)
) STRICT;
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;
```

`run_at` is the time of `RunAt` in milliseconds, such as `at.UnixMilli()`, or NULL for a record that runs at once. If you use `Priority`, `MaxAttempts`, `LimitName`, `SkipIfWaiting`, or `FreeSerialKeyWhenDead`, add a column for each, and fill in the field of the entry in `Unsettled`. Otherwise, the record gets the default, or with [typed jobs](#relay-typed-jobs) the option of its kind. Do not compute `RunAt` from the clock in `Unsettled`.

**Set `synchronous=FULL`, or a power loss can keep the record and lose the change.** The driver `mattn/go-sqlite3` selects `NORMAL` by default. In its data source name, use `?_journal_mode=WAL&_synchronous=FULL&_txlock=immediate`. With `_txlock=immediate`, a transaction waits for the write lock at its start. Without it, one that reads first and then writes fails if the relay or another writer commits in between. On macOS, also run `PRAGMA fullfsync=1` on each connection, as the example does.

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
        SELECT producer, sequence, codec, payload, serial_key, run_at FROM outbox
        WHERE settled_at IS NULL ORDER BY sequence LIMIT ?`, limit)
    if err != nil {
        return nil, err
    }
    defer func() { _ = rows.Close() }()

    var entries []durable.Entry
    for rows.Next() {
        var entry durable.Entry
        var producer []byte
        var runAt sql.NullInt64
        err := rows.Scan(
            &producer, &entry.ID.Sequence, &entry.Codec, &entry.Payload, &entry.SerialKey, &runAt,
        )
        if err != nil {
            return nil, err
        }
        // The schema allows only 16 bytes.
        entry.ID.Producer = [16]byte(producer)
        if runAt.Valid {
            entry.RunAt = time.UnixMilli(runAt.Int64)
        }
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

With typed jobs, write the kind and the JSON from `jobs.Encode` into the codec and the payload, and call `RelayOutbox` in place of `outbox.Run`. It gives each row [the options of its kind](#set-the-limit-of-a-kind) for the fields that the row leaves at zero, so the table needs a column only for options that differ between jobs of a kind:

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

The relay cannot check these rules. Breaking one can lose, repeat, or reorder records:

- **Never use an ID twice** for the life of the queue. The queue takes a second record with an old ID for a repeat and drops it. `AUTOINCREMENT` keeps SQLite from using the number of a deleted row again. **Give each table a producer of its own**, because two tables number their rows alike. If the ID is also the idempotency key at a service, this includes the tables of other installations that share the account there. After a restored backup, a recreated table, a reset sequence, or a failover to a replica that lagged, use a new producer for new rows.
- **Never change a row after its commit**, except for its mark, and return the stored codec, payload, and serial key from `Unsettled`. If a new release encoded them differently, the queue would refuse a row whose record it already has.
- **Relay each row to one queue only, with one relay at a time for each table.** Two queues would both run a record, because each has its own receipts, and two relays can reorder rows. Only one process can open a queue, so processes that share a table have different queues, and the table needs a column that names the queue. A lock in the database does not replace the column. A process that takes over the lock has another queue and would run the unsettled rows again.
- **With a `RunAt`, return the same time for a row each time.** The queue keeps the first one that it gets, so a time from the clock can differ after a crash.
- **With a `SerialKey`, return the rows of each key in the right order.** In SQLite, the numbers follow the commits, because there is only one writer. [Postgres needs a lock](#use-postgres).
- **Select the rows by their mark**, never by a number above the last one, because a row with a lower number can commit later.
- **Keep refused rows, and raise an alert.** What to do depends on the [reason](#refused-rows). A refused row does not stop the later rows of its serial key. To stop there instead, return an error from `Settle` for it, which stops the whole relay.
- **Keep settled rows until they are older than the oldest backup of the queue that you would restore**, because [a restore needs them](#old-rows-and-restores).
- **Do not call [`RetireThrough`](#retire-ids) with a number at or above that of a row that is unsettled or that an open transaction can still commit**, because the queue then refuses the row.
- **Set [`ReceiptRetention`](#remove-receipts-automatically) longer than your database can be away after a crash.** If a row is settled only after the receipt of its record is gone, the record runs again.
- Put constraints into the schema. A row that `Unsettled` cannot decode stops the relay.
- If urgent rows must not wait behind the backlog of the table, use a table and a `Run` for each priority. The tables can share a queue, but each needs its own producer, and the order of a `SerialKey` does not hold across tables.

A row whose `LimitName` is not in `Config.Limits` of the queue is not refused. Like a row that does not fit, it waits together with the rows behind it, and the relay reports `ProblemNoRoom` with `ErrUnknownLimit`, until you open the queue with that [limit](#limit-how-often-records-start).

### Refused rows

| `Refused` wraps | What to do |
| --- | --- |
| `ErrInvalidInput` | The queue does not have the record. Remove the cause, such as a low `MaxPayload`, and set `settled_at` and `refused` to NULL. |
| `ErrConflict` | The queue has or had a record with this ID and other content. Find out why before you do anything else. With a new ID, the work can run twice. |
| `ErrRetired` | The queue never accepts this ID again, and the work may have run. If it is still owed, add a row with a new ID whose payload [carries the original effect key](external-effects.md#keep-source-intent-in-an-outbox). |

### Old rows and restores

If the table has a column for the queue, restrict both statements to one queue.

**Take both times earlier than the backup by more than the clocks can differ.** `settled_at` comes from the clock of the database, and the time of the backup can come from another machine. If a clock lags or was set back, a time that is too late leaves out rows, and their records are lost. An hour too early changes nothing for a record whose receipt the queue still has. A row that was [skipped](#skip-work-that-already-waits) has no receipt, so its work can run once more.

This statement deletes old settled rows. `?` is a time in seconds before the oldest backup of the queue that you would restore. It keeps the refused rows. Delete each of those yourself once you have resolved it:

```sql
DELETE FROM outbox WHERE settled_at < ? AND refused IS NULL;
```

**After you restore a backup of the queue, make the rows unsettled again that were settled since the backup.** The restored queue does not have their records. Run this statement before you start the relay, where `?` is a time before the backup. A row too many changes nothing while the queue has its receipt, so run the relay in the session with `PauseRetention` until it has settled these rows:

```sql
UPDATE outbox SET settled_at = NULL WHERE settled_at >= ? AND refused IS NULL;
```

Also look again at the rows that were refused with `ErrConflict` since the backup, because the restored queue may not have their records anymore.

If the queue is lost and has no backup, nothing shows which settled records had finished. Make those rows unsettled again whose work your own database does not show as done. Their records can run a second time, so the destination must [recognize the ID](external-effects.md).

**After you restore a backup of your own database, records can repeat.** Rows that are unsettled in the backup are submitted again under their old IDs. Their records run again if the receipts are gone. The queue also keeps records whose change the restore removed. Use a new producer for new rows, because the database gives out the numbers since the backup again.

### Use Postgres

The statements in this section are not tested here. The table and the index are the same except for the types:

```sql
CREATE TABLE IF NOT EXISTS outbox(
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    producer bytea NOT NULL CHECK(octet_length(producer) = 16),
    codec text NOT NULL,
    payload bytea NOT NULL,
    serial_key text NOT NULL,
    run_at timestamptz,
    settled_at timestamptz,
    refused text CHECK(refused IS NULL OR settled_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS outbox_unsettled ON outbox(sequence) WHERE settled_at IS NULL;
```

In the queries, write `$1`, `$2`, and so on for each `?`, and `now()` for `unixepoch()`. Pass times as `time.Time`, and scan `run_at` into a `sql.NullTime`. Leave `synchronous_commit` on. If it is `off`, a crash of the database can lose the change and keep the record.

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
