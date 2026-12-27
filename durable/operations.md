# Operate a store

This guide is for the people who run a program with a durable queue. The [guide to the queue](README.md) explains the [terms](README.md#terms) and how to submit and process work. In the examples, `queue` is a `*durable.Queue`. With typed jobs, it is the result of `queue.Durable()`, a record is a job, its codec is the kind, and its payload is the JSON. To make the effects of a job safe to repeat, read [applying external effects](external-effects.md).

## Monitor the queue

These calls show the state of the queue. `Snapshot` returns cached counts for the whole queue, so use it to monitor the queue and not to reconcile an ID. `Lookup` returns the status of IDs that you know, with the times at which each record was accepted and finished. Both times are zero on `sqlite-wal-v1` and for a record that was accepted there. They come from the wall clock, so after a clock step their difference can be wrong or negative. `LookupRecord` returns the attempts, the times, and the last error of one pending record, and `Held` and `HeldSince` in its result show whether a caller holds the record and since when. [`Explain`](#find-out-why-a-job-does-not-run) says why a record does not run, and [`Records`](#list-the-records) lists them.

| Value in `Snapshot()` | Meaning |
| --- | --- |
| `Store.Counts`, `Store.PageCount`, `Store.FreePages` | [What fills the store](README.md#what-fills-the-store) |
| `Store.Retries.Dead` | Dead records. Alert when it rises above zero, because they expire. |
| `Store.Retries.Scheduled` | Scheduled records with a failed attempt |
| `Store.Delayed` | Scheduled records that never failed |
| `Store.Blocked` | Records that wait for an earlier one with the same `SerialKey` |
| `Store.StoppedKeys` | Keys that a dead record [stops](README.md#run-records-in-order). Alert when it rises above zero, because the later records of these keys do not run. `StopsKey` is true for the dead records that cause it. Records with [`LeaveKeyWhenDead`](README.md#let-later-records-run) do not count. |
| `Store.ReceiptRetention`, `Store.DeadRetention` | [The stored periods](README.md#how-the-store-keeps-the-periods), negative for forever |
| `RetentionPaused` | The session applies neither period. A service should not run this way for long. |
| `Outcomes.Expired`, `Outcomes.ReceiptsRemoved` | Expired records and removed receipts in this session |
| `Outcomes.Canceled` | Records that were [canceled](README.md#cancel-a-record) while a caller held them, and that then ended without an Ack |
| `Outcomes.Skipped` | Entries in this session that were [skipped](README.md#skip-work-that-already-waits), because equal work already waited |
| `Delivery.Receivers` | `Receive` calls that wait. This is not the number of free workers, because `worker.Run` makes one call for all of its free workers. If it stays zero while `BacklogSince` gets older, all workers are busy, or none runs. Once delivery has stopped, it is always zero. |
| `Delivery.Held`, `Delivery.Loaded` | Records that callers hold, and records that the next `Receive` can take. `Delivery.ItemsLimit` limits both together, and `Delivery.RetainedLimit` limits their memory in `Delivery.Retained`. |
| `BacklogSince` | How far delivery is behind |
| `BacklogByPriority` | The same for each [priority](README.md#set-priorities). Alert on those that matter to you. |

`BacklogSince` is the time at which the next record that was not loaded yet became ready, or zero without one. `BacklogByPriority` has this time for each priority, and `BacklogSince` is the oldest of them. Both ignore the records that handlers hold. They also ignore records that became ready behind the current position of their priority, through a release, a retry, a due time, or the end of an earlier record with the same `Entry.SerialKey`, and records that made room for a more urgent one. With serial keys, the age can be too small, because the next record may have been unblocked a moment ago while records behind it have been ready for longer. For one record, `LookupRecord` returns the same time as `ReadyAt`.

Records with a `LimitName` do not count in either, because they wait by design. `Queue.Limits` returns what matters for each [limit](README.md#limit-how-often-records-start), also from cached values: how many records callers hold and since when, when the next start is possible, and `BacklogSince` for its records. If `HeldSince` is long ago and `Held` has reached `MaxRunning`, a handler that hangs stops the limit. `Ready` counts the ready records that no caller holds, and `Limit` has the numbers that apply, so a page can show "3 of 3". `Pending` counts all records of the limit that have not ended. Also alert if `Configured` is false and `Pending` is above zero, because those records do not start in this session. A limit without records can also stay in the list with `Configured` set to false, until the first `Open` after its rate allows a full burst again.

## Find out why a job does not run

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
| `ReasonHeld` | A caller holds the record, since `Record.HeldSince`. | If that is too long ago, look at the handler. An attempt has no time limit of its own, so a loop without a timeout can hold a record until the session ends. To stop it, [cancel the record](README.md#cancel-a-record). If `Record.Canceled` is true, that has happened, and the record ends when its handler returns, or at the next `Open` if the session needs maintenance. |
| `ReasonLoaded` | The record is ready and loaded, and waits for a `Receive`. | If `Delivery.Receivers` is zero, all workers are busy, or none runs. If a `Receive` waits for room to store the start, the sentence says so. More of `RuntimeConfig.Progress` helps then. |
| `ReasonReady` | The record is ready, but the queue has not loaded it yet. | Compare `Held` and `Loaded` with `ItemsLimit` in `Delivery`. If they reach it together, records must end first, or [raise `Delivery.Items`](README.md#process-records). Otherwise, others go first, or the queue loads the record in a moment. If `Record.Canceled` is true, it does not run, and the next `Open` drops it. |
| `ReasonMemory` | The record is ready, but the next record to load does not fit in the free part of `Delivery.Retained`. The next one can be this record or another one, also of another priority or limit. Nothing else loads before it, even if it would fit. | Held and loaded records must end first, or [raise `Delivery.Retained`](README.md#process-records). |
| `ReasonLimited` | The record is ready, but its [limit](README.md#limit-how-often-records-start) allows no further start now, or none beyond those of its loaded records, which go first. | Look at `LimitCause`. After `LimitCauseRate`, the next start is at `NextStart`. After `LimitCauseLoaded`, the limit has room, and its loaded records wait for a `Receive`. If `Delivery.Receivers` is then zero, all workers are busy, or none runs. After `LimitCauseRunning`, `LongestHeld` is the record that has been held the longest. After `LimitCauseMissing`, add the limit to `Config.Limits`. |
| `ReasonScheduled` | The record waits for `Record.DueAt`, for its `RunAt`, a retry, or a snooze. | To run it at once, call `RetryNow`. |
| `ReasonBlocked` | An earlier record of the same `SerialKey` is not finished. `Head` is the one that holds the key. | Look at `Head`. If it is dead, it [stops its key](README.md#run-records-in-order), and `ExpiresAt` is when it expires. |
| `ReasonDead` | The record has no attempts left. `ExpiresAt` is when it expires, or zero if this session does not expire it. | [Retry or drop it](README.md#handle-dead-records). |

- **If `DeliveryStopped` is true, the record does not run in this session, whatever the reason says.** After `StopDelivery` or in [maintenance](#when-a-session-stops), only a new session delivers records.
- If `AdmissionStopped` is true, a [drain](README.md#stop-the-workers) does not wait for a scheduled record that never failed, nor for one that is blocked behind it. The sentence says so, and a later session runs them.
- The answer describes one moment, and a ready record can start right after it. The queue does not promise a place in line, because the priorities, the released and retried records, and large records change the order all the time.
- The queue cannot know whether a worker process is healthy, or whether a handler for a codec exists. A handler that hangs looks the same as one that is slow.

`Record.LastError` has the text of the last error. It holds whatever the handler put into it, which can be sensitive.

## List the records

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
| `ListReady` | the most urgent [priority](README.md#set-priorities) first, and within it as accepted, whatever the limit, without the records that callers hold |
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

## Show a status page

The package `durable/statuspage` has a web page for the people who operate the queue. It shows what the sections above describe: the state and the counts, the [limits](README.md#limit-how-often-records-start), the lists of pending records, and for each record why it does not run and its last error. It needs the format `sqlite-wal-v2`, and it uses no scripts and no external files.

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

Your application can link to a record. Its address is `Prefix + "/records/" + ID.String()`, and [`jobs.KeyID`](README.md#repeat-a-submission) returns the ID of a job with a key. For a job from an [outbox table](README.md#submit-jobs-with-a-database-transaction), the ID is the producer and the sequence of its row, and the [shop](../examples/shop/shop.go) links each order to its job this way. After the record has finished, its page says so while the queue has the [receipt](README.md#receipts-and-capacity). Once the receipt is gone, the address has the status 404.

| Field of `Config` | Effect |
| --- | --- |
| `Prefix` | The path of the page. Every link starts with it. Empty means the root of the server. |
| `AllowChanges` | Adds buttons that retry, drop, and [cancel](README.md#cancel-a-record) records, also one that retries all dead records of a page. It is off by default, and the page then refuses every change. |
| `TrustedOrigins` | Origins that can also send changes, such as `https://ops.example.com`, in lower case and without a default port, as browsers send them. You need it only behind a proxy that changes the host name of the requests. |
| `OnChange` | Gets each change that the page tried: the action, the ID, the decision, and the error. Use it to log who did what. |
| `FormatPayload` | Shows the payloads. It gets the context of the request and a `durable.Payload`, and returns the text for the page, which shows at most 256 KiB of it. `Data` has at most the first 64 KiB, and it was cut if it is shorter than `Size`. `statuspage.JSON` indents JSON and quotes everything else, so it suits typed jobs. It shows the beginning of a cut payload as it is. |

- **Payloads are hidden by default, because they can hold personal data.** With `FormatPayload`, everyone who can open the page can read them. Your function can leave out what they should not see.
- **The page of a record always shows the text of its last error.** It holds whatever your handler put into it, which can be sensitive.
- **To log who changed what, set `OnChange` and let your sign-in put the user into the context of the request.** The [tested example](statuspage/example_test.go) shows both. `OnChange` runs after the change and before the answer, also for a change that the queue refused, but not for a request that the page refused before it asked the queue, such as one from another site or one that found the queue too busy. Its context has the values of the request, but it does not end if the browser leaves and has no deadline, so give slow work a time limit of its own. If the process dies right after a change, `OnChange` does not see it.
- **`AllowChanges` has no roles.** Everyone who can open the page can then drop a record or cancel a running job, which deletes its payload for good. To let some people only read, mount two handlers at two paths.
- **Everyone who can open the page can slow the queue down**, because its reads run between the commands of your application. In a test on a busy laptop with `ProcessCrash`, one caller made about 600 submissions a second in the median. Beside one loop that reloaded a filtered list over 33,000 records, it made about 250. The handler lets only one request at a time ask the queue, so 64 such loops were not much worse, with about 240 a second. Each handler has a line of its own, so two of them can ask at the same time.
- With `FormatPayload`, SQLite loads the whole payload for each view of a record, however large it is. This guide has the [times of `ReadPayload`](#list-the-records).
- A change does nothing if the state or the number of failed attempts of the record has changed since the page was shown. The page checks this right before the change, so a retry at the same moment as a drop can slip through, and the drop then deletes work that was about to run again. If the page reports an unknown result, look at the record before you try again.
- The overview comes from `Snapshot` and `Limits`, so it also works under load and after the queue has stopped. Each other request waits for at most 2.5 seconds for its turn, and then for at most 2.5 seconds for the queue. "Retry selected" and "Retry all on this page" stop after that time, and the page says how many records it did not try. If the queue is too busy or has stopped, the page has the status 503.
- **The page cannot know whether a worker process is healthy, or whether a handler for a codec exists.** If many records are ready and no `Receive` call waits, all workers are busy, or none runs.
- These limits do not include how long a client takes to send a form or to read a page. Set `ReadTimeout` and `WriteTimeout` in your `http.Server`.
- It shows only the queue that its own process has open. For a closed store, call [`Inspect`](#offline-operations).

## When a session stops

If the WAL grows above `WALRefusal`, 64 MiB by default, or a checkpoint is blocked, the session needs maintenance. Until you open the queue again, it accepts and delivers no records, and it refuses every other change, including `AckBatch`, `Fail`, `Snooze`, `RetryNow`, `Drop`, `Cancel`, and `RetireThrough`. **Work that finishes now cannot be acknowledged, so it can run again after you reopen the queue.** Only a [canceled](README.md#cancel-a-record) record does not. The next `Open` drops it, even if its work finished. A commit that crosses the threshold still counts. `Lookup`, `LookupRecord`, `Explain`, `ReadPayload`, `ListRecords`, and `Release` still work. A storage error also ends the session. In both cases, the channel from `Stopping` closes:

1. Stop the sources and the workers. Keep a note of the effects that you know succeeded, by ID.
2. After the workers have returned, release the attempts that a loop of your own still holds, and close the queue. `worker.Run` releases its own.
3. Fix the reported cause. For a WAL that is too large or a blocked checkpoint, end other readers of the database and call `Maintain`.
4. Open the queue again.

## Files

The queue directory holds `queue.sqlite3`, `queue.sqlite3-wal`, `queue.sqlite3-shm`, and `LOCK`. It must contain only the files of the queue, except that the queue ignores a regular file named `.DS_Store`, which the macOS Finder writes into folders that a person opens.

- **Do not remove, replace, or hard-link the files of a running queue.** Records can then disappear without an error.
- **Never delete the WAL or `LOCK` to recover from an error.** The WAL can hold the newest records. Remove them only together with the whole store, when you restore a backup or start over.
- **Do not copy the files of an open queue.** [Back up](#back-up-and-restore) a closed one.
- **Do not delete `queue.sqlite3-journal` if `Open` refuses a directory because of it.** It can hold what is needed to undo an unfinished change to the database. Stop every process that uses the directory, and run `sqlite3 queue.sqlite3 'PRAGMA journal_mode=WAL'` in it, which undoes the change and removes the file. If `Open` then reports `database page format`, nothing was ever stored, so delete the directory.

`Open` can notice a lost WAL only until the first checkpoint, and only if the creation of the store had finished. It then returns `ErrStorage`, also if the first commit in the WAL is damaged. After a checkpoint, `queue.sqlite3` is a valid older store without its WAL. If the WAL is damaged after its first commit, SQLite drops the damaged part and everything after it, so later records disappear without an error.

If a crash, a canceled context, or a second process interrupts the first `Open` of a directory, the next `Open` finishes the job. If `queue.sqlite3` is missing from a store that was complete, `Open` returns `ErrStorage`, because a new database would hide the loss. A store from an earlier build gets this protection only after this build has opened it once. The [profile](PROFILE.md#creation-and-validation) describes the steps and such stores.

To start over with an empty queue, close it and delete the whole directory. **This deletes every record, including the pending ones, and every receipt, so finished work that is submitted again runs again.**

## Back up and restore

To back up, close the queue, and then copy `queue.sqlite3` and, if it exists, `queue.sqlite3-wal`. **Keep the service stopped until the copy ends.** No call of this package holds the lock during a copy, so a program that opens the queue before the end can spoil the backup. Copying the files of an open queue is not supported.

A restore also brings back the past. Records submitted after the backup are missing, and work that finished after it runs again, so its effects must be safe to repeat.

**Open a restored store with `Config.PauseRetention` first.** The periods for receipts and dead records also ran while the backup lay on disk. Without the pause, the queue can lose records and repeat work. It can expire dead records at once, which deletes their payloads for good. It can also remove the receipts of finished work, which can then run twice. This can happen even with a recent backup, because each period starts when a record died or finished, not when you made the backup.

To restore a backup:

1. Stop every process that opens the queue.
2. Use an empty directory, or remove all old files from it, including `LOCK`. If a WAL from another moment or another store stays beside the database, SQLite applies it and can replace the records in the database, and `Open` cannot notice this.
3. Copy `queue.sqlite3` and, if the backup has one, `queue.sqlite3-wal` into the directory. Both must come from the same moment. The backup does not need `LOCK`.
4. Open the store with `Config.PauseRetention`, and keep the rest of the configuration the same. For a `sqlite-wal-v1` store, leave it out, because that format removes nothing. Call `Open` before any offline operation, because those refuse a directory without `LOCK`. `Inspect` therefore cannot show the stored durability, so take it from the code of the service. Leave the fields of `Config.Policy` at zero if you do not know the limits.
5. Retry or drop the dead records, and reconcile the source with the queue. If you use an outbox table, [make the rows unsettled again](README.md#old-rows-and-restores) that were settled since the backup, start the relay, and wait until it has settled them.
6. Close the store, and reopen it without `PauseRetention`. **Everything whose period has ended goes then, so retry or drop the dead records that you need first.** The backup also holds the periods of its time, so set yours if they have changed since.

## Upgrade to a later release

**[Back up](#back-up-and-restore) the store before you open it with a later release, because there is no way back.** A later release may add to a `sqlite-wal-v2` store when it opens it, such as a column, a table, or an index. A program with an older release then gets `ErrUnsupported` and changes nothing, so upgrade every program that opens the store together.

Such an addition can need free pages. If the store is nearly full, raise its `DatabaseLimit` with [`Resize`](#change-the-limits-or-the-format) before the upgrade.

`Inspect` never changes the format of a store, and neither does `Open` in this release. Only `Resize` does, from v1 to v2.

## Offline operations

`Inspect`, `Maintain`, `ChangeDurability`, and `Resize` work on a closed queue. Stop and join the workers, and close the queue first. While another owner has the directory open, they return `ErrInUse`, and while they run, no other owner can open it. They never create a store or finish a creation. For a directory without `queue.sqlite3` or without `LOCK`, they return `ErrStorage` and name the missing file.

`Inspect(ctx, directory, ids)` validates and syncs the store, including a WAL that a crash left, and returns its counts and the status of up to 256 IDs. With an error, the whole result is zero. It cannot bring back operations that a power loss undid. Do not open the store between several calls that must agree.

`Maintain(ctx, directory)` empties the WAL and returns free pages to the filesystem, at most 4,096 pages for each call. It changes no records, limits, or durability. It can report finished work together with an error, so check `HasStore` and `HasSizes` before you read the fields that they cover. It needs write access and free disk space. It does not end other readers of the database, and it does not guarantee that the next Ack succeeds. If another call changes nothing, look for the cause in the capacity or the filesystem.

If a `MaintenanceError` comes back, read `WALBytes` only if `WALValid` is set, and the checkpoint fields only if `Checkpoint.Valid` is set. A zero in any other case means unknown.

`ChangeDurability(ctx, directory, expected, next)` syncs the store, checks that `expected` is the stored durability, and commits the change with a sync, whatever the setting. Opening with a different durability returns `ErrConfigMismatch` and never changes it. A change to `Synchronized` protects what the store still has, not operations that were already lost. A change to `ProcessCrash` affects only later operations. After `Unknown`, call `Inspect`.

## Change the limits or the format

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

## Resolve an Unknown

`Unknown` means that the store may or may not have the change. An error never means that a record is absent.

While the session runs, take the next step in the table. `Lookup`, `LookupRecord`, and a repeated call all run after every earlier call, so their answers include it. `Lookup` and `LookupRecord` show the current state of a record, not which call caused it. If the session has stopped, stop and join the workers, close the queue, and call `Inspect` with the IDs, or reopen the queue.

| Call | Next step |
| --- | --- |
| `SubmitBatch` | Call `Lookup`, or repeat the submission with the same IDs and bytes. If an entry has `SkipIfWaiting`, repeat the submission, because `StatusAbsent` can also mean that the entry was [skipped](README.md#skip-work-that-already-waits). |
| `AckBatch`, session still running | Call `Lookup`, or repeat the Ack with the same token. |
| `AckBatch`, session stopped | Reopen the queue. If the record is still pending, receive it again, and check the destination before you repeat the effect. |
| `Fail`, session still running | Call `LookupRecord`. The failure was recorded if `FailedAttempts` is at least the delivery's `Attempt`. `ErrNotFound` means that the record is no longer pending. |
| `Fail`, session stopped | Reopen the queue. The attempt counts either way. `LookupRecord` shows whether the store kept `Final` and the error text. |
| `Snooze`, session still running | Repeat it. `Applied` means that the first one changed nothing, and `ErrStaleToken` that it was applied. |
| `Snooze`, session stopped | Reopen the queue. If the snooze was not stored, `Open` counted the attempt as failed. |
| `Release`, session still running | Repeat it. `Applied` means that the first one changed nothing, and `ErrStaleToken` that the attempt has ended. This also works while the session needs maintenance. `ErrStaleToken` does not say whether the record was [canceled](README.md#cancel-a-record), but `Lookup` does. |
| `Release`, session stopped | Reopen the queue. If the release was not stored, `Open` counted the attempt as failed on `sqlite-wal-v2`. |
| `RetryNow` | Call `LookupRecord` before you repeat it, because a repeat can grant another attempt. |
| `Drop`, `Cancel`, `RetireThrough` | Repeat it. |

**A failed Ack does not allow you to repeat the effect.** The effect already succeeded. Do not repeat `Fail` to find out either, because a second call returns `ErrStaleToken` even if the first one was applied.
