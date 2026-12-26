# Durable storage formats and qualification

This document is the reference for the storage formats, the resources that a queue uses, and what was tested. The [guide](README.md) explains how to use a queue.

## Requirements and scope

The supported deployment scope is Linux on local ext4 and macOS on local APFS, on amd64 or arm64, with a private queue directory, working advisory locks and file/directory synchronization, and storage that honors sync. The qualification and its memory measurements used only Linux amd64 on WSL2 ext4. They do not cover Linux arm64 or macOS, and no automated test runs on macOS on amd64. They do not qualify physical power-loss behavior on any platform. Network filesystems, Windows-mounted WSL paths, and unqualified overlay/FUSE deployments are excluded. The Synchronized policy uses FULL. ProcessCrash uses NORMAL and can lose recent successful operations after an OS crash or power loss. Preserve the database and WAL together.

The connection sets `fullfsync`, which also covers checkpoints, before it switches a new database to WAL, and it reads it back. On macOS, SQLite then syncs its files with `F_FULLFSYNC`, which also flushes the drive's cache. The queue itself syncs its directories the same way. On Linux, the setting has no effect. `Synchronized` syncs the WAL this way at each commit. `ProcessCrash` commits do not sync, except that the first commit after a checkpoint syncs the WAL header. In that mode, the setting therefore changes only the checkpoints and those header syncs. If `F_FULLFSYNC` fails for any reason, including an I/O error, SQLite falls back to a plain `fsync` and does not report the failure. On an Apple M3 Pro with its internal APFS drive, the median time to submit one 256-byte record with `Synchronized` was 4.0 ms with this setting and 1.3 ms without it, over 600 submissions each.

`Close` syncs all data in both modes, except after an abort or a fault, or if another reader blocks its final checkpoint. With `ProcessCrash`, a successful call still promises nothing about a power loss before that. SQLite hides some errors at close, but that does not weaken a commit that `Synchronized` confirmed, or a successful `Inspect`.

## Dependencies and build flags

Both module graphs pin `github.com/mattn/go-sqlite3` v1.14.52 with bundled SQLite 3.53.4. The header source ID is `2026-07-24 19:02:57 bf7c7f30031888f4e796e429ab3978879485813aaca6f641c7b33e4e09459bcc`. Do not substitute a system SQLite library or enable the `libsqlite3` build tag. The module language minimum remains Go 1.25.5. The measured resource executable used Go 1.27.3, linux/amd64 with GOAMD64=v1, cgo enabled, and gcc 14.2.0. The Go build used the driver defaults, without optional SQLite feature tags. Default cgo CFLAGS and LDFLAGS were `-O2 -g`. The driver adds `-std=gnu99`, `-DSQLITE_ENABLE_RTREE`, `-DSQLITE_THREADSAFE=1`, `-DHAVE_USLEEP=1`, `-DSQLITE_ENABLE_FTS3`, `-DSQLITE_ENABLE_FTS3_PARENTHESIS`, `-DSQLITE_TRACE_SIZE_LIMIT=15`, `-DSQLITE_OMIT_DEPRECATED`, `-DSQLITE_DEFAULT_WAL_SYNCHRONOUS=1`, `-DSQLITE_ENABLE_UPDATE_DELETE_LIMIT`, and `-Wno-deprecated-declarations`. The queue explicitly sets and reads back synchronous policy rather than relying on that default.

## Formats, limits, and runtime settings

`sqlite-wal-v1` retains its original schema and durable ceilings. `sqlite-wal-v2` removes literal payload and codec ceilings from the schema. It also keeps payload records in a rowid table with a separate index on their IDs, so finding one record does not load its large neighbors. The index costs one small entry for each pending record. It also stores attempts, priorities, a flag for skipping equal work, acceptance times, due times, errors, and [retention periods](#retries-in-sqlite-wal-v2). The receipt of an acknowledged record keeps the full 56-byte Ack token in v1. V2 keeps only its epoch and its attempt number, 8 bytes each, because the store already holds the UUID and the record ID. Both formats use the same IDs, digests, public tokens, and accounting. Open takes the stored value for each policy field that is zero and requires a match for the others. The guide lists the [defaults of a new store](README.md#limits-of-a-store). Offline Resize changes policy and can migrate v1 to v2. Open in this build never changes the format of a store, and there is no downgrade. A later release may add to a v2 store when it opens it, as the guide says under [upgrades](README.md#upgrade-to-a-later-release). The guide has the rules for [lower limits and an `Unknown` result](README.md#change-the-limits-or-the-format).

A stored v2 policy has positive payload, pending item/byte, receipt, producer, and main-file limits. Its MaxCodec may be zero, which only Resize can select, because Open takes a zero for the default. Pending bytes must cover one maximum payload, and receipts must cover pending items. Counts fit uint32. Checked `MaxPayload + MaxCodec + 128` must fit the pinned 1,000,000,000-byte SQLite row limit and the connection's effective length limit. The main cap is a positive multiple of 4096, with at most 4,294,967,294 pages. These structural limits do not promise that configured logical capacity fits the main cap or the machine's memory.

Runtime counts and byte budgets are caller-selected, subject to checked arithmetic, allocation representability, and minimum relationships. Delivery.Items can be at most 2^30. DefaultRuntime preserves default counts and raises byte budgets for larger records. SQLite cache rounds down to KiB, with a positive signed-32-bit KiB setting. BusyTimeout rounds down to signed-32-bit milliseconds. Mmap requires exact readback. On Linux and macOS, the pinned backend refuses requests above 2,147,418,112 bytes instead of silently clamping.

The default WALRefusal is 67,108,864 bytes (64 MiB), including when its field is explicitly zero. Require `0 < CheckpointTrigger < WALRefusal <= MaxInt64`. The default trigger is 16 MiB. Cached and current observations prevent a later low sample from bypassing refusal. An observation strictly above the threshold irreversibly stops new delivery and unstarted mutations for that session. Equality is allowed. A crossing commit remains Applied. Healthy Lookup, LookupRecord, Explain, ReadPayload, ListRecords, and Release remain available. On v2, each Release still appends about one page to the WAL. The threshold reserves no disk and is not a hard file-size or allocated-block cap. The main database cap excludes the WAL and filesystem overhead, and the checkpoint trigger permits one group's overshoot, so it is not a hard WAL cap either. `WALRefusal` does not apply to offline migration.

Both formats keep available pages for finishing work. The available pages are `DatabaseLimit / 4096`, minus `page_count`, plus `freelist_count`. The reserve is 32 pages, plus 448 bytes for each pending record, plus 64 bytes for each producer, with the sum of the bytes rounded up to a page. The text room is 1,024 bytes for each pending record, rounded up to a page, but at most 1/16 of the limit. A submission that stores a new record, or a RetireThrough that stores a new producer, returns ErrCapacity if it leaves fewer pages than both together. Before inserting, a submission counts the full pages in the payload and codec bytes of each new record, rounded down, and returns ErrCapacity if those pages do not fit. Fail replaces its text if fewer than 8 pages above the reserve are available. The sizes are margins from measurements, not proofs. Resize and Maintain do not check them, and they reserve no disk space.

## Creation and validation

`LOCK` holds the owner's lock and one of two marks. For a new store, `Open` writes `creating` and a newline and syncs `LOCK` and the directory. It builds the database as `new.sqlite3`, closes it, syncs it, links it to `queue.sqlite3`, removes the temporary name, and syncs the directory and its parent. It then opens the store like any existing one, and it writes and syncs `created` and a newline before it returns. No mark permits a deletion or a replacement of `queue.sqlite3`. With `created`, `Open` refuses a directory whose database is missing. The first `Open` commits epoch 1 before it returns, so an epoch of zero is accepted only beside `creating`. In any other case, it means that the WAL is missing or damaged. A `LOCK` with eight or nine zero bytes counts as empty. `Open` and the offline operations validate every existing store on a read-only connection, which cannot copy the WAL into the database or delete it. Only then do they open the store for writing.

If a crash, a canceled context, or a second process interrupts the first `Open`, the next `Open` finishes the job. Before the link to `queue.sqlite3`, it starts again, and it can use other limits. After the link, the store exists and keeps its limits, also those that were defaults. Files with the temporary name never hold a record, and they are the only queue files that `Open` deletes. On a filesystem without hard links, `Open` cannot create a queue and returns an error.

An earlier build left `LOCK` empty. If `queue.sqlite3` of such a store disappears after a clean close, `Open` creates a new store and does not report the loss. To protect the store, open it once with this build, which writes the mark.

If an existing store is not valid, or if its limits or durability do not match, `Open` and the offline operations return an error and keep every file as it was. They can add an empty `queue.sqlite3-wal` and a `queue.sqlite3-shm` where those files were missing.

## Retries in sqlite-wal-v2

`sqlite-wal-v1` stores no attempts. In `sqlite-wal-v2`, the `receipts` table has these states:

| State | Meaning | Payload row | Attempt columns | `state_at` |
| --- | --- | --- | --- | --- |
| 0 | ready or held | yes | set | when the record was accepted, was due, was made ready by RetryNow, or became the first of its key |
| 1 | acknowledged | no | NULL | when it finished |
| 2 | scheduled | yes | set | when it is due |
| 3 | dead | yes | set | when it became dead |
| 4 | dropped | no | NULL | when it finished |
| 5 | expired | no | NULL | when it finished |
| 6 | blocked by an earlier record with its key | yes | set, with no failed attempt and no start | when it is due if its `RunAt` was ahead when it was accepted, and otherwise `accepted_at` |

The schema also accepts the states 7 to 15, which leaves room for states of a later release. In every state, it checks that the four attempt columns are either all NULL or all set with the types and lengths given below, that `started` is 0 or 1, that only state 1 has an `ack_token`, of 16 bytes, and that `absorbs_equal` is 0 in state 3 and without attempt columns. It does not check which states have attempt columns. Validation refuses the states 7 to 15 and every combination that differs from the table with ErrStorage.

Every extension of the format, also one that only uses a new state or value, must raise the stored schema version in the same transaction, before it writes anything new. Otherwise an older release can open the store and later report ErrStorage, which reads as damage, instead of ErrUnsupported.

`accepted_at` is an 8-byte big-endian BLOB in Unix milliseconds, the time at which the coordinator ran the first submission of the record. Nothing changes it afterward. Zero means unknown, and only the migration from v1 writes it. `Status.FinishedAt` is the `state_at` of a finished record. It is zero if `accepted_at` is, because `state_at` can then be the time of the migration.

`failed_attempts` and `max_attempts` are 4-byte big-endian BLOBs. A `max_attempts` of zero selects the session's maximum. `failed_at` and `state_at` are 8-byte big-endian BLOBs in Unix milliseconds. `state_at` is never NULL or zero. Making a due record ready does not change it, so the record keeps its due time, and Release does not change it either. Migration from v1 stores the time of the migration. A scheduled record without a failed attempt has not run yet or was only snoozed, and a dead one always has a failed attempt. `started` is the integer 1 while an attempt that Receive returned is unresolved, and 0 otherwise. The columns keep their size while a record is pending. A start or a release changes only `started`, so it needs no new page in the main database, but it still appends to the WAL.

In state 1, `ack_token` holds the epoch and the attempt number as 8-byte big-endian numbers in one 16-byte BLOB. In every other state it is NULL. An Ack clears the attempt columns when it stores the token and the time, which together take the same 24 bytes, so the receipt does not grow.

`serial_key` holds the first 16 bytes of the SHA-256 hash of `Entry.SerialKey`, or NULL without a key. The store never holds the key itself. The hash does not hide a key that can be guessed, such as an account number, because anyone who can read the store can hash each guess. Two keys with the same hash would only share a line. The schema requires NULL while the attempt columns are NULL, so a finished receipt has no key, and every statement that ends a record clears it. It also refuses 16 zero bytes, which mean no key in memory. The partial index `key_order` holds the pending records with a key by key and acceptance order. The first record of a key is its head, and only the head can be ready, held, scheduled, or dead. The transaction that acknowledges, drops, or expires the head also promotes the next record of the key. That record becomes scheduled if `state_at` is later than both `accepted_at` and the clock. Otherwise, it becomes ready, and `state_at` becomes the time of the promotion. The comparison with `accepted_at` tells a due time from a time of acceptance even after the clock has moved back. Validation refuses a blocked record that has no key, has a failed attempt or a start, or has a `state_at` before `accepted_at`. It also refuses a blocked record that is the first of its key, and a record in any other state behind the first.

`priority` is the integer -1 for low, 0 for normal, and 1 for high. It is never NULL. The schema accepts -8 to 7, which leaves room for levels of a later release, and validation refuses every value of a pending record outside -1 to 1. A finished record has 0, which takes one byte in the header of the row and none in its body, and every statement that ends a record sets it. The migration from v1 stores 0. The partial index `pending_order` holds the ready records by priority, acceptance order, and ID, so delivery finds the next record of each priority with one search. On v1, which has no priorities, it leaves out the first column.

`absorbs_equal` is 1 if the record was submitted with `Entry.SkipIfWaiting` and can still make an equal entry redundant, and otherwise 0. It is never NULL and takes one byte in the header of the row and none in its body. Every statement that ends a record or makes it dead sets it to 0, and so does a failure that leaves one attempt, also in recovery. The maximum that applies at the failure decides. Any other failure, a snooze, and a release keep it. The schema refuses a 1 in state 3 and in a record without attempt columns, and validation refuses it with ErrStorage. The migration from v1 stores 0. The partial index `equal_order` holds the digests of the records with the flag and without a serial key. The digest covers the codec and the payload. An entry with the flag and without a key reads the records with its digest there, which are about as many as are held, because records on their last attempt after a failure are not in the index. An entry with a key reads one record, the last one of its key in `key_order`. A record qualifies if it is in state 0, 2, or 6, has no start, and has the flag, the digest, and at least the priority of the entry. The query returns a ready or blocked one, or else the one that is due first.

A skipped entry writes no row. It only uses up one number of the acceptance order, so the order can have gaps. The stored counter then changes, and with `Synchronized` the commit syncs the whole WAL, including an earlier start and release of the record that the skip relies on. SQLite does not sync a commit that changes no page.

In the medians of three runs on an Apple M3 Pro, with 10 different pieces of work, batches of 32, 4 submitters, and 8 workers, 40,000 submissions with the flag ran at about 17,700 per second with `Synchronized` and 34,300 with `ProcessCrash`, because about 95% of them were skipped. Without the flag, the same number of 256-byte records ran at about 4,500 and 5,900. Other programs used the machine heavily at the same time, and single runs differed by up to a factor of two.

On an Apple M3 Pro, records without a key ran as fast with this column as without it. In the medians of five runs with 256-byte records, 4 submitters, and 8 workers, 1,000 keys and batches of 32 gave 9,100 records per second with `Synchronized` and 16,400 with `ProcessCrash`, against 9,300 and 24,400 without keys. A key runs one record for each commit, so 10 keys gave only 990 and 10,900. Each run submitted 40,000 records, and other programs used the machine at the same time. The median time of `Open` for 100,000 pending records was 1.3 to 1.5 seconds without keys and 1.5 to 1.7 seconds with them.

The `failures` table maps an ID to the text of its last error, at most 900 bytes, or a fixed note if the database was almost full. Only a pending record with a failed attempt can have a row there. A failed attempt without a row was interrupted by the end of its session. The partial index `state_order` finds due records and the records that have been dead the longest, and `failure_order` lists scheduled and dead records with a failed attempt by ID. The metadata table does not store the counts of blocked, scheduled, and dead records, which are kept apart for scheduled records with and without a failed attempt. Each Open counts them while it validates the receipts.

The `retention` table has exactly two rows, key 1 for receipts and key 2 for dead records. `period` is an 8-byte big-endian BLOB in nanoseconds. Zero means that no session has set the period, all one bits mean forever, and any other value is from 1 millisecond to the largest `time.Duration`. A new store and a migrated one hold two zeros. Open writes the table in the transaction that writes the new token epoch, and only if a period changes. The rows keep their size, so that write needs no new page. Validation refuses any other row or value with ErrStorage.

| Transaction | Synchronous mode |
| --- | --- |
| A group that holds only starts | NORMAL |
| Release | NORMAL |
| Making due records ready | NORMAL |
| Creating a store, and the new token epoch and changed retention periods of each Open | FULL |
| Recovery of interrupted attempts in Open | FULL |
| Other session transactions, including submissions whose entries are all skipped, Fail, Snooze, RetryNow, Drop, expiring dead records, and removing receipts | the store's durability |

A start or a release survives an application crash, but a power loss can undo it. A lost start leaves its attempt uncounted, and a lost release counts its attempt once. If the loss undoes the move of a due record, that record is still scheduled and due.

Commands for retries reserve these amounts before they run. The group columns count toward `Group.Operations` and `Group.Encoded`.

| Command | Budget | Reserved bytes | Group operations | Group bytes |
| --- | --- | --- | --- | --- |
| Start, from Receive | Progress | 384 | 1 for each record | 24 for each record |
| Fail | Progress | 384 + 2 for each kept byte of error text | 1 | 56 + the kept text |
| Snooze | Progress | 384 | 1 | 56 |
| RetryNow, Drop | Ordinary | 384 | 1 | 24 |

If `Progress.Retained` cannot hold 900 bytes of error text, Fail keeps `(Progress.Retained - 384) / 2` bytes. Callers that find no room in a budget are served in the order in which they came, so a small command can wait behind a large one. The next Start has priority over that line in `Progress`. A start that exceeds a group limit runs in a group of its own. The [reads of records](#reading-records) have a table of their own.

One transaction makes at most 256 due records ready, and recovery in Open changes at most 256 records in each transaction. Recovery covers the attempts that the last session left unresolved, at most its `Delivery.Items`. It checkpoints when the WAL reaches `CheckpointTrigger`. If a reader blocks that checkpoint, the WAL can grow by the rest of the recovery, and a WAL above `WALRefusal` starts the session in maintenance.

One transaction expires up to 256 records, starting with the one that has been dead the longest, and stops after the first one that brings their payloads to `Group.Encoded`. That limit does not count codec bytes. In one measurement on x86, a transaction that expired 256 records with 900-byte error texts wrote 360 to 460 KiB to the WAL when their IDs were adjacent, and about 5 MiB when their IDs were spread over 8,000 records with 3,000-byte payloads. A very small `WALRefusal` can therefore put a session with many expired records into maintenance. Expiry shares its turns with receipt cleanup and the removal of old receipts, one batch of each, when no command waits or after `Maintenance.MaxCommandTurns` turns of commands.

Unless receipts stay forever or `Config.PauseRetention` is set, a pass over all receipts in ID order removes the old ones. A pass starts at a receipt whose acceptance order is drawn at random between the smallest and the largest one stored, and it wraps around. The first one starts after Open. Each later one starts one tenth of the period after the last one ended, but at most 1 hour and at least `CheckpointInterval` after it. With the default period, that is 1 hour. A submission that is refused for lack of receipts, producers, or pages brings the next pass forward to one `CheckpointInterval` after the last one. A refusal because of `MaxPendingItems` or `MaxPendingPayload` does not. One turn removes at most 256 receipts, plus one for each entry accepted or skipped since the last turn, in transactions of at most 2,048. It ends after the current transaction if the queue closes. It reads at most 16 rows for each receipt that it may remove, and it writes nothing if it finds none. No index holds the finish times, so an Ack writes no more than without removal. The same transaction deletes each producer that has no floor and no receipt left. In one measurement on an Apple M3 Pro, a turn that removed 256 receipts wrote about 1.1 MiB to the WAL, and one that removed 2,304 in two transactions wrote about 8.6 MiB. The acceptance orders of the receipts were scattered over a store of 300,000.

`Snapshot.BacklogSince` and `Snapshot.BacklogByPriority` together cost one query on `pending_order` for each priority that may have such a record, after a dispatch and at most once for each `CheckpointInterval`. They cost none while no ready record waits beyond the main cursor of its priority, which is the last record of that priority that delivery loaded in acceptance order. A record behind that cursor does not count, whether it was released, retried, came due for its first run, was blocked until then, or made room for a more urgent record.

A dispatch reads only the priorities that may have a ready record that is not loaded. A priority stops being read when a search finds none, and starts again when one of its records becomes ready. After Open, each priority is searched once, so a queue that uses one priority runs two more queries for each session.

## Reading records

LookupRecord, Explain, ListRecords, and ReadPayload read `sqlite-wal-v2` on the coordinator, between the other commands and in one read transaction each. They write nothing. They reserve these amounts in `Ordinary.Retained`, where C is `A(MaxCodec)`, and return ErrInvalidInput if that is more than the whole budget. The [ledger](#parameterized-working-memory-ledger) defines A:

| Command | Reserved bytes |
| --- | --- |
| LookupRecord | 256 + 2,048 + 2C |
| Explain | 256 + 2 * (2,048 + C) + C |
| ListRecords | 256 + n * (2,048 + C) + C for a page of n records, and with `Held` also `A(80 * min(256, Delivery.Items))` |
| ReadPayload | 1,280 + A(p) + S(p) + C + S(MaxCodec) + 2 * MaxCodec, where p is the smaller of its limit and MaxPayload, and S(p) is the smaller of A(p) and p rounded up to a multiple of 8,192 |

The 2,048 bytes hold one Record with 900 bytes of error text. A codec has no fixed limit on v2, so each record counts the largest one that the policy allows. The last C covers the codec of the query and the copy that the driver returns. With the smallest budget that DefaultRuntime returns, 8 MiB, a page can have 256 records if MaxCodec is at most 2 KiB. A page has at most as many records as its limit, and at most as many as have a reservation that fits in a quarter of `Ordinary.Retained`, but at least 1. ListRecords returns ErrInvalidInput for the budget only if the reservation for 1 record is more than the whole of it. With `Held`, that includes the room to order the claims.

Each list follows an index without a sort, and its cursor is the position of the last row read:

| List | Index | Rows that count but are left out |
| --- | --- | --- |
| ready | `pending_order`, one search for each priority | records that callers hold |
| held | none, because the claims in memory give the order | none |
| scheduled, dead | `state_order` | none |
| scheduled with `Failed` | `failure_order` | none |
| blocked | `key_order` | the first record of each key |

Records with another codec count too, and each one costs a search in the index of the payloads. The filter compares the lengths first, which loads no codec, and then loads each codec of the same length. One call ends after 4,096 rows. In one run on an Apple M3 Pro, the store had 100,000 records in each state with payloads of 256 bytes and codecs of 4 bytes, 5,000 more were held, and other programs used the machine heavily. The median time of a page of 256 records was 2.3 to 4.1 ms, and that of 50 records 0.6 to 1.1 ms, whatever the list and the place in it. A call that read 4,096 rows and found no match took 6 to 13 ms in the median for the lists in the store, 13 to 21 ms for the held records, and at most 27 ms. With 4,096 records whose codecs had 100 KiB, a filter of another length took about 8 ms, and one of the same length that differed only in its last byte about 80 ms. LookupRecord, Explain, and ReadPayload took 0.1 to 0.2 ms in the median. A page of 256 dead records with error texts of 900 bytes kept 332 KB in memory, and its reservation was 557 KB.

The limit of ReadPayload bounds what the caller gets and what the call reserves, but neither the time nor the native memory of SQLite, because the driver has no incremental reading of BLOBs and SQLite loads the whole payload to cut it. On the same machine, a limit of 1 byte took 0.04 ms in the median for a payload of 1 MiB, 0.9 ms for 16 MiB, and 85 ms for 256 MiB, with one outlier of 0.9 seconds. The coordinator runs nothing else meanwhile.

A record counts as held from the moment at which Receive takes it, which the claim in memory shows before the store has the start. One call reads the store and then the claims in one turn of the coordinator, so nothing changes in between.

## Parameterized working-memory ledger

Let `A(n) = 2 * roundUp(n, 8)` be the supported-build allocator allowance, with `A(0) = 0`. Let O and P be Ordinary.Commands and Progress.Commands, D be Delivery.Items, and G be Group.Commands. Sizes below are `unsafe.Sizeof` on the qualified build. The configuration-dependent array allowance is:

```
A(O * sizeof(command)) + A(P * sizeof(command))
+ A(D * sizeof(claim))
+ 3 * A(D * 32)
+ A(G * sizeof(groupedCommand))
```

The 32 bytes for each delivery item hold the position of a record that became the first of its key behind the cursor, or that was loaded and made room for a more urgent one. Each of the three priorities has a list of its own. The lists start empty and grow only when such records exist. The lines of loaded records run through the claims themselves.

Add Ordinary.Retained, Progress.Retained, Delivery.Retained, and Delivery.ReadScratch for admitted work and live delivery storage. Reservations precede input copying and survive abandoned calls until the owner releases them. The exception is Fail, which copies up to 900 bytes of error text before it reserves them.

On both formats, a submission of n entries reserves `256 + A(112n) + A(n) + 2 * A(16n) + A(payload bytes)`, plus `A(codec bytes)` for each entry and once more for the largest codec. On v2, it also reserves `A(72s)` for the list of skipped entries, where s is the number of entries with `SkipIfWaiting`. The 112 bytes are `unsafe.Sizeof(Entry{})`, and the 72 bytes are `unsafe.Sizeof(SkippedEntry{})`. One of the two arrays of 16-byte values holds the producers and the other the hashes of the keys, also for entries without a key. `Ordinary.Retained` must cover the largest submission that the policy and `Batches` allow, on v2 with the flag in every entry, and also the largest Lookup, which reserves `256 + A(24n) + A(88n)` for n IDs. With 16 KiB payloads, 64-byte codecs, and the default batch limits, its minimum is 4,256,640 bytes on v1 and 4,293,504 bytes on v2.

On both formats, an Ack of n tokens reserves `256 + A(56n) + A(17n) + A(32n)`, but at least 384 bytes. The 56 bytes are `unsafe.Sizeof(Token{})`. The 17 bytes hold what the Ack must do for a token and the hash of its key. The 32 bytes hold the position of the record that the Ack makes the first of its key. That last array is split by priority and grows only when such records exist, and `A` covers the capacity that this growth leaves unused. `Progress.Retained` must cover an Ack of `Batches.AckItems` tokens. With the default of 256, its minimum is 54,016 bytes, and with 1, it is 480.

Receive descriptor allowances are included in delivery accounting. Add fixed queue/store/owner headers, paths, channels, timers, and the 256-by-24-byte cleanup key buffer with allocator rounding. Larger cleanup quotas reuse that buffer in bounded chunks. `layout_test.go` checks the arrays and fixed objects. Its historical 1 MiB fixed-storage and 48 KiB group assertions apply only to the default configuration, not arbitrary runtime counts.

Startup and offline validation run separately from live pools. They transfer codec and payload in chunks, independent of backlog. A column's chunk size is the larger of 32 KiB and 1/16 of the column length, rounded up, so validating a column takes at most 16 chunk queries. Each query reloads at least the whole column inside SQLite. One driver source and one Scan copy of a chunk can coexist, so allow two chunks of the largest column plus fixed record, hash, metadata, and schema scratch. Migration transfers at most 256 payload keys at a time and copies payload rows inside SQLite. It copies all receipts, at most 16,384 in v1, and shortens their Ack tokens in one statement inside SQLite. The validation traversal can take time proportional to history.

## Memory outside the budgets

This ledger describes queue-owned algorithmic working storage. It excludes caller input and retained delivery storage, waiting caller lifetimes, diagnostic graphs/formatting, path-resolution temporaries, GC-retained garbage, and native SQLite/pager/integrity/schema allocations. Cache and mmap are separate backend exposure. The connection also keeps up to 128 compiled statements in native memory. Neither this ledger nor acceptance of a representable configuration bounds total RSS.

- **Waiting calls.** Each waiting call can keep a small channel in memory, plus its stack and its context. The channel measured 112 bytes on Go 1.27.3 linux/amd64. A caller that waits in `Fail` can also hold up to 900 bytes of error text. The queue does not limit the number of waiting calls, and its counters do not include them, so limit them in the application.
- **Keys and equal work of a submission.** While the queue checks a submission, it holds two maps. One has the last entry of each different serial key, and the other has the last entry of each different piece of work among the entries with `SkipIfWaiting` and without a key. The first takes about 35 to 60 bytes for each key, or about 14 KiB for 256 keys, and the second about 55 to 100 bytes for each piece of work, or about 22 KiB for 256. Their growth leaves about as much garbage. They were measured on Go 1.27.5 darwin/arm64. An entry without a key and without the flag adds nothing to either map.
- **Values that you pass in.** The queue can keep references to input, configuration, and errors, such as the error given to `Abort`, which it keeps in full so that `errors.Is` and `errors.As` work on the result of `Wait`. The budgets do not count them, so keep such values small and short-lived.
- **Error reports.** Reporting a fault or an `Abort` can use more memory than the budgets allow, because the queue keeps the full error and can keep a formatted copy of its text. The `Error`, `Is`, and `As` methods of your errors can also allocate. `Snapshot` keeps at most 256 bytes of the text, which the budgets do count, but preparing it can allocate more.
- **Paths.** The directory that you pass in and its absolute form can each have at most 4,095 bytes. The resolved form can have at most 490, because SQLite limits the length of the database path. `Open` and the offline operations resolve the directory before any budget applies. Normalizing the path and following symlinks can use more memory than the length limit of the input. The budgets count the resolved path and the connection strings that the queue keeps.
- **Deliveries that a caller keeps, native SQLite allocations, and garbage** that the Go runtime has not collected yet.

## Finite expanded-policy check

`TestLargeLimitsRealAPI` uses v2 with 10,000 pending items, 64 MiB pending bytes, 20,000 receipts, 512 producers, 64 KiB payloads, 256-byte codecs, and a 2 GiB main cap. With default runtime counts, it submits 9000 entries over 300 producers and observes 18,462,721 pending payload bytes. One payload has 32,769 bytes and codecs have 65 bytes. Close, Inspect, reopen, and bounded Receive/Ack calls verify identities and digests. A second 9000-entry wave establishes 18,000 retained acknowledged receipts before retirement and cleanup. This finite correctness check extends behavioral coverage. It does not measure RSS, disk peaks, throughput, or latency.

## History of the qualification

Historical v1 software qualification completed on November 3, 2026, for the tested Linux amd64 build on WSL2 local ext4. All 20 resource cases and five reruns with the installed 64 MiB envelope passed. The production FULL/NORMAL comparison completed all 80 runs, and each passed its validators. The final independent library review reported no findings. Physical power-loss qualification was not performed. These results do not establish universal resource bounds, arbitrary corruption containment, or exactly-once external effects.

### Historical installed configuration

The campaign below used v1 with 4096 pending items, 16 MiB pending payload, 16,384 receipts, 256 lifetime producers, 16 KiB payloads, 64-byte codecs, and a 1 GiB main cap. Submit and group encoded limits were 2 MiB. Cache accepted 8 through 64 MiB and mmap 0 through 256 MiB in that implementation. The installed WAL threshold was fixed at 64 MiB, with a 4 through 16 MiB checkpoint trigger. Those historical runtime ceilings no longer restrict either storage format. The numbers and provenance below remain evidence only for those tested settings.

### Calibration and provision

The production resource campaign ran 20 cases across cache/mmap pairs 8/0, 8/256, 64/0, and 64/256 MiB. All cases passed their logical validators. It exercised capacity, maximum groups, lifecycle reclamation, small main-page caps, and NORMAL maximum groups. The maximum encoded group was 2,097,152 bytes. The largest sampled WAL was 20,946,112 bytes, which exceeded the maximum checkpoint trigger by 4,168,896 bytes. The largest positive command-boundary WAL change was 4,812,160 bytes. That change is not an exact transaction-growth measurement because checkpoints and cleanup can intervene.

The historical installed envelope was about 3.20 times the largest sampled WAL and leaves 46,162,752 bytes above that observation. It was 48 MiB above the largest then-supported checkpoint trigger. Those margins come from finite calibration and an explicit operating decision, not an all-history growth proof.

The sampled process RSS maximum was 102,961,152 bytes, and the Go HeapAlloc maximum was 42,657,544 bytes. These measurements include the harness and can miss peaks. Native heap attribution was unavailable. Repeated churn showed reuse at measured cycle boundaries. The four lifecycle variants reclaimed the main file from 17,629,184 to 53,248 bytes in two bounded Maintain calls while preserving their logical checks.

For one queue at those historical tested ceilings, the initial deployment recommendation was 512 MiB process memory plus application-owned work and diagnostic/path-resolution allowance, and 1.25 GiB available local disk. These are starting provisions, not universal RSS or disk guarantees. The tested cache and mmap maxima alone permitted up to 320 MiB of pager/mapping exposure. Monitor the actual workload and keep headroom for WAL overshoot, shared memory, filesystem metadata, and maintenance.

The raw evidence of these measurements is not published, and it is not a portable release attestation.

The production comparison used commit `7e3ed78`, with ten FULL/NORMAL pairs in each of four workload cells. The source SHA-256 was `de7e8377de18d6753f9ea825b8b6617199421e9bc55ff539dcfc3126b47d7f36`. The executable SHA-256 was `234f9a196174a19d2e4fad7e561278fad25c89a4462f22543ee312d472a3d449`. See [the benchmark report](../benchmark/workq/durable.md) for measurements and interpretation.

### Final build and dependency checks

Bazelisk uses the repository's Bazel 9.3.1 pin, rules_go 0.63.0, and Gazelle 0.52.2. Its dependency graph also uses the bundled pinned driver. Build/test success does not alone qualify another compiler, toolchain, allocator, optional feature set, or effective mmap limit. Recheck the memory ledger and resource cases for a changed supported build. Final Go and Bazel dependency checks confirmed that normal builds exclude the fault shim. The Go vulnerability scan reported no findings, but it does not audit the SQLite C amalgamation. Native AddressSanitizer checks passed. The final checks could not run clang-format, clang-tidy, or buildifier because those tools were unavailable.
