# Transactional inventory destination

This command applies three inventory adjustments through `durable`. Each destination transaction commits the inventory change and its receipt together. A matching retry returns the saved result. The worker acknowledges its queue delivery only after destination success.

No key has more than one committed effect under these conditions: every writer to the destination follows this protocol, the source keeps the original IDs and bytes of its records, the destination keeps its receipts, and the storage honors synchronization. Eventual completion also requires retries, available capacity, and a destination that eventually responds. Queue acknowledgment is a separate transaction.

This example has a loop of its own. If an effect fails, the loop reports it with `Fail` and the command stops. The queue delivers the record again one second later, so the next run of the command can wait that long. An attempt that only a stop ended is released, so it does not count. For new code, use [`worker.Run`](../../durable/README.md#process-records).

## Run and repeat

Use Linux or macOS on amd64 or arm64, a cgo-enabled Go toolchain compatible with `go.mod`, and private directories on local ext4 or APFS. On macOS, commits to the queue and to the destination are slower because each one flushes the drive's cache. The queue checks the operating system and the architecture, but not the filesystem. Run commands from the repository root. Choose a new operator-owned parent directory. Keep both databases and any surviving WAL files for restart. The destination file must be outside the queue directory. Existing parent directories must resolve successfully. Equal and nested paths, including resolved symlink aliases, are rejected.

1. Create the private parent directory on local ext4 or APFS.

   ```sh
   mkdir -m 700 "$HOME/workq-transactional-demo"
   ```

2. Run the command.

   ```sh
   go run ./examples/transactional \
     -directory "$HOME/workq-transactional-demo/queue" \
     -destination "$HOME/workq-transactional-demo/inventory.sqlite"
   ```

3. Repeat the same command with the same paths.

The first run reports `attempts=3 commits=3 duplicates=0 acknowledged=3`, followed by `quantity=14 adjustments=3`. The second run finds no work, so its four counters are zero, and the quantity and the adjustment count stay the same. For each record, the command prints its effect key, producer, and sequence, that the destination succeeded, whether the change was a duplicate, and that the queue has the acknowledgment. Payloads are not logged. Output errors propagate, but output is outside the transaction and can be lost or repeated.

Bazel provides the same command. Use a distinct new private parent directory for a separate demo.

```sh
bazelisk run //examples/transactional:transactional -- \
  -directory "$HOME/workq-transactional-demo/queue" \
  -destination "$HOME/workq-transactional-demo/inventory.sqlite"
```

## Stop between destination commit and Ack

Use another new private parent directory on local ext4 or APFS for this demonstration.

1. Create the parent directory.

   ```sh
   mkdir -m 700 "$HOME/workq-transactional-interruption"
   ```

2. Request the deliberate interruption.

   ```sh
   go run ./examples/transactional \
     -directory "$HOME/workq-transactional-interruption/queue" \
     -destination "$HOME/workq-transactional-interruption/inventory.sqlite" \
     -stop-after-commit
   ```

3. Run the command again without `-stop-after-commit`, with the same paths.

The first command returns an error after the destination has the first change, before the Ack. On new paths it reports quantity 13 and one adjustment, and all three records are still pending. It stops in an orderly way, so this does not test a crash. The second command receives the first record again, gets the saved result from the destination, and acknowledges the record. It then finishes the remaining adjustments. It reports `attempts=3 commits=2 duplicates=1 acknowledged=3` and persistent quantity 14 with three adjustments. Another completed run does no work.

## Identity and recovery

`source.go` has the fixed records of this demo. Its namespace is `workq-transactional-demo-v1`, its 16-byte producer is `workq-tx-demo-v1`, and its sequences are 1, 2, and 3. The exact JSON requests adjust `widget` by +3, -1, and +2. The effect is `inventory.adjust` and the codec is `inventory-adjustment-v1`. The initial quantity is 10. A key contains namespace, producer, sequence, and effect. Queue tokens and queue UUIDs are not part of it.

Preserve the original namespace and exact bytes when replaying records, even through a recreated queue. Changing the source records or resetting sequence numbers requires a new source incarnation and namespace. Renaming old work defeats deduplication. Different bytes under an existing key produce a conflict and leave work pending.

The command submits its records and acknowledges each one with a single call. If a call fails, even with an unknown result, the command reports it and ends, because the next run settles it. A submission can be repeated, because the IDs are fixed and the queue ignores a record that it already has. After an unknown Ack, the next run either finds the record acknowledged, or receives it again and gets the saved result from the destination. The command tries each apply at most three times. Keep both paths, correct the cause, and run the command again.

Each apply attempt requests a five-second deadline. A known success can finish its Ack under a fresh five-second context even after worker cancellation. Cancellation prevents another effect attempt. Native SQLite Commit or Rollback can outlast those deadlines. The owner waits for native work and cleanup before closing resources. An uncertain commit or rollback poisons the destination and stops this owner. A busy begin on a healthy destination retries the whole same-key operation within the attempt limit, and the worker checks `Store.Failed()` before each retry. No replacement Store may start while an old native operation still owns its resources. Only a subsequent command invocation opens a fresh Store and resolves the original request. Identity conflicts, business rejections, capacity refusals, cancellation, and exhausted retries stop the command and leave the unfinished work pending. The example does not acknowledge a rejected operation on its own. Each run counts one failed attempt, and after 25 of them the record is dead. A source record can also end without an Ack, for example if it is dead, dropped, or expired. The queue ignores it in a submission and does not deliver it by itself. The command still applies the other records, then names each such record, and fails. Call `RetryNow` for a dead record to run it again. If the source record was retired, the queue refuses the whole submission.

If cancellation is already visible when `inventory.Open` starts with valid input, it returns before creating the destination. A healthy retry can initialize that fresh path. Cancellation that races after the initial check, initialization failure, or process death can leave the destination and any surviving WAL. `Open` never deletes or reinitializes an existing incomplete destination. Same-path restart requires a complete valid schema. An error alone does not prove that no business effect exists.

Stop and preserve a failed destination and its WAL. Use a fresh destination path only when authoritative evidence establishes failed first initialization and no business effect ever ran there. File size or missing tables alone is not such evidence. The demo owner starts no business work before successful initialization, but operators must also exclude prior use and other writers. Otherwise, preserve the database and WAL and investigate or restore receipts and business state at one consistent recovery point. Do not erase a destination to make a restart error disappear. Preserve original source identities and bytes. A new namespace is not a recovery workaround. Existing complete destinations and normal commit-before-Ack recovery use their original paths.

## Retention and limits

The queue uses `Synchronized`, a 64 MiB database limit, 16 pending items, 16,384 pending payload bytes, 64 receipts, four producers, 1,024-byte payloads, and 64-byte codecs. The destination uses WAL and FULL synchronization, a 250 ms busy timeout, and 64 permanent receipts. It refuses new keys at capacity while still resolving existing keys. Queue retirement and cleanup do not remove destination receipts and do not establish a safe destination expiration time.

Keep the destination's receipts and business state at one consistent recovery point. Restoring an older destination can lose effects that the queue already acknowledged. Disaster recovery needs an application replay policy beyond this example. Untrusted paths and another writer replacing symlinks are outside this private-directory ownership model.

The persistent quantity, adjustment count, and complete receipt rows are the destination oracle. Invocation counters record observations only. The existing queue qualification, including its memory measurements, covers finite software tests only on Linux amd64/local ext4. This example does not claim physical power-loss qualification or extend that qualification to other platforms or filesystems.
