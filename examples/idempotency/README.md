# HTTP inventory destination with durable idempotency

This command starts a loopback HTTP service and applies three inventory adjustments through `durable`. The service commits each inventory change and receipt in one SQLite transaction. A matching retry returns the saved result. The worker validates the complete response before Ack.

No key has more than one committed effect under these conditions: every writer to the destination follows this protocol, the source keeps the original IDs and bytes of its records, the destination keeps its receipts, and the storage honors synchronization. Eventual completion also requires retries, available capacity, and a destination that eventually responds. Queue acknowledgment is a separate transaction.

This example has a loop of its own. If an effect fails, the loop reports it with `Fail` and the command stops. The queue delivers the record again one second later, so the next run of the command can wait that long. An attempt that only a stop ended is released, so it does not count. After 25 failed attempts, the record is dead. A source record can also end without an Ack, for example if it is dead, dropped, or expired. The queue ignores it in a submission and does not deliver it by itself. The command still applies the other records, then names each such record, and fails. Call `RetryNow` for a dead record to run it again. If the source record was retired, the queue refuses the whole submission. For new code, use [`worker.Run`](../../durable/README.md#process-records).

## Run and repeat

Use Linux or macOS on amd64 or arm64, a cgo-enabled Go toolchain compatible with `go.mod`, and private directories on local ext4 or APFS. On macOS, commits to the queue and to the destination are slower because each one flushes the drive's cache. The queue checks the operating system and the architecture, but not the filesystem. Run commands from the repository root. Choose a new operator-owned parent directory. Keep both databases and any surviving WAL files for restart. The destination file must be outside the queue directory. Existing parent directories must resolve successfully. Equal and nested paths, including resolved symlink aliases, are rejected.

1. Create the private parent directory on local ext4 or APFS.

   ```sh
   mkdir -m 700 "$HOME/workq-idempotency-demo"
   ```

2. Run the command.

   ```sh
   go run ./examples/idempotency \
     -directory "$HOME/workq-idempotency-demo/queue" \
     -destination "$HOME/workq-idempotency-demo/inventory.sqlite"
   ```

3. Repeat the same command with the same paths.

The first run reports `attempts=3 applied=3 already_applied=0 found_by_lookup=0 acknowledged=3`, followed by `quantity=14 adjustments=3`. The second run finds no work, so its five counters are zero, and the quantity and the adjustment count stay the same. For each record, the command prints its effect key, producer, and sequence, that the destination succeeded, its outcome, and that the queue has the acknowledgment. The outcome is `applied` if this POST made the change, `already_applied` if an earlier POST had made it, and `found_by_lookup` if no POST got a usable answer but a GET found the receipt. Payloads are not logged. Output errors propagate, but output is outside the transaction and can be lost or repeated. If a proxy drops the header `Idempotent-Replayed`, a repeat also counts as `applied`.

Bazel provides the same command. Use a distinct new private parent directory for a separate demo.

```sh
bazelisk run //examples/idempotency:idempotency -- \
  -directory "$HOME/workq-idempotency-demo/queue" \
  -destination "$HOME/workq-idempotency-demo/inventory.sqlite"
```

## Stop between destination commit and Ack

Use another new private parent directory on local ext4 or APFS for this demonstration.

1. Create the parent directory.

   ```sh
   mkdir -m 700 "$HOME/workq-idempotency-interruption"
   ```

2. Request the deliberate interruption.

   ```sh
   go run ./examples/idempotency \
     -directory "$HOME/workq-idempotency-interruption/queue" \
     -destination "$HOME/workq-idempotency-interruption/inventory.sqlite" \
     -stop-after-commit
   ```

3. Run the command again without `-stop-after-commit`, with the same paths.

The first command returns an error after the destination has the first change, before the Ack. On new paths it reports quantity 13 and one adjustment, and all three records are still pending. It stops in an orderly way, so this does not test a crash. The second command receives the first record again, gets the saved receipt from the service, and acknowledges the record. It then finishes the remaining adjustments. It reports `attempts=3 applied=2 already_applied=1 found_by_lookup=0 acknowledged=3` and persistent quantity 14 with three adjustments. Another completed run does no work.

## Identity and recovery

`source.go` has the fixed records of this demo. Its namespace is `workq-idempotency-demo-v1`, its 16-byte producer is `workq-id-demo-v1`, and its sequences are 1, 2, and 3. The exact JSON requests adjust `widget` by +3, -1, and +2. The effect is `inventory.adjust` and the codec is `inventory-adjustment-v1`. The initial quantity is 10. A key contains namespace, producer, sequence, and effect. Queue tokens and queue UUIDs are not part of it.

Preserve the original namespace and exact bytes when replaying records, even through a recreated queue. Changing the source records or resetting sequence numbers requires a new source incarnation and namespace. Renaming old work defeats deduplication. Different bytes under an existing key produce a conflict and leave work pending.

The command submits its records and acknowledges each one with a single call. If a call fails, even with an unknown result, the command reports it and ends, because the next run settles it. A submission can be repeated, because the IDs are fixed and the queue ignores a record that it already has. After an unknown Ack, the next run either finds the record acknowledged, or receives it again and gets the saved receipt from the destination. The client makes at most three POST attempts with the same key, with a GET after each unresolved reply while the context remains active. Keep both paths, correct the cause, and run the command again.

Each HTTP exchange requests a five-second deadline. A known success can finish its Ack under a fresh five-second context even after worker cancellation. Cancellation prevents another effect attempt. Native SQLite Commit or Rollback can outlast those deadlines. The owner waits for native work and cleanup before closing resources. An uncertain commit or rollback poisons the destination and stops this owner. An unresolved HTTP reply triggers a status lookup and, if needed, another same-key POST. An absent status cannot rule out an older delayed POST. The same key keeps both attempts safe. Only a subsequent command invocation opens a fresh Store and resolves the original request. Rejected requests and capacity failures do not cause automatic Ack.

If cancellation is already visible when `inventory.Open` starts with valid input, it returns before creating the destination. A healthy retry can initialize that fresh path. Cancellation that races after the initial check, initialization failure, or process death can leave the destination and any surviving WAL. `Open` never deletes or reinitializes an existing incomplete destination. Same-path restart requires a complete valid schema. An error alone does not prove that no business effect exists.

Stop and preserve a failed destination and its WAL. Use a fresh destination path only when authoritative evidence establishes failed first initialization and no business effect ever ran there. File size or missing tables alone is not such evidence. The demo owner starts no business work before successful initialization, but operators must also exclude prior use and other writers. Otherwise, preserve the database and WAL and investigate or restore receipts and business state at one consistent recovery point. Do not erase a destination to make a restart error disappear. Preserve original source identities and bytes. A new namespace is not a recovery workaround. Existing complete destinations and normal commit-before-Ack recovery use their original paths.

## Retention and limits

The queue uses `Synchronized`, a 64 MiB database limit, 16 pending items, 16,384 pending payload bytes, 64 receipts, four producers, 1,024-byte payloads, and 64-byte codecs. The destination uses WAL and FULL synchronization, a 250 ms busy timeout, and 64 permanent receipts. It refuses new keys at capacity while still resolving existing keys. Queue retirement and cleanup do not remove destination receipts and do not establish a safe destination expiration time.

Keep the destination's receipts and business state at one consistent recovery point. Restoring an older destination can lose effects that the queue already acknowledged. Disaster recovery needs an application replay policy beyond this example. Untrusted paths and another writer replacing symlinks are outside this private-directory ownership model.

The persistent quantity, adjustment count, and complete receipt rows are the destination oracle. The `attempts` counter counts the records passed to the client, not the HTTP requests. The other counters describe what this run learned. A change that a lookup found can come from this run or an earlier one. The existing queue qualification, including its memory measurements, covers finite software tests only on Linux amd64/local ext4. This example does not claim physical power-loss qualification or extend that qualification to other platforms or filesystems.

## HTTP ownership and boundaries

The service answers a repeated POST with the same receipt and the header `Idempotent-Replayed: true`. It listens on `127.0.0.1:0` with at most eight live connections and four admitted requests. It bounds request bodies to 1,024 bytes and responses to 4 KiB. The client disables redirects and checks the key, codec, exact request bytes, adjustment ID, and quantity before accepting success. Production authentication, TLS, and tenant authorization are application responsibilities. An arbitrary HTTP provider or an idempotency header alone does not supply this contract.

When the worker ends, the command is canceled, the server ends, or the destination fails, the owner closes the gate for new requests. It stops delivery, cancels the worker and server request contexts, and joins the worker. A known success may finish its separate bounded Ack. The owner then requests HTTP shutdown with a fresh five-second deadline and closes connections if shutdown fails. It joins Serve and all admitted handlers before closing the client transport, Store, and queue. A closed connection does not prove that its handler or SQLite operation finished. Native cleanup can outlast cancellation, so the owner retains storage until those calls return.
