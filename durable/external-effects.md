# Applying external effects with a durable queue

`durable` can deliver an operation again after its destination already committed it. Make that retry safe by giving the destination a stable operation key and an atomic way to record both the effect and its receipt. A matching retry returns the original result. Acknowledge the queue only after establishing that destination success.

**Do not use the ID of a record with `Entry.SkipIfWaiting` as the operation key.** Such a record stands for every change up to the start of its attempt. After a failed attempt whose effect happened, a second attempt can carry a newer state under the same ID, and the destination would refuse it as a repeat. The effect must overwrite the target with the current state, or deduplicate by the version of the state that it read. The guide to the queue describes [such work](README.md#skip-work-that-already-waits).

Read this guide if a handler changes anything outside the queue, such as a database, another service, or an email. If you use `worker.Run`, returning nil from the handler acknowledges the record, and returning an error makes the queue retry it later, until its attempts run out or the error wraps `worker.Final`. The fragments below call the queue directly, because the examples use loops of their own.

This gives at most one committed effect per key when every destination writer follows the protocol and storage preserves its records. Eventual completion also needs retained intent, retries, available capacity, and a destination that eventually resolves the operation. Only with both properties can an application call the operation exactly once. Handlers can execute repeatedly, and destination commit and queue acknowledgment remain separate transactions.

Two examples show the same inventory adjustment across different destination boundaries:

- [Transactional destination](../examples/transactional/README.md) commits the inventory change and receipt in one SQLite transaction.
- [HTTP idempotency destination](../examples/idempotency/README.md) runs a loopback service that persists the same transaction before replying. The client validates a matching receipt.

Both examples have a loop of their own, which reports a failed effect with `Fail` and then stops. For new code, use [`worker.Run`](README.md#process-records), which goes on with the other records.

Both start with quantity 10 and apply +3, -1, and +2. After completion, persistent quantity is 14 and the adjustment count is 3. Replay preserves those totals. Their READMEs give Go and Bazel commands, restart instructions, and a deliberate stop between destination commit and Ack.

The [printing example](../examples/durable/main.go) shows how to process a queue with `worker.Run`. Its output can repeat after a crash between printing and Ack. Printing has no durable receipt and is outside the effect guarantee described here.

## Assign identity when the source records intent

An effect key identifies a logical business operation, across every delivery attempt and restart. Include the destination contract or tenant, source stream incarnation, durable operation ID, and effect name. Several effects from one source occurrence need separate effect names.

The examples derive the operation ID from `durable.ID`, which is wrong for [records with `SkipIfWaiting`](README.md#skip-work-that-already-waits). Their [request mapping](../examples/transactional/source.go) uses the delivery's original codec and bytes:

```go
request := inventory.Request{
	Key: inventory.Key{
		Namespace: sourceNamespace,
		Producer:  delivery.ID.Producer,
		Sequence:  delivery.ID.Sequence,
		Effect:    "inventory.adjust",
	},
	Codec:   delivery.Codec,
	Payload: delivery.Payload,
}
```

Here `sourceNamespace` is persisted source configuration, and `delivery` is a `durable.Delivery`. The `inventory` package is internal example code, not a supported destination adapter. Applications implement their own domain transaction with the same guarantees.

The [key encoding](../examples/internal/inventory/key.go) is versioned and length-delimited. It preserves all 16 producer bytes and the full unsigned 64-bit sequence. The database stores sequence as eight big-endian bytes, so values above SQLite's signed integer range remain distinct. Do not concatenate arbitrary components with an ambiguous separator.

Preserve the key version and namespace across retries, software upgrades, source replay, and queue recreation. A genuinely new source incarnation needs a new namespace if it can reuse IDs. Renaming old work makes it a new effect and defeats deduplication. This applies to restored backups too. Queue directories, UUIDs, delivery tokens, and process IDs must not determine the effect key. Tokens fence queue operations for an attempt. They cannot fence an old destination request.

If several queue IDs can represent the same logical effect, carry a separate business operation ID in the payload. Conversely, two intentional identical purchases need distinct operation IDs. A payload hash alone cannot distinguish them.

Persist the codec and exact request bytes with the intent, then compare them on every duplicate. Different bytes under the same key are a conflict, even if they decode to the same business value. If semantic equality is required, canonicalize once before persisting the intent. Never regenerate timestamps or other changing fields on retry. The examples retain bounded exact bytes, so they need no hash-collision assumption.

## Commit the receipt with the business change

The [inventory transaction](../examples/internal/inventory/apply.go) owns both the receipt and inventory tables in a destination database outside the queue directory. Every writer must use this transaction protocol:

1. Begin a transaction with the destination's required isolation and uniqueness enforcement.
2. Read the receipt for the complete key. If it exists, compare its codec and exact request bytes.
3. If the request matches, return the saved result after successful transaction completion. If it differs, return a conflict without changing the receipt or inventory.
4. For a new key, validate the business request and capacity, then insert a provisional receipt.
5. Apply the inventory change and fill the receipt with its original result in that transaction.
6. Commit both records before reporting success.

A failed business update rolls back the provisional receipt too. No committed incomplete receipt counts as success. The example checks affected-row counts, the item, nonnegative quantity, and signed overflow. A duplicate returns the original resulting quantity, even after later adjustments change the current inventory.

The SQLite destination uses WAL, FULL synchronization with `fullfsync`, an immediate write transaction, and a 250 ms busy timeout. It verifies these settings on its owned connection. The write transaction serializes receipt inspection with competing writers. Other databases need their own isolation and uniqueness recipe. Copying the SQL without those guarantees is insufficient.

The worker calls `Store.Apply` before `Queue.AckBatch`. This fragment shows one attempt after receiving a delivery. It uses the request above, an open `store` and `queue`, and owner-provided `ctx` and `ackParent` contexts inside a function returning `error`:

```go
if _, err := store.Apply(ctx, request); err != nil {
	return fmt.Errorf("apply adjustment, leave queue work pending: %w", err)
}
ackCtx, cancel := context.WithTimeout(ackParent, 5*time.Second)
defer cancel()
commit, err := queue.AckBatch(ackCtx, []durable.Token{delivery.Token})
if err != nil {
	return fmt.Errorf("destination succeeded, Ack %s: %w", commit.Decision, err)
}
return nil
```

The [complete worker](../examples/transactional/worker.go) adds bounded retries of `Store.Apply`. It does not resolve an unknown Ack itself, because the next run either finds the record acknowledged, or receives it again and gets the saved result. The owner keeps a separate bounded Ack lifetime available after worker cancellation so a known success can still be recorded. A returned error leaves responsibility with that owner. It never authorizes an unguarded second inventory update.

An uncertain destination commit requires authoritative recovery with the same key and bytes. In this example, a commit or cleanup error marks the Store failed before releasing its connection. Waiting and later operations cannot reuse it. The owner stops, joins its workers, closes the Store, and opens a fresh Store on the next command invocation. A new immediate transaction can then recover a matching receipt or perform the still-owed atomic operation. A failed lookup proves neither success nor absence.

**Do not erase a destination to make a restart error disappear, and do not use a new namespace as a recovery workaround.** An error alone does not prove that no business effect exists. The README of the transactional example describes how [its destination](../examples/transactional/README.md#identity-and-recovery) handles a failed creation, a busy database, and slow native cleanup.

## Require durable idempotency from an HTTP destination

The [HTTP client](../examples/idempotency/client.go) sends `POST /adjustments` with the canonical key in `Idempotency-Key`, the codec in `X-Adjustment-Codec`, and the original payload body. The [server](../examples/idempotency/server.go) uses the same atomic inventory transaction. `GET /adjustments/{key}` reads a persisted receipt in an authoritative transaction.

A successful reply includes the key, codec, exact original request, adjustment ID, and original result. The client checks this binding and the result shape before permitting Ack. A 2xx status alone does not establish success. A POST can return either a newly committed or a saved receipt, and the header `Idempotent-Replayed` marks a saved one. The remote example reports the two as `applied` and `already_applied`, and a receipt that only a GET found as `found_by_lookup`. The persistent adjustment count measures committed business effects.

If a reply is lost, malformed, mismatched, canceled, or uncertain, keep the queue entry pending. Query the same key or retry the identical POST within the destination's contract. A matching successful receipt permits Ack. A rejection or conflict stops for application or operator action. A 503 or transport error remains unresolved.

Even an authoritative absent response cannot prevent an older POST from arriving afterward. Both requests must use the same key and atomic destination protocol. An eventually consistent read, expired key, or timeout never permits a new key or a non-idempotent fallback. An expired or unresolvable key requires authoritative reconciliation before further automatic progress.

A header named `Idempotency-Key` supplies no guarantee by itself. A participating destination must persist the request binding and result, serialize concurrent duplicates, and retain receipts through the application's replay horizon. Production authentication must also scope keys to the correct tenant. The example uses loopback HTTP without production authentication or TLS.

Writing a local receipt before an arbitrary network call can suppress an effect that never happens. Writing it afterward can permit duplicates. Holding that local transaction open during the call does not close the gap. If a service calls another destination, that next destination must also supply the required idempotency or atomicity contract. A separate local result journal, if needed, is another recoverable operation.

## Recover queue state without guessing destination state

Keep the logical key, queue ID, destination outcome, and queue decision separate in diagnostics. Do not log request payloads to explain recovery. These actions assume immutable source records and that all previous workers acknowledged only established destination success:

| Observation | Next action |
| --- | --- |
| Destination success, Ack `Applied` | Finish this attempt and retain the destination receipt. |
| Destination success, Ack `NotApplied` | Resolve the refusal before another valid Ack. |
| Success, Ack `Unknown` | Use healthy ordered Lookup, retry the exact current token, or end the program. After the next start, the record is acknowledged or comes again. |
| Destination unresolved | Resolve or retry the original key at the destination. Do not Ack yet. `Fail` schedules the retry. |
| Queue `StatusPending` after reopen | Receive a current token, resolve or apply the same key, then Ack. |
| Queue `StatusAcknowledged` | Do not apply the effect again. |
| Queue `StatusDead` | Resolve the original key at the destination, then call `RetryNow` to deliver the work again or `Drop` to give up on it. The record becomes `StatusExpired` when its period ends, 7 days by default. |
| Queue `StatusDropped` or `StatusExpired` | Do not resubmit, because the queue ignores the entry while it keeps the receipt. Neither status proves that no effect happened. The status becomes `StatusAbsent` when the queue removes the receipt, after 7 days by default. A submission then runs the work again. |
| Queue `StatusAbsent` | Resubmit original bytes if retained source intent says the operation is owed. The work can also have finished before the queue removed its receipt, after 7 days by default, so resolve the original key at the destination first. An entry with `SkipIfWaiting` can also have been skipped. If your records say so, treat it as done, and otherwise submit it again. |
| Queue `StatusRetired` | Respect the replay barrier. A retired hole does not prove an effect happened. |
| Lookup or inspection error | Preserve uncertainty and stop dependent progress. |

`NotApplied` describes only that queue invocation. An earlier invocation can still exist. `Unknown` can mean a command is still executing. Healthy ordered `Queue.Lookup` settles earlier queue handoffs, but it does not query the destination. If the queue is no longer healthy, stop and join workers, close it, and use successful offline `durable.Inspect` before recovery. Keep the store quiescent across inspection calls. Inspect cannot restore lost NORMAL transactions.

Never fabricate a token after a stale-token refusal. Fail, Snooze, Release, and reopen invalidate old attempts. Receive a current delivery, recover its saved destination result, and acknowledge that token. Stop using an attempt before Fail, Snooze, or Release, and join old workers before reopening. Cancellation of an HTTP request does not prove that its server stopped. Destination deduplication must cover delayed requests after local workers finish too.

## Preserve per-item outcomes in batches and runners

A batch groups transport work. It does not create one business transaction or one identity. For independently committed items A, B, and C, if A succeeds, B is unresolved, and C is rejected, only A is eligible for Ack. Resolve B by its original key. Leave C pending for an explicit application decision, or call `Queue.Fail` with `Final`, which keeps C as a dead record until you act or `Config.Retry.DeadRetention` ends. Replaying the source batch preserves every original key.

`AckBatch` is atomic within the queue. A stale member can refuse the whole Ack batch even though several destination effects already succeeded. Recover their receipts and use current tokens. The [batch fixtures](../examples/transactional/batch_test.go) exercise both histories. If an application needs an atomic business batch, its destination must commit all mutations and receipts together, and an uncertain commit requires reconciling every member.

The [runner adapter fixture](../examples/transactional/runner_test.go) initializes every result as failed before attempting effects. It sets `runner.ResultSucceeded` only after established destination success. An unknown outcome must never become a zero-value success. That fixture leaves the work of a terminal failure held, so the supervisor must notice the failure instead of waiting forever for `ErrDrained`. In an application, call `Queue.Fail` for a terminal failure, and the queue delivers the work again after a delay or marks it dead.

This handler body uses the example's `effectRequest` mapping and returns one explicit result per `durable.Delivery`. The fixture also models a lost success observation to test the unresolved path:

```go
results := make([]runner.Result, len(deliveries))
for index := range results {
	results[index] = runner.Result{State: runner.ResultFailed, Err: inventory.ErrUnresolved}
}
for index, delivery := range deliveries {
	_, err := store.Apply(ctx, effectRequest(delivery))
	if err != nil {
		results[index] = runner.Result{State: runner.ResultFailed, Err: err}
		continue
	}
	results[index] = runner.Result{State: runner.ResultSucceeded}
}
return results
```

The [batch example](../examples/batches/main.go) reports whole batches without a runner. If you use one, the guide to [your own loop](own-loop.md) lists what to avoid with canceled handlers, panics, and the limit on retained failures. `runner.SubmitBatch` transfers its accepted prefix even when it returns an error. Release the unaccepted suffix that nobody is processing, and the work that the runner abandons. Keep Ack service alive until workers and terminal callbacks finish. A terminal callback returns its error, which aborts the runner. It cannot join its own runner. On interruption, stop delivery, cancel and join the feeder and workers, finish callbacks, and then close the queue and destination. Runner success counters do not prove Ack committed.

## Keep source intent in an outbox

A destination receipt cannot recover an intent lost before queue submission. If a source business change and its submission are separate writes, a crash between them can leave no work to deliver. Commit the source change and an outbox row in one source database transaction.

The package `durable/outbox` relays such rows to the queue. [Submit jobs with a database transaction](README.md#submit-jobs-with-a-database-transaction) has the table, the source, and the rules for the application. The [focused outbox fixture](../examples/transactional/outbox_test.go) joins the relay with the inventory destination of the transactional example and kills the process at each step.

Assign the identity and serialize the immutable request before you commit the source intent, and never change either afterward. Every submission of a row then carries the original ID, codec, and bytes, so the effect key of each attempt is the same.

A crash before the source commit leaves neither change nor intent. A crash after it leaves an unsettled row. A crash after queue acceptance but before the row is settled causes an identical resubmission, which changes nothing while the queue keeps the receipt of the ID, 7 days after the record finished by default. A row whose entry the queue skipped because of `SkipIfWaiting` counts as accepted, because a waiting record will do its work. Such an entry leaves no receipt, so a resubmission after a crash can be accepted, and the work then runs once more.

The relay needs no Lookup after an `Unknown`. The rows stay unsettled, and the next `outbox.Run` submits them again.

A row that the queue refuses with `ErrRetired` is not accepted. Retirement includes holes that were never submitted, so neither the refusal nor `StatusRetired` proves that the work ran. The relay settles such a row with the reason and reports it. Keep the row, raise an alert, and resolve the original key at the destination. If the effect is still owed, the queue never accepts the old ID again, so add a row with a new ID. The destination must still get the original key, so carry that key in the payload if you otherwise derive it from the ID.

A row that the queue refuses with `ErrConflict` has the ID of another record, or of the same record with other bytes. Resolve the original key at the destination before you use a new ID, or the work can run twice.

Do not use the largest observed sequence as a scan cursor. Sequence 12 can commit before 11, and a cursor advanced to 12 would skip the later row forever. Select rows by their mark. A settled row records accepted intent, not completion. Only a contiguous frontier of established business and queue completion, plus durably excluded holes, can inform retirement and source replay policy.

`outbox.Run` refuses a queue with `ProcessCrash` (NORMAL), because a power loss could remove a record whose row is already settled. If you relay to such a queue on your own, a mark cannot end the recovery obligations of the source. Retain the original intent until destination completion is reconciled, and also scan the marked rows whose completion is unproved. For each one, query the original destination key. A matching successful receipt establishes the effect. Otherwise, preserve uncertainty or retry through destination idempotency.

Rows with the same `Entry.SerialKey` take effect in order if the source returns them in order. The exception is a row with `Entry.FreeSerialKeyWhenDead` whose record became dead: the later rows of its key do not wait for it. After a retry, it takes effect after the rows of its key that the queue accepted before the retry. Without a key, effects can commit in any order. If operations then depend on order, enforce the sequence at the destination.

## Retain receipts through replay and restore

Destination receipts must outlive every path that can replay the original operation. Include queue redelivery, source backups, outbox backlog, delayed network requests, manual recovery, and recreated queues. The examples retain receipts indefinitely and refuse new keys at 64 receipts. Existing keys still resolve at capacity. A bounded queue does not imply a bounded destination history.

Queue `RetireThrough`, cleanup, and the removal of receipts after their period affect only queue records. None of them proves that old network requests stopped or that a new queue will reject old source work. Successful Ack, queue cleanup, and age alone do not justify destination receipt expiration. Unbounded replay has no proved finite receipt TTL.

A production cleanup policy needs a durable, monotone barrier honored by every replay path, no unresolved work below it, and protection from delayed requests. A destination-specific floor checked atomically before applying old keys is one possible design. Its identity ordering and restore policy must preserve that barrier. The examples implement no such floor or receipt cleanup.

Keep destination business state and receipts at one consistent recovery point. Preserve the SQLite database and surviving WAL together. Restoring only one side breaks the transaction premise. Even a consistent older destination snapshot can lose effects the queue already acknowledged. Coordinate source, queue, and destination recovery so those original identities can be reconciled or replayed. Never rename restored operations to force them through.

## Understand the durability and deployment limits

`Synchronized` uses FULL. Successful queue mutations survive application and system crashes under the queue's documented storage assumptions. `ProcessCrash` uses NORMAL, which permits recent mutations, such as submissions, Acks, failures, and retirement floors, to roll back after OS crash or power loss. The possible loss has no bounded time window.

A lost Ack can redeliver a committed effect, which a retained destination receipt absorbs. A lost sole submission leaves no recoverable intent, which destination idempotency cannot repair. A lost retirement floor can admit old work again, so the floor cannot justify deleting destination receipts. A FULL queue Ack also cannot repair destination success reported before its own storage was durable.

The examples require Linux or macOS on amd64 or arm64, cgo, private directories on local ext4 or APFS, and storage that honors synchronization. Keep the destination outside the queue directory. Untrusted paths, concurrent symlink replacement, and production HTTP security are outside their ownership model. Payloads are bounded at 1,024 bytes, codecs at 64 bytes, and HTTP responses at 4 KiB. The HTTP service bounds active requests and live connections. Its deadlines request cancellation, but owners still join handlers and native storage work before resource closure.

The [queue profile](PROFILE.md) describes finite software qualification. Process-kill tests and modeled lost-response or NORMAL histories establish application behavior for those histories. They do not establish physical power-loss qualification or qualify another deployment filesystem. There is no cross-destination atomicity, automatic compensation, or universal exactly-once HTTP or email guarantee in this pattern.
