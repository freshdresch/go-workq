# Write your own loop

[`worker.Run`](README.md#process-records) handles everything on this page for you. Write a loop of your own if your handlers work on batches. A mistake in such a loop loses or repeats work, so start from the [batch example](../examples/batches/main.go). Such a loop works with a `*durable.Queue`, which [typed jobs](README.md#submit-typed-jobs) have too, as the result of `queue.Durable()`. Its handler can call `Dispatch` for each delivery of a typed job.

The example receives a batch, calls the handler, and reports the result before it receives the next one. A crash therefore costs only the attempts of the batch in the handler, and a successful batch needs one Ack commit instead of one for each record. An error fails every record of a batch, so one bad record can use up the attempts of the others. To avoid that, report each record on its own if the handler can tell which one failed.

## Receive records

`Receive` returns up to `limit` records, but never more than `Delivery.ReceiveItems`. If you set that above `Batches.AckItems`, 256 by default, acknowledge a full batch in parts. To raise `Batches.AckItems`, raise `Group.Operations` to at least the same value. Above 1,148, `Progress.Retained` must also exceed its default of 256 KiB, and the profile has [its minimum](PROFILE.md#parameterized-working-memory-ledger). Each record comes with a token, which identifies the attempt. A token works only until the attempt ends or the session closes, except that you can repeat an `AckBatch` while the session accepts changes and the receipt exists. It protects the queue from an old worker, but not the destination.

- Only the caller that received a record may work on it. An attempt has no time limit, so the queue never takes a record back during a session.
- Once `Receive` has taken a record, a canceled context does not stop it.
- Call `Receive` from one goroutine or a few, and hand the records to your workers. Each change of the queue wakes every waiting `Receive`, so hundreds of them slow it down.
- `Receive` commits the start of each attempt before it returns, and `Release` also writes, so a full disk can stop the session in either call.

Records of a higher [priority](README.md#set-priorities) come first, but the others keep a share. Within a priority, ready records load in the order in which they were accepted. A record that was blocked usually loads before those that were accepted later, once the one before it ends. Released or retried records get a share of the loads. Each of them loads eventually, even under a backlog that never empties, but the wait grows with their number.

**Report the records that you hold without waiting to receive more.** If the next record does not fit in the free part of `Delivery.Retained`, the queue makes room with loaded records of lower priorities. If that is not enough, nothing else loads until an Ack, `Fail`, `Snooze`, `Release`, `Drop`, or `Cancel` frees enough space for it, or until a further `Receive` lets more records of lower priorities make room. To hold more large records at once, set [`Deliveries`](README.md#process-records).

## Resolve each attempt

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

## Stop work that is canceled

[`Cancel`](README.md#cancel-a-record) tells the holder of a record through the channel from `delivery.Canceled()`, which then closes. Watch it beside the work of each record, and end the context of the work:

```go
func process(
    ctx context.Context,
    delivery durable.Delivery,
    work func(context.Context, durable.Delivery) error,
) error {
    ctx, cancel := context.WithCancelCause(ctx)
    defer cancel(nil)
    go func() {
        select {
        case <-delivery.Canceled():
            cancel(worker.ErrCanceled)
        case <-ctx.Done():
        }
    }()
    return work(ctx, delivery)
}
```

Then resolve the attempt as usual. `AckBatch` acknowledges the record if its work is done. `Fail`, `Snooze`, and `Release` drop it, and `Canceled` in their results is true. **A loop that ignores the channel still has to resolve the attempt**, because the record keeps its `SerialKey` and its place in `MaxRunning` until then. For a batch, stop only the canceled records, because the others are still wanted. On v1, the channel is nil, so the `select` waits only for the context.

## Stop your loop

To drain the queue, stop the sources, call `StopAdmission`, and process records until `Receive` returns `ErrDrained`. The queue is then [drained](README.md#stop-the-workers), as for `worker.Run`.

To stop without waiting for the remaining work, call `StopDelivery`, cancel and join your workers, and release the unfinished attempts. **Pass `Release` a context that the stop does not cancel, or it releases nothing.** The channel from `DeliveryStopped` closes once `Receive` takes no more records, for this or any other reason, so a goroutine that is not in `Receive` also notices the stop. `Err` then returns nil after `StopDelivery`, and the reason if the queue itself stopped, such as `ErrStorage` after a fault. The channel from `Stopping` closes only in the second case.

**Close the queue only after every worker and callback has finished.** Otherwise, the next `Open` counts the attempts that they still held. Also join old workers before you reopen the queue, because a token cannot stop the external effects of a worker that still runs. `Close` does not need an empty queue.

## Join the queue with a runner

You can also join the queue with [`runner`](../runner/README.md), but it holds more records than its handlers use:

1. A feeder goroutine calls `Receive` and passes the records to the `SubmitBatch` of the runner.
2. That call returns how many records the runner accepted, also with an error. The runner owns those until its terminal callbacks finish. Stop using the records that it did not accept, and release only them, with a context that the stop does not cancel.
3. In `OnTerminal`, acknowledge only records whose handler succeeded, call `Fail` for failed work, and call `Release` for abandoned work. If one of these calls fails, return the error, which aborts the runner.
4. A second goroutine watches `Stopping` and aborts the runner, because the feeder does not notice that the queue stopped while it waits in `SubmitBatch`.

Avoid these mistakes:

- If an abort interrupts a handler that returns results, it must return `runner.PeerCanceled(ctx)` for its records. A `ResultFailed` with `ctx.Err()` is an ordinary failure and costs an attempt. `PeerCanceled` returns such a failure itself if your own timeout ended the context. `runner.Items` and `runner.WholeBatch` make the same distinction if the handler returns the error of its context. If a call reports the cancellation with an error of its own, such as `signal: killed` from `os/exec`, return `errors.Join(ctx.Err(), err)`.
- The runner does not recover panics. A panic ends the process, and every record that the feeder and the runner hold loses an attempt, not only the one that caused it. Recover inside the handler.
- `Wait` and `Shutdown` return at most `ErrorLimit` failures, 16 by default, and handler failures count too. Record each result that the queue did not confirm on your own.
- A callback must never join its own runner.
- The success counters of the runner do not prove that the queue stored an Ack.
