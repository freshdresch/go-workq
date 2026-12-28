# workq

workq is an in-process work queue. Any number of producers add items, and any number of consumers acquire them. Each acquired item goes to one consumer.

Use the [companion runner](../runner/README.md) to own workers, optional retries, submission admission, and terminal cleanup through graceful shutdown or abort.

See the [observability recipes](observability.md) for application-owned progress counts, latency measurements, and live collection. See the [overload recipes](overload.md) to choose between waiting, rejection, discard, and a submission wait budget.

Use [queue diagnostics](diagnostics.md) to investigate capacity pressure, batch sizes, polling, and wakes. Enable counters or sampled timing at construction with `WithDiagnostics`. Diagnostics measure internal queue work. Applications still own completion and handler outcomes. For repeated operations, retain a `DiagnosticsEndpoint` to reuse one recording shard. See the [endpoint guide](diagnostics.md#retain-an-endpoint-for-repeated-operations) and the runnable [producer and consumer example](example_diagnostics_test.go).

## Package layout

`workq` owns queue construction, operations, waiting, and diagnostics endpoints. [`workq/diagnostics`](diagnostics/diagnostics.go) owns the public diagnostics configuration, enums, histograms, and snapshots. [`workq/wait`](wait/wait.go) owns the `Strategy` value, and `workq.WaitStrategy` is its alias. Wait defaults, validation, and loops remain in `workq`. Private storage, recording, and reduction live in `workq/internal/diagnostics`.

Executable recipes and their supporting tests live in [`examples/lifecycle`](../examples/lifecycle), [`examples/observability`](../examples/observability), and [`examples/overload`](../examples/overload). The core package has concise examples of its API. [`runner`](../runner/README.md) owns its worker lifecycle and examples. Run every workq package from the repository root with `go test ./workq/...`.

## Ownership and completion

A successful push reports acceptance. Acquisition removes work from the queue before application processing succeeds. Completion belongs to the application. Handler failure does not automatically redeliver acquired items, and the queue guarantees neither exactly-once processing nor durable delivery. A batch result reports the accepted prefix even on error, subject to the delivery exception for races with `Close` described under [Shutdown](#shutdown). Never replay that prefix solely because submission returned an error. See [Batch reconciliation](lifecycle.md#batch-reconciliation).

FIFO describes queue acquisition order. Concurrent API calls can return in a different order, and consumers can start or finish processing in a different order. Concurrent producers have no guaranteed wall-clock order, and a whole batch is not admitted atomically.

Elements are shallow value copies. A producer can reuse its input slice's storage after its call returns, but pointers, maps, and slice fields still reference shared payloads. Consumers can access accepted work before the producer returns. Submission does not establish a safe time to mutate referenced payloads. The application defines ownership and synchronization. `Receive` buffers belong to callers. `Consume` lends its batch only for the handler call. Copying that batch preserves values, not independent payload objects.

`Close` and closed-and-drained observations do not wait for handlers or certify successful processing. A peer may still hold acquired work. Join all owned consumers and reconcile their outcomes and accepted work. Joining alone does not prove success. Work started asynchronously by handlers needs its own owner and completion boundary. See [Stop sources, drain, or abort](lifecycle.md#stop-sources-drain-or-abort) and [Failure attribution and outcomes](lifecycle.md#failure-attribution-and-outcomes).

## Example

This program adds 100 numbers to a queue in one `PushBatch` call. Two consumers each double the numbers they receive and add them to a total. The queue holds 16 items, so `PushBatch` waits whenever the queue is full.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/freshdresch/go-workq/workq"
)

func main() {
	queue, err := workq.New[int](16)
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var total atomic.Int64
	handler := func(_ context.Context, batch []int) error {
		for i := range batch {
			total.Add(int64(batch[i] * 2))
		}
		return nil
	}

	const consumerCount = 2
	consumeErrs := make([]error, consumerCount)
	var consumers sync.WaitGroup
	for i := range consumerCount {
		consumers.Go(func() {
			consumeErrs[i] = queue.Consume(ctx, handler)
			if consumeErrs[i] != nil {
				cancel()
			}
		})
	}

	items := make([]int, 100)
	for i := range items {
		items[i] = i + 1
	}
	_, pushErr := queue.PushBatch(ctx, items)
	if pushErr != nil {
		cancel()
	}

	// Close after every producer call has returned. The consumers then drain the queue.
	queue.Close()
	consumers.Wait()

	errs := append([]error{pushErr}, consumeErrs...)
	err = errors.Join(errs...)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("total:", total.Load())
}
```

Output:

```text
total: 10100
```

## Choosing sides

`New` picks the engine from the sides that the caller declares. The engine is the ring buffer under the package.

The engines come from [`ring/frontier`](https://github.com/freshdresch/go-data-structures/blob/v0.1.0/ring/README.md), whose concurrent callers on one side finish in any order without waiting for one another, and [`ring/dpdk`](https://github.com/freshdresch/go-data-structures/blob/v0.1.0/ring/dpdk/README.md), modeled on DPDK's `rte_ring`. SPSC means a single producer and a single consumer, and MPMC means multiple producers and multiple consumers. MPSC and SPMC mix the two.

| Declared | Engine |
|---|---|
| `WithSingleProducer` and `WithSingleConsumer` | `dpdk.SPSCQueue` |
| `WithSingleConsumer` only | `frontier.MPSCQueue` |
| `WithSingleProducer` only | `frontier.SPMCQueue` |
| Neither | `frontier.MPMCQueue` |

A declared single side is a promise the library cannot check. Breaking it corrupts items, as with the ring buffers. The default is therefore MPMC, the only engine that is safe for any caller. `Receive`, `TryReceive`, and `Consume` all belong to the consumer side, so a single consumer must serialize them against each other. The same rule applies to the producer calls, so a single producer must serialize all of them.

Measured costs from the [ring comparison reports](https://github.com/freshdresch/go-data-structures/blob/f906fe10fb87e3b576db4cc98471684c8940d0a4/benchmark/README.md), in ns per `int64` element:

| Topology | Single items | Batch 32 |
|---|---:|---:|
| SPSC, `dpdk.SPSCQueue` | about 11 | 1.4 |
| MPMC, 4 producers and 4 consumers, `frontier.MPMCQueue` | 24.4 | 2.01 |
| MPSC, 4 producers and 1 consumer, `frontier.MPSCQueue` | 31.4 | 1.9 |

Single items use the faster of `Enqueue` and a one-element burst in the comparison reports: burst for MPMC, and `Enqueue` for MPSC.

`WithMaxReceiveBatch` bounds how many items one `Receive` or handler call gets, and `WithMaxPushBatch` bounds each chunk a push hands to the engine. Both must be in [1, capacity]. Each default is the smaller of 32 and the capacity.

## Waiting

**`ctx` only ends a wait.** `Push` accepts an item although `ctx` has ended if there is room, while `Submit` of the [runner](../runner/README.md) refuses it. If a producer must stop with its context, check `ctx.Err()` before each push.

A waiting caller goes through three phases. The side's `WaitStrategy` sets the counts for the first two phases.

1. **Spin.** It polls up to `Spins` times without registering anywhere. It checks `ctx` with a non-blocking `select` on `ctx.Done()` before the first poll and every 64 polls after that.
2. **Yield.** It registers so the other side knows it is checking, and it polls up to `Yields` times. It calls `runtime.Gosched` between polls, not before the first one, so a consumer woken from a park polls at once. It checks `ctx` after each poll. A caller woken from a park always gets at least one poll in this phase, even when `Yields` is 0.
3. **Park.** Unless `NeverPark` is set, it parks. With `NeverPark`, it keeps yielding and checking `ctx`, and it stays registered for the whole wait. The other side then never takes a lock to wake it.

```go
type WaitStrategy struct {
    Spins     int  // empty polls before the first yield
    Yields    int  // polls with runtime.Gosched between them, after the spins
    NeverPark bool // keep yielding after the yields instead of parking
}
```

When consumers are parked, publication and registered-consumer cleanup can wake a group sized for the visible backlog and receive batch limit. The group targets at most the smaller of capacity and the construction-time `GOMAXPROCS`. A declared single consumer retains one-at-a-time wakes. These targets count registered pollers, not handlers, and promise neither handler order nor activation latency. Successful acquisition adds no explicit handoff yield.

Wake groups make consumers runnable, but the Go scheduler decides when they execute. When other goroutines occupy the available CPUs, some consumers can start too late to participate in a burst. More participating consumers do not necessarily mean faster burst completion.

The queue does not explicitly yield after acquiring a batch to give another consumer a turn. This avoids suspending that consumer with a batch already acquired. Under contention, the tradeoff can be slower burst completion and more CPU progress for competing goroutines than with an explicit handoff yield. For latency-sensitive workloads, measure burst completion with the CPU contention expected in deployment. Wake groups do not reserve CPU capacity or guarantee prompt handler execution.

`New` rejects a negative `Spins` or `Yields` with an error that wraps `ErrInvalidWaitStrategy`. Zero is valid for both. The zero value, `WaitStrategy{}`, parks at once after the first empty poll. It never busy-waits, so a caller who passes it by mistake gets slow wakes, not a spinning CPU.

`New` reads `runtime.GOMAXPROCS(0)` once. With `GOMAXPROCS` at 1, spinning cannot help, so the queue treats `Spins` as 0, as `sync.Mutex` does. Reading it on every wait is not an option, because `runtime.GOMAXPROCS` takes the global scheduler lock even when it only reads. A program that changes `GOMAXPROCS` after `New` keeps the old choice. Since Go 1.25 the runtime also changes `GOMAXPROCS` on its own when a container's CPU limit changes, so the choice can go stale without the program doing anything. That affects spinning and the consumer wake cap, never correctness.

Each side has its own strategy, set with `WithConsumerWait` and `WithProducerWait`. Consumers wait when the queue is empty, which is the steady state when producers are the bottleneck. Producers wait when the queue is full, which is the steady state when consumers are the bottleneck. In either case, the waiting side's spinning takes CPU time from the side that sets the rate, so the waiting side should usually park soon. The exception is a consumer that must react quickly to sparse items, which may want to spin longer.

The defaults are:

| Side | Spins | Yields | NeverPark |
|---|---:|---:|---|
| Consumer | 64 | 16 | false |
| Producer | 16 | 4 | false |

Producers park sooner because a full queue usually stays full for a while, since consumers drain it at their own rate. An empty queue in a latency-sensitive service is more often a short gap.

### Collect a batch for a limited time

`Receive` and `Consume` return what is there and never wait for a fuller batch. If each call to a destination is slow, such as a write to a database, collect items for a short time first. A `Receive` whose context ends loses no items, so this function loses none either. It repeats the call, because one `Receive` returns at most `WithMaxReceiveBatch` items:

```go
// receiveBatch waits for a first item, and then at most maxWait until batch is full.
func receiveBatch(
	ctx context.Context,
	queue *workq.Queue[int],
	batch []int,
	maxWait time.Duration,
) (int, error) {
	count, err := queue.Receive(ctx, batch)
	if err != nil {
		return 0, err
	}
	filling, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	for count < len(batch) {
		received, err := queue.Receive(filling, batch[count:])
		if err != nil {
			break // Once the queue is empty, the next call reports that it is closed or that ctx ended.
		}
		count += received
	}
	return count, nil
}
```

[`ExampleQueue_Receive_timedBatches`](example_test.go) shows the loop around it. **After `ctx` has ended, the function still returns the items that are there**, so check `ctx.Err()` after each call if you must stop at once.

## Shutdown

The [lifecycle recipes](lifecycle.md) separate graceful source stop from immediate abort. Graceful stop requests an end to admission while consumers drain already admitted work. An operational failure or explicit abort cancels the shared worker context. Both paths join every owned goroutine.

`Close` follows the rule for closing a Go channel. Call `Close` only after every producer call has returned. The consumers then receive every pushed item before they see the queue closed.

Unlike a Go channel, `Close` does not panic. Every producer call made after `Close` returns `ErrClosed` and pushes nothing. A second `Close` does nothing.

A producer call that races with `Close` breaks the rule. It does not panic. When the library detects the race, the call returns `ErrClosedDuringPush`, and its items may not be delivered. A nil error means delivery only when no producer call overlaps `Close` and the consumers keep receiving until the queue is closed and drained. If every `Consume` returns early, through a handler error or `ctx`, nothing drains the queue. A producer that waits after every consumer has returned, without a `Close`, waits until its `ctx` is done. Pass a `ctx` that the owner cancels when the consumers stop. Running producers and consumers in one `errgroup` does this.

### Pipelines

A pipeline chains queues. A stage's handler calls `PushBatch` on the next stage's queue with the `ctx` it receives, so the stage's handlers are the next stage's producers. Close the first queue after its outside producers return. Wait until every `Consume` on that queue has returned, for example with a `sync.WaitGroup`. Only then close the next queue. Closing every queue at once breaks the rule for every queue after the first. [`Example_pipeline`](../examples/lifecycle/example_test.go) shows this order. The [pipeline recipe](lifecycle.md#pipelines) covers failure attribution and partial forwarding.

### Self-feeding queues

Crawlers and recursive tasks have handlers that push new items into their own queue. Two rules apply.

1. **Never block or drop in the handler.** If every consumer's handler blocks in `Push` on the same full queue, nothing drains it. Dropping an item on `ErrFull` loses work. Retrying `TryPush` in a loop deadlocks, as blocking does. Keeping the item for a later call strands it, because the handler may never be called again. Instead, the handler offers new items with `TryPush` or `TryPushBatch`. Items that do not fit go on a stack local to the handler call. The handler processes that stack until it is empty before it returns. It offers new items found along the way in the same way.
2. **Close from the last handler, not from outside.** The handlers are producers, so the channel rule forbids calling `Close` while any handler might still push. Keep an atomic count of outstanding work:
   - Each item counts from just before its push until a handler finishes it. Items on a handler's local stack still count.
   - The owner, meaning the code that sets up the queue, holds one count of its own from the start.
   - Each outside producer, such as a seeder, holds one count for its whole life. The owner adds that count before it starts the producer. The producer removes it only after its last push call returns.
   - The owner releases its own count only after it has started every outside producer.
   - Whoever brings the count to zero calls `Close`. That can be a handler that finishes the last item, an outside producer giving up its count, or the owner.

At zero, no outside producer can push again, and no item is queued, in a handler, or on a local stack. So no push is in flight, and the channel rule holds. The owner's count, and adding each producer's count before it starts, prevent the mistake that `sync.WaitGroup` warns about. Without them, a handler could finish the first seeder's last item and call `Close` before a second seeder had counted itself.

A handler or seeder failure records its cause and cancels the shared worker context. Join all seeders and consumers, then close for cleanup. Do not decrement failed or abandoned items to force the count to zero. The [self-feeding recipe](lifecycle.md#self-feeding-queues) demonstrates abort with a positive outstanding count.

When a self-feeding queue is a pipeline stage, the handlers of the stage before it are outside producers. The owner holds one count on that stage's behalf. It releases that count after every `Consume` on the upstream queue has returned.

A handler that pushes into its own queue makes the consumers producers. A queue built with `WithSingleProducer` then has more than one producer, which breaks the declaration. Such a queue needs the default MPMC engine, or MPSC when it has one consumer. [`Example_selfFeeding`](../examples/lifecycle/example_test.go) shows the pattern.

## When to use something else

A plain channel is enough if each item takes about 1 µs or more to process, or if you cannot move items in batches. In a [measurement](../benchmark/workq/lightweight.md) with two producers, two consumers, and batches of 32, `workq` moved about ten times as many items as a channel when the work was minimal, and 59% more when it took 100 ns. At 1 µs, both were equally fast. With single items, `workq` was 22% faster for minimal work, 7% slower at 100 ns, and used more CPU time in both cases. A channel of slices that are ready beforehand was faster than `workq` for minimal work.

A Disruptor-based library is the better choice in two cases. The first is when every handler must see every event. In the LMAX Disruptor, every handler sees every event, and handlers can be gated on each other to form a dependency graph. This library does not offer either one. The second is when the workload publishes one event at a time and single-event latency matters most. In unpublished smoke runs against `smarty/go-disruptor` v0.5.0, the Disruptor was about 10 ns faster per single event, probably because it claims slots with an atomic add. This library aims at batched workloads and does not try to close that gap.

For single items without the Disruptor's model, a plain MPMC queue is also faster, such as the one in xsync, a Go concurrency library. In the [MPMC comparison report](https://github.com/freshdresch/go-data-structures/blob/f906fe10fb87e3b576db4cc98471684c8940d0a4/benchmark/ring/mpmc.md), xsync moved a single `int64` in 18.0 ns. `frontier.MPMCQueue` took 24.4 ns with one-element bursts and 30.8 ns with `Enqueue` and `Dequeue`, before this library adds its own cost.

Maintainers and contributors can read the [wakeup protocol](wakeup.md) before changing waiting, wake selection, cancellation, closure, or an engine.
