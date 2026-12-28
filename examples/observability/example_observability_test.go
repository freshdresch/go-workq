package observability_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/workq"
)

type submissionOutcome int

const (
	submissionSuccess submissionOutcome = iota
	submissionFull
	submissionCanceled
	submissionDeadline
	submissionClosed
	submissionCloseRace
	submissionOther
	submissionOutcomeCount
)

func classifySubmission(err error) submissionOutcome {
	switch {
	case err == nil:
		return submissionSuccess
	case errors.Is(err, workq.ErrClosedDuringPush):
		return submissionCloseRace
	case errors.Is(err, workq.ErrClosed):
		return submissionClosed
	case errors.Is(err, workq.ErrFull):
		return submissionFull
	case errors.Is(err, context.Canceled):
		return submissionCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return submissionDeadline
	default:
		return submissionOther
	}
}

// submissionCounts belongs to one producer until it has returned, so it needs no lock. An item that
// is pushed again after an error counts as offered twice.
type submissionCounts struct {
	calls      int64
	offered    int64
	accepted   int64
	unaccepted int64
	outcomes   [submissionOutcomeCount]int64
}

func (counts *submissionCounts) recordBatch(offered, accepted int, err error) {
	counts.calls++
	counts.offered += int64(offered)
	counts.accepted += int64(accepted)
	counts.unaccepted += int64(offered - accepted)
	counts.outcomes[classifySubmission(err)]++
}

func (counts *submissionCounts) merge(other submissionCounts) {
	counts.calls += other.calls
	counts.offered += other.offered
	counts.accepted += other.accepted
	counts.unaccepted += other.unaccepted
	for i, count := range other.outcomes {
		counts.outcomes[i] += count
	}
}

// processingCounts says what happened to the items that the handlers got. In these examples, an
// item is completed once the function that processes it has returned nil.
type processingCounts struct {
	acquired    int64
	completed   int64
	failed      int64
	unattempted int64
	// unresolved counts the items of handlers that failed without saying which items were done.
	unresolved int64
	// failedHandlerCalls includes the calls that stopped early because their context ended.
	failedHandlerCalls int64
}

func (counts *processingCounts) merge(other processingCounts) {
	counts.acquired += other.acquired
	counts.completed += other.completed
	counts.failed += other.failed
	counts.unattempted += other.unattempted
	counts.unresolved += other.unresolved
	counts.failedHandlerCalls += other.failedHandlerCalls
}

// processObservedItems processes one item after the other, stops at the first error, and counts
// what happened to each.
func processObservedItems(
	ctx context.Context,
	batch []int,
	process func(context.Context, int) error,
) (processingCounts, error) {
	counts := processingCounts{acquired: int64(len(batch))}
	for i, item := range batch {
		if err := ctx.Err(); err != nil {
			counts.unattempted = int64(len(batch) - i)
			counts.failedHandlerCalls = 1
			return counts, err
		}
		if err := process(ctx, item); err != nil {
			counts.failed = 1
			counts.unattempted = int64(len(batch) - i - 1)
			counts.failedHandlerCalls = 1
			return counts, err
		}
		counts.completed++
	}
	return counts, nil
}

type finalProgress struct {
	// deliveryValid is false if a push raced Close. Its items may be lost, so unacquired stays zero
	// although the number is unknown.
	deliveryValid bool
	// unacquired counts the items that stayed in the queue, such as after an abort.
	unacquired int64
	// countsAgree means that each acquired item has one result, and that the consumers did not acquire
	// more items than the producers pushed.
	countsAgree bool
	// drained means that every accepted item is completed.
	drained bool
}

// reconcileProgress compares the counts of the producers and the consumers. Call it only after all
// of them have returned.
func reconcileProgress(
	submissions submissionCounts,
	processing processingCounts,
	lifecycleErr error,
) finalProgress {
	processed := processing.completed + processing.failed +
		processing.unattempted + processing.unresolved
	processingAgrees := processing.acquired == processed
	if submissions.outcomes[submissionCloseRace] > 0 {
		return finalProgress{countsAgree: processingAgrees}
	}

	unacquired := submissions.accepted - processing.acquired
	countsAgree := processingAgrees && unacquired >= 0
	succeeded := lifecycleErr == nil && processing.failedHandlerCalls == 0
	return finalProgress{
		deliveryValid: true,
		unacquired:    unacquired,
		countsAgree:   countsAgree,
		drained:       countsAgree && succeeded && submissions.accepted == processing.completed,
	}
}

// Counting without a lock. Each producer and each consumer has counts of its own. After all have
// returned, the example adds the counts up and checks that no item is missing.
func Example_observabilityCounts() {
	queue, err := workq.New[int](4, workq.WithMaxReceiveBatch(2))
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()

	var consumerCounts [2]processingCounts
	var consumerErrors [2]error
	var consumers sync.WaitGroup
	for worker := range consumerCounts {
		consumers.Go(func() {
			consumerErrors[worker] = queue.Consume(abortCtx, func(ctx context.Context, batch []int) error {
				counts, err := processObservedItems(ctx, batch, func(context.Context, int) error {
					return nil
				})
				consumerCounts[worker].merge(counts)
				return err
			})
			if consumerErrors[worker] != nil {
				abort()
			}
		})
	}

	var producerCounts [2]submissionCounts
	var producerErrors [2]error
	var producers sync.WaitGroup
	for worker := range producerCounts {
		producers.Go(func() {
			batch := [4]int{worker * 4, worker*4 + 1, worker*4 + 2, worker*4 + 3}
			accepted, err := queue.PushBatch(abortCtx, batch[:])
			producerCounts[worker].recordBatch(len(batch), accepted, err)
			producerErrors[worker] = err
			if err != nil {
				abort()
			}
		})
	}

	producers.Wait()
	queue.Close()
	consumers.Wait()

	var submissions submissionCounts
	var processing processingCounts
	for _, counts := range producerCounts {
		submissions.merge(counts)
	}
	for _, counts := range consumerCounts {
		processing.merge(counts)
	}

	lifecycleErr := errors.Join(errors.Join(producerErrors[:]...), errors.Join(consumerErrors[:]...))
	report := reconcileProgress(submissions, processing, lifecycleErr)
	if lifecycleErr != nil {
		fmt.Println("lifecycle failure:", lifecycleErr)
	}

	fmt.Printf(
		"calls: %d, offered: %d, accepted: %d, unaccepted: %d\n",
		submissions.calls,
		submissions.offered,
		submissions.accepted,
		submissions.unaccepted,
	)
	fmt.Printf(
		"acquired: %d, completed: %d, failed: %d, unattempted: %d, unresolved: %d\n",
		processing.acquired,
		processing.completed,
		processing.failed,
		processing.unattempted,
		processing.unresolved,
	)
	fmt.Printf(
		"delivery valid: %t, unacquired: %d, drained: %t\n",
		report.deliveryValid,
		report.unacquired,
		report.drained,
	)
	// Output:
	// calls: 2, offered: 8, accepted: 8, unaccepted: 0
	// acquired: 8, completed: 8, failed: 0, unattempted: 0, unresolved: 0
	// delivery valid: true, unacquired: 0, drained: true
}

type observedItem struct {
	payload int
	sampled bool
	// createdAt is set only for a sampled item. A producer that pushes the item again keeps it.
	createdAt time.Time
}

// bucketBounds are the highest durations of the buckets. The last bucket has all longer ones.
var bucketBounds = [...]time.Duration{time.Microsecond, time.Millisecond, time.Second}

type durationHistogram struct {
	buckets [len(bucketBounds) + 1]int64
	sum     time.Duration
}

func (histogram *durationHistogram) record(elapsed time.Duration) {
	bucket := len(bucketBounds)
	for i, bound := range bucketBounds {
		if elapsed <= bound {
			bucket = i
			break
		}
	}
	histogram.buckets[bucket]++
	histogram.sum += elapsed
}

func (histogram durationHistogram) samples() int64 {
	var total int64
	for _, count := range histogram.buckets {
		total += count
	}
	return total
}

func (histogram *durationHistogram) merge(other durationHistogram) {
	for i, count := range other.buckets {
		histogram.buckets[i] += count
	}
	histogram.sum += other.sum
}

// recordSampledDelays uses one time for the whole batch, so a delay ends when the handler gets the
// batch and not when it starts with the item.
func (histogram *durationHistogram) recordSampledDelays(batch []observedItem, observed time.Time) {
	for _, item := range batch {
		if item.sampled {
			histogram.record(observed.Sub(item.createdAt))
		}
	}
}

// latencyByOutcome keeps the calls that succeeded apart from those that failed.
type latencyByOutcome [submissionOutcomeCount]durationHistogram

func (latency *latencyByOutcome) record(started, returned time.Time, err error) {
	latency[classifySubmission(err)].record(returned.Sub(started))
}

// Measuring how long items wait and how long a push takes. The example reads the clock for only
// some of the items, but it still counts all of them.
func Example_observabilitySampledTiming() {
	queue, err := workq.New[observedItem](4, workq.WithMaxReceiveBatch(2))
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()

	var consumerCounts [2]processingCounts
	var admissionDelays [2]durationHistogram
	var consumerErrors [2]error
	var totals [2]int
	var consumers sync.WaitGroup
	for worker := range consumerCounts {
		consumers.Go(func() {
			consumerErrors[worker] = queue.Consume(
				abortCtx,
				func(_ context.Context, batch []observedItem) error {
					observed := time.Now()
					admissionDelays[worker].recordSampledDelays(batch, observed)
					consumerCounts[worker].acquired += int64(len(batch))
					for _, item := range batch {
						totals[worker] += item.payload
					}
					consumerCounts[worker].completed += int64(len(batch))
					return nil
				},
			)
			if consumerErrors[worker] != nil {
				abort()
			}
		})
	}

	// Decide before measuring, so that slow items are as likely as fast ones. The fixed seed makes
	// the output of the example the same in every run. A probability of 1 measures all items.
	const sampleProbability = 0.5
	sampler := rand.New(rand.NewPCG(1, 2))

	var submissions submissionCounts
	var callLatency latencyByOutcome
	var producerErr error
	var batch [4]observedItem
	for first := 0; first < 8; first += len(batch) {
		for i := range batch {
			item := observedItem{payload: first + i, sampled: sampler.Float64() < sampleProbability}
			if item.sampled {
				item.createdAt = time.Now()
			}
			batch[i] = item
		}

		started := time.Now()
		accepted, err := queue.PushBatch(abortCtx, batch[:])
		returned := time.Now()
		submissions.recordBatch(len(batch), accepted, err)
		callLatency.record(started, returned, err)
		if err != nil {
			producerErr = err
			abort()
			break
		}
		// The queue has copied the items, so the next round can use the batch again.
	}

	queue.Close()
	consumers.Wait()

	var processing processingCounts
	var admissionDelay durationHistogram
	var producerCallLatency durationHistogram
	var total int
	for worker, counts := range consumerCounts {
		processing.merge(counts)
		admissionDelay.merge(admissionDelays[worker])
		total += totals[worker]
	}
	for _, histogram := range callLatency {
		producerCallLatency.merge(histogram)
	}

	lifecycleErr := errors.Join(producerErr, errors.Join(consumerErrors[:]...))
	if lifecycleErr != nil {
		fmt.Println("lifecycle failure:", lifecycleErr)
	}
	report := reconcileProgress(submissions, processing, lifecycleErr)

	fmt.Printf("item sampling probability: %.1f\n", sampleProbability)
	fmt.Printf(
		"offered: %d, accepted: %d, acquired: %d, completed: %d\n",
		submissions.offered, submissions.accepted, processing.acquired, processing.completed,
	)
	fmt.Println(
		"call outcomes (success, full, canceled, deadline, closed, close race, other):",
		submissions.outcomes,
	)
	fmt.Println("admission-to-observed-acquisition samples:", admissionDelay.samples())
	fmt.Println("producer call latency samples:", producerCallLatency.samples())
	fmt.Printf(
		"unacquired: %d, drained: %t, payload total: %d\n",
		report.unacquired, report.drained, total,
	)
	// After an abort, the delays of the items that no handler got would be missing.
	// Output:
	// item sampling probability: 0.5
	// offered: 8, accepted: 8, acquired: 8, completed: 8
	// call outcomes (success, full, canceled, deadline, closed, close race, other): [2 0 0 0 0 0 0]
	// admission-to-observed-acquisition samples: 4
	// producer call latency samples: 2
	// unacquired: 0, drained: true, payload total: 28
}

// liveWorkerMetrics belongs to one producer or consumer, which is the only one that writes it. The
// collector reads it at the same time, so all fields are atomic.
type liveWorkerMetrics struct {
	// accepted is for a producer, and the other fields are for a consumer.
	accepted atomic.Int64

	acquired           atomic.Int64
	completed          atomic.Int64
	failed             atomic.Int64
	unattempted        atomic.Int64
	failedHandlerCalls atomic.Int64
	activeHandlers     atomic.Int64
	// handlerHeldItems counts the whole batch until its handler returns, also the completed items.
	handlerHeldItems  atomic.Int64
	handlerLatency    [len(bucketBounds) + 1]atomic.Int64
	handlerLatencySum atomic.Int64
}

func (metrics *liveWorkerMetrics) processItems(
	ctx context.Context,
	batch []int,
	process func(context.Context, int) error,
) error {
	metrics.acquired.Add(int64(len(batch)))
	metrics.activeHandlers.Add(1)
	metrics.handlerHeldItems.Add(int64(len(batch)))
	defer metrics.activeHandlers.Add(-1)
	defer metrics.handlerHeldItems.Add(-int64(len(batch)))

	started := time.Now()
	counts, err := processObservedItems(ctx, batch, process)
	elapsed := time.Since(started)

	metrics.completed.Add(counts.completed)
	metrics.failed.Add(counts.failed)
	metrics.unattempted.Add(counts.unattempted)
	metrics.failedHandlerCalls.Add(counts.failedHandlerCalls)

	var histogram durationHistogram
	histogram.record(elapsed)
	metrics.handlerLatencySum.Add(int64(elapsed))
	for bucket, count := range histogram.buckets {
		if count != 0 {
			metrics.handlerLatency[bucket].Add(count)
		}
	}
	return err
}

type liveSnapshot struct {
	accepted         int64
	processing       processingCounts
	activeHandlers   int64
	handlerHeldItems int64
	handlerLatency   durationHistogram
}

// scrapeLiveMetrics adds up the metrics of all workers. While they work, the numbers in the
// snapshot can come from different moments and may not agree.
func scrapeLiveMetrics(workers []liveWorkerMetrics) liveSnapshot {
	var snapshot liveSnapshot
	for worker := range workers {
		metrics := &workers[worker]
		snapshot.accepted += metrics.accepted.Load()
		snapshot.processing.acquired += metrics.acquired.Load()
		snapshot.processing.completed += metrics.completed.Load()
		snapshot.processing.failed += metrics.failed.Load()
		snapshot.processing.unattempted += metrics.unattempted.Load()
		snapshot.processing.failedHandlerCalls += metrics.failedHandlerCalls.Load()
		snapshot.activeHandlers += metrics.activeHandlers.Load()
		snapshot.handlerHeldItems += metrics.handlerHeldItems.Load()
		snapshot.handlerLatency.sum += time.Duration(metrics.handlerLatencySum.Load())
		for bucket := range metrics.handlerLatency {
			snapshot.handlerLatency.buckets[bucket] += metrics.handlerLatency[bucket].Load()
		}
	}
	return snapshot
}

type completionsPerSecond float64

func completionRate(previous, current int64, elapsed time.Duration) completionsPerSecond {
	if elapsed <= 0 {
		return 0
	}
	return completionsPerSecond(float64(current-previous) / elapsed.Seconds())
}

// liveCollector is for the goroutine of run. Read its fields only after run has returned.
type liveCollector struct {
	latest liveSnapshot
	rate   completionsPerSecond
}

// run takes a snapshot in each interval, and a last one when workersDone is closed. It then closes
// finalCollected and returns once ctx ends. Close workersDone only after all workers have returned,
// so that the last snapshot is exact, also after an abort.
func (collector *liveCollector) run(
	ctx context.Context,
	workers []liveWorkerMetrics,
	interval time.Duration,
	workersDone <-chan struct{},
	finalCollected chan<- struct{},
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	previousTime := time.Now()
	collector.latest = scrapeLiveMetrics(workers)

	for {
		final := false
		select {
		case <-workersDone:
			final = true
		case <-ticker.C:
		}

		now := time.Now()
		snapshot := scrapeLiveMetrics(workers)
		collector.rate = completionRate(
			collector.latest.processing.completed,
			snapshot.processing.completed,
			now.Sub(previousTime),
		)
		collector.latest = snapshot
		previousTime = now
		// A real program exports the snapshot here.

		if final {
			close(finalCollected)
			<-ctx.Done()
			return
		}
	}
}

// Watching the progress while the work runs. A collector reads atomic metrics once a second, and
// once more after all workers have returned, so the last numbers are exact.
func Example_observabilityLive() {
	queue, err := workq.New[int](4, workq.WithMaxReceiveBatch(2))
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()
	collectorCtx, stopCollector := context.WithCancel(context.Background())
	defer stopCollector()

	// This function is the producer and uses the first element. The consumers use the others.
	var metrics [3]liveWorkerMetrics
	workersDone := make(chan struct{})
	finalCollected := make(chan struct{})
	var collector liveCollector
	var collectors sync.WaitGroup
	collectors.Go(func() {
		collector.run(collectorCtx, metrics[:], time.Second, workersDone, finalCollected)
	})

	var consumerErrors [2]error
	var consumers sync.WaitGroup
	for worker := range consumerErrors {
		consumers.Go(func() {
			consumerErrors[worker] = queue.Consume(abortCtx, func(ctx context.Context, batch []int) error {
				return metrics[worker+1].processItems(ctx, batch, func(context.Context, int) error {
					return nil
				})
			})
			if consumerErrors[worker] != nil {
				abort()
			}
		})
	}

	items := [8]int{0, 1, 2, 3, 4, 5, 6, 7}
	accepted, producerErr := queue.PushBatch(abortCtx, items[:])
	var submissions submissionCounts
	submissions.recordBatch(len(items), accepted, producerErr)
	metrics[0].accepted.Add(int64(accepted))
	if producerErr != nil {
		abort()
	}

	queue.Close()
	consumers.Wait()
	close(workersDone)
	<-finalCollected
	stopCollector()
	collectors.Wait()

	lifecycleErr := errors.Join(producerErr, errors.Join(consumerErrors[:]...))
	if lifecycleErr != nil {
		fmt.Println("lifecycle failure:", lifecycleErr)
	}

	final := collector.latest
	report := reconcileProgress(submissions, final.processing, lifecycleErr)

	fmt.Println("live scrapes: approximate across fields")
	fmt.Printf(
		"final accepted: %d, acquired: %d, completed: %d\n",
		final.accepted, final.processing.acquired, final.processing.completed,
	)
	fmt.Printf(
		"active handler calls: %d, handler_held_items: %d, drained: %t\n",
		final.activeHandlers, final.handlerHeldItems, report.drained,
	)
	// The rate and the latencies differ in every run, so they are not in the output.
	// Output:
	// live scrapes: approximate across fields
	// final accepted: 8, acquired: 8, completed: 8
	// active handler calls: 0, handler_held_items: 0, drained: true
}
