package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/workq"
)

// A shutdown while a producer waits for room in the full queue. Nothing accepted is lost, because
// the sources stop first, the queue closes once the producers have returned, and the consumers then
// empty it.
func Example_gracefulShutdown() {
	queue, err := workq.New[int](2, workq.WithMaxPushBatch(1), workq.WithMaxReceiveBatch(1))
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()
	// An abort also stops the sources, but stopping the sources does not abort the work.
	sourceCtx, stopSources := context.WithCancel(abortCtx)
	defer stopSources()
	supervisor := &runSupervisor{abort: abort}

	// These channels only make the shutdown begin while the producer waits. A real program has none.
	handlingFirst := make(chan struct{})
	pushingRest := make(chan struct{})
	releaseHandler := make(chan struct{})

	var completed []int
	handler := func(_ context.Context, batch []int) error {
		if batch[0] == 1 {
			close(handlingFirst)
			<-releaseHandler
		}
		completed = append(completed, batch...)
		return nil
	}
	var consumers sync.WaitGroup
	consumers.Go(func() {
		supervisor.consumeOrAbort(abortCtx, queue, "consumer", handler)
	})

	var producers sync.WaitGroup
	producers.Go(func() {
		err := queue.Push(abortCtx, 1)
		if failure := ignoreAbort(abortCtx, err); failure != nil {
			supervisor.failAndAbort("producer", failure)
			return
		}
		<-handlingFirst

		close(pushingRest)
		_, err = queue.PushBatch(abortCtx, []int{2, 3, 4})
		if failure := ignoreAbort(abortCtx, err); failure != nil {
			supervisor.failAndAbort("producer", failure)
			return
		}
		<-sourceCtx.Done()
	})
	<-pushingRest

	graceCtx, cancelGrace := context.WithTimeout(context.Background(), time.Minute)
	defer cancelGrace()
	stopSources()
	close(releaseHandler)
	drainQueue(graceCtx, queue, &producers, &consumers, supervisor)

	slices.Sort(completed)
	fmt.Println("completed:", completed)
	fmt.Println("shutdown:", supervisor.err())
	// Output:
	// completed: [1 2 3 4]
	// shutdown: <nil>
}

type batchProgress struct {
	completed   []int
	failed      []int
	unattempted []int
}

// processBatch stops at the first failure. It copies the rest of the batch, because the next batch
// reuses the slice.
func processBatch(
	ctx context.Context,
	batch []int,
	process func(context.Context, int) error,
) (batchProgress, error) {
	var progress batchProgress
	for i, item := range batch {
		if err := ctx.Err(); err != nil {
			progress.unattempted = slices.Clone(batch[i:])
			return progress, abortedError{reason: err}
		}
		if err := process(ctx, item); err != nil {
			progress.failed = []int{item}
			progress.unattempted = slices.Clone(batch[i+1:])
			return progress, err
		}
		progress.completed = append(progress.completed, item)
	}
	return progress, nil
}

// A handler that fails in the middle of a batch. The application knows which items are done, and
// the failure also ends the idle consumer and the producer.
func Example_handlerFailure() {
	queue, err := workq.New[int](4, workq.WithMaxReceiveBatch(3))
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()
	sourceCtx, stopSources := context.WithCancel(abortCtx)
	defer stopSources()
	supervisor := &runSupervisor{abort: abort}

	items := []int{1, 2, 3}
	if count, err := queue.PushBatch(abortCtx, items); err != nil {
		fmt.Println("accepted:", items[:count], "unaccepted:", items[count:], "failure:", err)
		return
	}

	errItem := errors.New("item 2 failed")
	process := func(_ context.Context, item int) error {
		if item == 2 {
			return errItem
		}
		return nil
	}

	// These channels only make the other consumer start before the failure.
	handling := make(chan struct{})
	releaseHandler := make(chan struct{})
	var progress batchProgress
	failingHandler := func(ctx context.Context, batch []int) error {
		close(handling)
		<-releaseHandler
		var err error
		progress, err = processBatch(ctx, batch, process)
		return err
	}
	idleHandler := func(context.Context, []int) error { return nil }

	var consumers sync.WaitGroup
	consumers.Go(func() {
		supervisor.consumeOrAbort(abortCtx, queue, "handler", failingHandler)
	})
	<-handling
	consumers.Go(func() {
		supervisor.consumeOrAbort(abortCtx, queue, "idle consumer", idleHandler)
	})
	var producers sync.WaitGroup
	producers.Go(func() { <-sourceCtx.Done() })

	close(releaseHandler)
	drainQueue(context.Background(), queue, &producers, &consumers, supervisor)

	fmt.Println("completed:", progress.completed)
	fmt.Println("failed:", progress.failed)
	fmt.Println("unattempted:", progress.unattempted)
	fmt.Println("handler failure:", errors.Is(supervisor.err(), errItem))
	// Output:
	// completed: [1]
	// failed: [2]
	// unattempted: [3]
	// handler failure: true
}

// A push of a batch that ends after some of its items. The count says how many the queue accepted,
// so the retry pushes only the others, and no item runs twice.
func Example_partialPushBatch() {
	queue, err := workq.New[int](2, workq.WithMaxPushBatch(1))
	if err != nil {
		fmt.Println(err)
		return
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	items := []int{1, 2, 3}
	firstCount, firstErr := queue.PushBatch(canceledCtx, items)
	unaccepted := items[firstCount:]

	var completed []int
	var consumeErr error
	var consumers sync.WaitGroup
	consumers.Go(func() {
		consumeErr = queue.Consume(context.Background(), func(_ context.Context, batch []int) error {
			completed = append(completed, batch...)
			return nil
		})
	})

	retryCount, retryErr := queue.PushBatch(context.Background(), unaccepted)
	queue.Close()
	consumers.Wait()
	if err := errors.Join(retryErr, consumeErr); err != nil {
		fmt.Println("unaccepted:", unaccepted[retryCount:], "failure:", err)
		return
	}

	fmt.Printf("accepted: %d, canceled: %t\n", firstCount, errors.Is(firstErr, context.Canceled))
	slices.Sort(completed)
	fmt.Println("completed:", completed)
	// Output:
	// accepted: 1, canceled: true
	// completed: [1 2 3]
}
