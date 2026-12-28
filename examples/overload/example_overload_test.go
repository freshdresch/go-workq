package overload_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/freshdresch/go-workq/workq"
)

// A producer that does not wait for a full queue. It pushes what fits and keeps the rest, which it
// can reject, such as with an error for its client.
func Example_overloadReject() {
	queue, err := workq.New[int](2)
	if err != nil {
		fmt.Println(err)
		return
	}

	items := []int{1, 2, 3}
	count, pushErr := queue.TryPushBatch(items)
	accepted := items[:count]
	rejected := items[count:]
	queue.Close()
	if pushErr != nil && !errors.Is(pushErr, workq.ErrFull) {
		fmt.Println("accepted:", accepted, "rejected:", rejected, "failure:", pushErr)
		return
	}

	var completed []int
	err = queue.Consume(context.Background(), func(_ context.Context, batch []int) error {
		completed = append(completed, batch...)
		return nil
	})
	if err != nil {
		fmt.Println("consume:", err)
		return
	}

	fmt.Println("accepted:", accepted)
	fmt.Println("rejected:", rejected)
	fmt.Println("completed:", completed)
	// Output:
	// accepted: [1 2]
	// rejected: [3]
	// completed: [1 2]
}

// A producer that waits for room only for a limited time. The timeout ends its push, but not the
// work that the queue has already accepted.
func Example_overloadWaitBudget() {
	queue, err := workq.New[int](2)
	if err != nil {
		fmt.Println(err)
		return
	}
	abortCtx, abort := context.WithCancel(context.Background())
	defer abort()

	accepted := []int{1, 2}
	if count, err := queue.TryPushBatch(accepted); err != nil {
		queue.Close()
		fmt.Println("accepted:", accepted[:count], "unaccepted:", accepted[count:], "failure:", err)
		return
	}

	// The queue stays full here, so that the timeout always ends the push. In a real program, the
	// consumers run during a push.
	submitCtx, cancelSubmit := context.WithTimeout(abortCtx, time.Millisecond)
	defer cancelSubmit()
	lateItem := 3
	pushErr := queue.Push(submitCtx, lateItem)
	queue.Close()
	if !errors.Is(pushErr, context.DeadlineExceeded) {
		fmt.Println("unexpected submission outcome:", pushErr)
		return
	}

	// The consumer uses abortCtx, because submitCtx has ended.
	var completed []int
	err = queue.Consume(abortCtx, func(_ context.Context, batch []int) error {
		completed = append(completed, batch...)
		return nil
	})
	if err != nil {
		fmt.Println("consume:", err)
		return
	}

	fmt.Println("accepted:", accepted)
	fmt.Println("unaccepted:", []int{lateItem})
	fmt.Println("submission:", pushErr)
	fmt.Println("work context:", abortCtx.Err())
	fmt.Println("completed:", completed)
	// Output:
	// accepted: [1 2]
	// unaccepted: [3]
	// submission: context deadline exceeded
	// work context: <nil>
	// completed: [1 2]
}
