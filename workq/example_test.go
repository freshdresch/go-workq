package workq_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/freshdresch/go-workq/workq"
)

func ExampleQueue() {
	queue, err := workq.New[int](2)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer queue.Close()

	// The entire finite input fits, so this producer finishes before receiving starts.
	accepted, err := queue.PushBatch(context.Background(), []int{1, 2})
	if err != nil {
		fmt.Println("accepted:", accepted, "push error:", err)
		return
	}
	queue.Close()

	dst := make([]int, 2)
	count, err := queue.Receive(context.Background(), dst)
	if err != nil {
		fmt.Println("receive error:", err)
		return
	}
	fmt.Println("accepted:", accepted)
	fmt.Println("received:", dst[:count])
	// Output:
	// accepted: 2
	// received: [1 2]
}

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

func ExampleQueue_Receive_timedBatches() {
	queue, err := workq.New[int](8)
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := context.Background()
	if _, err := queue.PushBatch(ctx, []int{1, 2, 3, 4, 5}); err != nil {
		fmt.Println(err)
		return
	}

	batch := make([]int, 4)
	for {
		count, err := receiveBatch(ctx, queue, batch, 10*time.Millisecond)
		if errors.Is(err, workq.ErrClosed) {
			fmt.Println("closed and drained")
			return
		}
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(batch[:count])
		if count < len(batch) {
			queue.Close()
		}
	}
	// Output:
	// [1 2 3 4]
	// [5]
	// closed and drained
}
