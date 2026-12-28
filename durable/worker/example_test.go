package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/worker"
)

func ExampleRun() {
	if err := sendInvoices(context.Background()); err != nil {
		log.Fatal(err)
	}
	// Output:
	// sent invoice 1
	// record 2 is dead after attempt 1: the address is not valid
	// sent invoice 3
}

func sendInvoices(ctx context.Context) error {
	directory, err := os.MkdirTemp("", "invoices")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	queue, err := durable.Open(ctx, filepath.Join(directory, "queue"), durable.Config{})
	if err != nil {
		return err
	}

	for sequence := uint64(1); sequence <= 3; sequence++ {
		entry := durable.Entry{
			ID: durable.ID{Sequence: sequence}, Payload: fmt.Appendf(nil, "invoice %d", sequence),
		}
		if _, err := queue.SubmitBatch(ctx, []durable.Entry{entry}); err != nil {
			return errors.Join(err, queue.Close(ctx))
		}
	}

	// This makes Run return once the submitted records are done. To stop, a service cancels ctx
	// instead, because a record that waits for a retry can take days.
	queue.StopAdmission()

	err = worker.Run(ctx, queue, worker.Config{
		Workers: 1,
		Handler: func(_ context.Context, delivery durable.Delivery) error {
			if delivery.ID.Sequence == 2 {
				// Another attempt cannot help.
				return worker.Final(errors.New("the address is not valid"))
			}
			fmt.Printf("sent %s\n", delivery.Payload)
			return nil
		},
		Timeout:     time.Minute,
		StopTimeout: 10 * time.Second,
		OnFailure: func(_ context.Context, failure worker.Failure) {
			if failure.Result.Dead {
				fmt.Printf("record %d is dead after attempt %d: %v\n",
					failure.Delivery.ID.Sequence, failure.Delivery.Attempt, failure.Err)
			}
		},
	})
	for _, result := range worker.ResultErrors(err) {
		log.Printf("find out whether record %d is done: %v", result.ID.Sequence, result)
	}
	return errors.Join(err, queue.Close(ctx))
}
