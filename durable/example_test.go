package durable_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"github.com/freshdresch/go-workq/durable"
)

func ExampleQueue() {
	if err := submitAndAcknowledge(); err != nil {
		fmt.Println(err)
	}
	// Output:
	// applied
	// acknowledged
}

func submitAndAcknowledge() (err error) {
	directory, err := os.MkdirTemp("", "durable-example-")
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, os.RemoveAll(directory))
	}()
	policy := durable.Policy{
		MaxPayload: 16 << 10, MaxCodec: 64,
		MaxPendingItems: 4096, MaxPendingPayload: 16 << 20,
		MaxReceipts: 16384, MaxProducers: 256, DatabaseLimit: 1 << 30,
	}
	ctx := context.Background()
	queue, err := durable.Open(ctx, directory, durable.Config{Policy: policy})
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, queue.Close(ctx))
	}()
	entry := durable.Entry{
		ID:    durable.ID{Producer: durable.ProducerID("source"), Sequence: 42},
		Codec: "text", Payload: []byte("hello"),
	}
	submitted, err := queue.SubmitBatch(ctx, []durable.Entry{entry})
	if err != nil {
		// Unknown requires reconciliation with the same ID, never a newly generated ID.
		return fmt.Errorf("submit (%s): %w", submitted.Decision, err)
	}
	fmt.Println(submitted.Decision)
	deliveries, err := queue.Receive(ctx, 1)
	if err != nil {
		return err
	}
	// This read-only validation is the example's entire effect. Real destinations need
	// stable-ID idempotency or transactional participation before success can be acknowledged.
	if string(deliveries[0].Payload) != "hello" {
		return fmt.Errorf("unexpected payload")
	}
	result, err := queue.AckBatch(ctx, []durable.Token{deliveries[0].Token})
	if err != nil {
		return fmt.Errorf("ack (%s): %w", result.Decision, err)
	}
	statuses, err := queue.Lookup(ctx, []durable.ID{entry.ID})
	if err != nil {
		return err
	}
	fmt.Println(statuses[0].Kind)
	return nil
}

// eventID returns the ID of an event whose source names it with a string, such as a UUID.
func eventID(name string) durable.ID {
	hash := sha256.Sum256([]byte(name))
	return durable.ID{
		Producer: durable.ProducerID("events"), Sequence: binary.BigEndian.Uint64(hash[:8]),
	}
}

func ExampleProducerID_stringIDs() {
	if err := submitEventTwice(); err != nil {
		fmt.Println(err)
	}
	// Output:
	// applied, repeats: 0
	// applied, repeats: 1
}

func submitEventTwice() (err error) {
	directory, err := os.MkdirTemp("", "durable-events-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(directory)) }()
	ctx := context.Background()
	queue, err := durable.Open(ctx, directory, durable.Config{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close(ctx)) }()

	name := "device-7/0b9fd6a2-8f0e-4c53-9d0a-5c1d3f1f8f55"
	// The payload has the whole name, so another event with the same hash is a conflict.
	entry := durable.Entry{ID: eventID(name), Payload: []byte(name + "\n" + "door opened")}
	for range 2 {
		result, err := queue.SubmitBatch(ctx, []durable.Entry{entry})
		if err != nil {
			return err
		}
		fmt.Printf("%s, repeats: %d\n", result.Decision, len(result.Existing))
	}
	return nil
}

func ExampleResize() {
	if err := resizeAndReopen(); err != nil {
		fmt.Println(err)
	}
	// Output: 10000
}

func resizeAndReopen() (err error) {
	directory, err := os.MkdirTemp("", "durable-resize-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(directory)) }()
	ctx := context.Background()
	policy := durable.Policy{
		MaxPayload: 16 << 10, MaxCodec: 64,
		MaxPendingItems: 4096, MaxPendingPayload: 16 << 20,
		MaxReceipts: 16384, MaxProducers: 256, DatabaseLimit: 1 << 30,
	}
	queue, err := durable.Open(ctx, directory, durable.Config{Policy: policy})
	if err != nil {
		return err
	}
	// Real applications stop and join their workers before closing and resizing.
	if err := queue.Close(ctx); err != nil {
		return err
	}
	inspection, err := durable.Inspect(ctx, directory, nil)
	if err != nil {
		return err
	}
	next := inspection.Store.Policy
	next.MaxPendingItems = 10000
	next.MaxPendingPayload = 64 << 20
	next.MaxReceipts = 20000
	next.MaxProducers = 512
	next.MaxPayload = 64 << 10
	next.MaxCodec = 256
	next.DatabaseLimit = 2 << 30
	request := durable.ResizeRequest{
		UUID: inspection.Store.UUID, Expected: inspection.Store.Policy, Next: next,
	}
	result, resizeErr := durable.Resize(ctx, directory, request)
	if result.Decision == durable.Unknown {
		// Keep the store quiescent. An Inspect error is never evidence of absence.
		observed, err := durable.Inspect(ctx, directory, nil)
		if err != nil {
			return errors.Join(resizeErr, err)
		}
		if observed.Store.UUID != request.UUID {
			return errors.Join(resizeErr, durable.ErrConfigMismatch)
		}
		switch observed.Store.Policy {
		case request.Next:
			// Inspect established the desired policy after synchronization.
			resizeErr = nil
		case request.Expected:
			// The identical request is safe to retry. This example retries only once.
			result, resizeErr = durable.Resize(ctx, directory, request)
			if result.Decision != durable.Applied {
				return fmt.Errorf("resize retry (%s): %w", result.Decision, resizeErr)
			}
		default:
			return errors.Join(resizeErr, durable.ErrConfigMismatch)
		}
	}
	if resizeErr != nil {
		return resizeErr
	}
	queue, err = durable.Open(ctx, directory, durable.Config{Policy: next})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close(ctx)) }()
	fmt.Println(queue.Snapshot().Store.Policy.MaxPendingItems)
	return nil
}
