package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
)

type backupRequest struct {
	target string
	// result needs room for one value.
	result chan error
}

// runWithBackups runs the jobs until ctx ends. For each request, it closes the queue, copies the
// store, and opens it again. Meanwhile, current holds nil.
func runWithBackups(
	ctx context.Context,
	directory string,
	open func(directory string) (*jobs.Queue, error),
	current *atomic.Pointer[jobs.Queue],
	requests <-chan backupRequest,
) error {
	for {
		queue, err := open(directory)
		if err != nil {
			return err
		}
		running, stop := context.WithCancel(ctx)
		stopped := make(chan error, 1)
		go func() { stopped <- queue.Run(running) }()
		current.Store(queue)

		var request backupRequest
		select {
		case request = <-requests:
		case err := <-stopped:
			stop()
			current.Store(nil)
			return errors.Join(err, queue.Close())
		}

		current.Store(nil)
		stop()
		// Run returns after the running jobs.
		err = errors.Join(<-stopped, queue.Close())
		if err == nil {
			err = copyStore(directory, request.target)
		}
		request.result <- err
	}
}

// copyStore copies a closed store. The target exists only once the copy is complete.
func copyStore(directory, target string) (err error) {
	partial := target + ".partial"
	if err := os.Mkdir(partial, 0o700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(partial))
		}
	}()

	names := []string{"queue.sqlite3"}
	_, err = os.Stat(filepath.Join(directory, "queue.sqlite3-wal"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err == nil {
		names = append(names, "queue.sqlite3-wal")
	}
	for _, name := range names {
		err := copyFile(filepath.Join(directory, name), filepath.Join(partial, name))
		if err != nil {
			return err
		}
	}

	if err := syncDirectory(partial); err != nil {
		return err
	}
	if err := os.Rename(partial, target); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(target))
}

func copyFile(from, to string) (err error) {
	source, err := os.Open(from)
	if err != nil {
		return err
	}
	defer func() { _ = source.Close() }()
	copied, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, copied.Close()) }()
	if _, err := io.Copy(copied, source); err != nil {
		return err
	}
	return copied.Sync()
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// A backup inside a running service. The backup has only the job that came before it.
func Example_backup() {
	parent, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(parent) }()
	welcomed := make(chan int64)
	// Each Open needs all kinds and schedules again, so register them here.
	open := func(directory string) (*jobs.Queue, error) {
		queue, err := jobs.Open(context.Background(), directory, jobs.Config{
			OnFailure: jobs.LogFailures(slog.Default()),
		})
		if err != nil {
			return nil, err
		}
		jobs.Handle(queue, func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
			welcomed <- job.Args.UserID
			return nil
		})
		return queue, nil
	}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var current atomic.Pointer[jobs.Queue]
	requests := make(chan backupRequest)
	ended := make(chan error, 1)
	go func() {
		ended <- runWithBackups(ctx, filepath.Join(parent, "queue"), open, &current, requests)
	}()
	welcome := func(user int64) {
		for current.Load() == nil { // An HTTP handler answers with the status 503 instead.
			time.Sleep(time.Millisecond)
		}
		options := jobs.Options{Key: fmt.Sprint(user)}
		_, err := current.Load().SubmitWith(ctx, WelcomeEmail{UserID: user}, options)
		if err != nil {
			panic(err)
		}
		fmt.Println("welcome, user", <-welcomed)
	}

	welcome(1)
	request := backupRequest{
		target: filepath.Join(parent, "backup"), result: make(chan error, 1),
	}
	requests <- request
	fmt.Println("backup:", <-request.result)
	welcome(2)
	stop()
	fmt.Println("stopped:", <-ended)

	restored, err := durable.Open(
		context.Background(), request.target, durable.Config{PauseRetention: true},
	)
	if err != nil {
		panic(err)
	}
	kind := WelcomeEmail{}.Kind()
	statuses, err := restored.Lookup(
		context.Background(), []durable.ID{jobs.KeyID(kind, "1"), jobs.KeyID(kind, "2")},
	)
	if err != nil {
		panic(err)
	}
	fmt.Println("in the backup:", statuses[0].Kind, statuses[1].Kind)
	if err := restored.Close(context.Background()); err != nil {
		panic(err)
	}
	// Output:
	// welcome, user 1
	// backup: <nil>
	// welcome, user 2
	// stopped: <nil>
	// in the backup: acknowledged absent
}
