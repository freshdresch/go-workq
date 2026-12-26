package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable/jobs"
)

type WelcomeEmail struct {
	UserID int64 `json:"user_id"`
}

func (WelcomeEmail) Kind() string { return "welcome_email" }

func Example() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	// A service instead runs until a signal cancels ctx.
	ctx, cancel := context.WithCancel(context.Background())
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
	})
	if err != nil {
		panic(err)
	}
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
		// A real effect passes job.ID.String() to its destination as an idempotency key.
		fmt.Println("welcome, user", job.Args.UserID)
		cancel()
		return nil
	})
	submission, err := queue.Submit(ctx, WelcomeEmail{UserID: 42})
	fmt.Println(submission.Decision, err)
	fmt.Println(queue.Run(ctx), queue.Close())
	// Output:
	// applied <nil>
	// welcome, user 42
	// <nil> <nil>
}

// serve runs the jobs and the HTTP server until ctx ends, and then stops them in the right order.
func serve(
	ctx context.Context,
	queue *jobs.Queue,
	server *http.Server,
	listener net.Listener,
) error {
	ctx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	var runErr, serveErr error
	running.Go(func() {
		defer stop()
		// After an early stop, Run would only report that the queue is closed.
		if ctx.Err() == nil {
			runErr = queue.Run(context.WithoutCancel(ctx))
		}
	})
	running.Go(func() {
		defer stop()
		serveErr = server.Serve(listener)
	})

	<-ctx.Done()
	closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(closing)
	closeErr := queue.Close()
	running.Wait()
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(runErr, serveErr, shutdownErr, closeErr)
}

// A request that is still running when the signal comes can submit a job and wait for it.
func Example_server() {
	directory, err := os.MkdirTemp("", "jobs-example-")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	// A service uses signal.NotifyContext.
	ctx, stop := context.WithCancel(context.Background())
	queue, err := jobs.Open(ctx, filepath.Join(directory, "queue"), jobs.Config{
		OnFailure: jobs.LogFailures(slog.Default()),
	})
	if err != nil {
		panic(err)
	}
	welcomed := make(chan int64, 1)
	jobs.Handle(queue, func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
		welcomed <- job.Args.UserID
		return nil
	})

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stop()
		if _, err := queue.Submit(r.Context(), WelcomeEmail{UserID: 42}); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		select {
		case user := <-welcomed:
			_, _ = fmt.Fprintln(w, "welcomed user", user)
		case <-time.After(5 * time.Second):
			http.Error(w, "the job did not run", http.StatusGatewayTimeout)
		}
	})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	server := &http.Server{Handler: handler, ReadTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- serve(ctx, queue, server, listener) }()

	response, err := http.Get("http://" + listener.Addr().String())
	if err != nil {
		panic(err)
	}
	body, err := io.ReadAll(response.Body)
	fmt.Print(string(body))
	fmt.Println(err, response.Body.Close(), <-served)
	// Output:
	// welcomed user 42
	// <nil> <nil> <nil>
}
