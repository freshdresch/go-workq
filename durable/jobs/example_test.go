package jobs_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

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
