// Jobs sends a welcome email to each user that it is given, as jobs that survive a restart. It runs
// until an interrupt, so stop it with Ctrl+C. Sending only prints a line here.
//
//	go run ./examples/jobs -directory /path/on/local/disk/welcome-queue 42 43
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/jobs"
)

func main() {
	if err := run(context.Background(), os.Args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// WelcomeEmail is a job. Its fields are stored as JSON.
type WelcomeEmail struct {
	UserID int64 `json:"user_id"`
}

// Kind returns the name of the type in the store.
func (WelcomeEmail) Kind() string { return "welcome_email" }

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	directory := flags.String("directory", "", "absolute path of the queue directory")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	// A relative path would open another store if the program starts elsewhere.
	if !filepath.IsAbs(*directory) {
		return errors.New("use -directory with an absolute path")
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, a second one ends the program at once.
	context.AfterFunc(ctx, stop)

	logger := slog.New(slog.NewTextHandler(stderr, nil))
	queue, err := jobs.Open(ctx, *directory, jobs.Config{OnFailure: jobs.LogFailures(logger)})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, queue.Close()) }()

	jobs.Handle(queue, sendWelcome(stdout))
	for _, user := range flags.Args() {
		id, err := strconv.ParseInt(user, 10, 64)
		if err != nil {
			return fmt.Errorf("user ID: %w", err)
		}
		// With the key, a second start within 7 days does not greet the user again.
		options := jobs.Options{Key: "welcome-" + strconv.FormatInt(id, 10)}
		_, err = queue.SubmitWith(ctx, WelcomeEmail{UserID: id}, options)
		// After a conflict, an older version of this program has submitted the job with other fields.
		if err != nil && !errors.Is(err, durable.ErrConflict) {
			return err
		}
	}
	return queue.Run(ctx)
}

// sendWelcome can run again for the same job, such as after a crash, so it passes on the ID, by
// which a real mail service would recognize a repeat.
func sendWelcome(output io.Writer) func(context.Context, jobs.Job[WelcomeEmail]) error {
	return func(_ context.Context, job jobs.Job[WelcomeEmail]) error {
		_, err := fmt.Fprintf(output, "welcome, user %d (message %s)\n", job.Args.UserID, job.ID)
		return err
	}
}
