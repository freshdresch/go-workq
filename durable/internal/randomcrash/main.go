//go:build unix

// Randomcrash runs random operations on a durable queue in child processes, kills them, and
// compares every record with a model of the queue's rules. The README next to it says more.
//
// Usage:
//
//	randomcrash [-seed number] [-for duration]
package main

import (
	"context"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

// roundTime is long enough for about 25 sessions on one store.
const roundTime = 14 * time.Second

func main() {
	if err := run(context.Background(), os.Args, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	seed := flags.Uint64("seed", 1, "chooses the rounds and sessions, but not their timing")
	length := flags.Duration("for", time.Minute, "how long to start new rounds")
	child := flags.String("child", "", "internal, the session that this process runs")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *child != "" {
		return runChild(*child)
	}

	// The jobs on GitHub upload the files of a failed test by this prefix.
	dir, err := os.MkdirTemp("", "durable-crash-random-")
	if err != nil {
		return err
	}
	logger := log.New(stdout, "", log.Ltime)
	logger.Printf("seed %d, files in %s", *seed, dir)
	covered := map[string]int{}
	judged, unjudged := 0, 0
	for number, start := uint64(1), time.Now(); time.Since(start) < *length; number++ {
		roundDir := filepath.Join(dir, fmt.Sprintf("round-%d", number))
		current, err := newRound(roundDir, rand.New(rand.NewPCG(*seed, number)))
		if err != nil {
			return errors.Join(err, os.RemoveAll(dir))
		}
		runErr := current.run(ctx)
		moved := current.clock.step()
		violations := current.failures
		if moved == 0 {
			violations = append(violations, current.model.violations...)
		}
		if len(violations) > 0 {
			logger.Printf("round %d: %s", number, current.summary())
			// The first violation often causes the later ones.
			for _, violation := range violations[:min(3, len(violations))] {
				logger.Print(violation)
			}
			return fmt.Errorf("violation in session %d, files kept in %s", current.sessions, roundDir)
		}
		if runErr != nil {
			err := fmt.Errorf("this program has a problem in round %d: %w", number, runErr)
			return errors.Join(err, os.RemoveAll(dir))
		}
		if current.overdue {
			return fmt.Errorf("interrupted while session %d had run for more than %v, files kept in %s",
				current.sessions, overdueAfter, roundDir)
		}
		if ctx.Err() != nil {
			logger.Printf("interrupted, no violation in %d complete rounds", judged)
			return os.RemoveAll(dir)
		}
		if err := os.RemoveAll(roundDir); err != nil {
			return err
		}
		if moved != 0 {
			logger.Printf("round %d: not judged, because the wall clock moved by %v", number, moved)
			unjudged++
			continue
		}

		logger.Printf("round %d: %s", number, current.summary())
		judged++
		for what, count := range current.covered {
			covered[what] += count
		}
	}

	if judged == 0 {
		err := fmt.Errorf("no round could be judged, because the wall clock moved in all %d", unjudged)
		return errors.Join(err, os.RemoveAll(dir))
	}
	logger.Printf("no violation in %d rounds, %d not judged, and this is what happened:%s",
		judged, unjudged, describeCovered(covered))
	return os.RemoveAll(dir)
}

// everyCovered has a line for each name that a round can count.
//
//go:embed covered.txt
var everyCovered string

// describeCovered also shows the names that the run did not count, and marks those that covered.txt
// lacks.
func describeCovered(covered map[string]int) string {
	var known, missing, unknown string
	for what := range strings.Lines(everyCovered) {
		what = strings.TrimSpace(what)
		if covered[what] > 0 {
			known += fmt.Sprintf("\n%8d %s", covered[what], what)
		} else {
			missing += "\n       0 " + what
		}
		delete(covered, what)
	}
	for _, what := range slices.Sorted(maps.Keys(covered)) {
		unknown += fmt.Sprintf("\n%8d %s (add it to covered.txt)", covered[what], what)
	}
	return known + missing + unknown
}
