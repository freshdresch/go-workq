//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// oldLogs is how many sessions before a violation stay in the directory.
const oldLogs = 6

// launch runs one session in a child process and returns its log. A negative killAfter never kills.
func (r *round) launch(
	ctx context.Context,
	session *Session,
	killAfter time.Duration,
) (events []Event, killed bool, err error) {
	name := filepath.Join(r.dir, fmt.Sprintf("%03d", r.sessions))
	session.Log = name + ".log"
	raw, err := json.MarshalIndent(session, "", " ")
	if err == nil {
		err = os.WriteFile(name+".json", raw, 0600)
	}
	if err != nil {
		return nil, false, fmt.Errorf("write a session: %w", err)
	}

	var output bytes.Buffer
	child := exec.Command(r.executable, "-child", name+".json")
	child.Stdout, child.Stderr = &output, &output
	// Ctrl-C then reaches only the parent.
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	_, err = child.StdinPipe() // The child ends when this pipe closes, also if this process dies.
	if err == nil {
		err = child.Start()
	}
	if err != nil {
		return nil, false, fmt.Errorf("start a child: %w", err)
	}
	start := time.Now()
	if session.Offline == "" && r.rng.IntN(6) == 0 {
		r.rival(session, child.Process)
	}

	killed, err = await(ctx, child, killAfter)
	text := output.String()
	broken := strings.Contains(text, "DATA RACE") || strings.Contains(text, "panic:")
	var exit *exec.ExitError
	switch {
	case broken:
		r.fail("the child failed, with the error %v:\n%s", err, text[:min(len(text), 6000)])
	case ctx.Err() != nil:
		r.overdue = time.Since(start) > overdueAfter
	case errors.Is(err, errHangs):
		r.fail("the session did not end:\n%s", text)
	case errors.As(err, &exit) && exit.ExitCode() == 1: // The queue itself ends no process.
		return nil, false, fmt.Errorf("session %d: %s", r.sessions, text)
	case err != nil:
		r.fail("the child failed, with the error %v:\n%s", err, text[:min(len(text), 6000)])
	}
	if err := r.removeOldLogs(); err != nil {
		return nil, false, fmt.Errorf("remove an old log: %w", err)
	}
	events, err = readLog(session.Log)
	if err != nil {
		return nil, false, fmt.Errorf("read a log: %w", err)
	}
	return events, killed, nil
}

// overdueAfter is far beyond the time of any session.
const overdueAfter = time.Minute

var errHangs = errors.New("the child did not end")

func await(ctx context.Context, child *exec.Cmd, killAfter time.Duration) (killed bool, err error) {
	limit := 3 * time.Minute
	if killAfter >= 0 {
		limit = killAfter
	}
	done := make(chan struct{})
	go func() {
		err = child.Wait()
		close(done)
	}()
	select {
	case <-done:
		return false, err
	case <-ctx.Done():
	case <-time.After(limit):
	}

	// A signal fails only if the child has just ended, and Wait then returns, too.
	if killAfter < 0 && ctx.Err() == nil {
		_ = child.Process.Signal(syscall.SIGQUIT) // The Go runtime then prints all goroutines.
		<-done
		return false, errHangs
	}
	_ = child.Process.Kill()
	<-done
	return true, nil
}

// rival opens the store from this process while the child uses it. The queue must refuse that, also
// if the child stands still. If the child has not opened the store yet, this process can win.
func (r *round) rival(session *Session, child *os.Process) {
	r.saw("sessions with a second process")
	wait := time.Duration(r.rng.IntN(200)) * time.Millisecond
	time.Sleep(wait)
	if r.rng.IntN(2) == 0 {
		// The child can have ended already.
		_ = child.Signal(syscall.SIGSTOP)
		defer func() { _ = child.Signal(syscall.SIGCONT) }()
	}
	_, err := durable.Inspect(context.Background(), session.Dir, nil)
	time.Sleep(wait / 2)

	switch {
	case err == nil:
		r.rivalWon = true
	case errors.Is(err, durable.ErrInUse), errors.Is(err, os.ErrNotExist):
	case strings.Contains(err.Error(), "is missing"),
		strings.Contains(err.Error(), "is not finished"): // The first Open is still to come.
	default:
		r.model.fail("a second process got %v", err)
	}
}

func (r *round) removeOldLogs() error {
	if r.sessions <= oldLogs || r.failed() {
		return nil
	}
	old := filepath.Join(r.dir, fmt.Sprintf("%03d", r.sessions-oldLogs))
	for _, path := range []string{old + ".log", old + ".json"} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
