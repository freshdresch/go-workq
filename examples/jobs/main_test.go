package main

import (
	"bufio"
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// greet runs the program until it has printed the given number of lines.
func greet(t *testing.T, directory string, lines int, users ...string) []string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, writer := io.Pipe()
	finished := make(chan error, 1)
	args := append([]string{"jobs", "-directory", directory}, users...)
	go func() {
		err := run(ctx, args, writer, io.Discard)
		// This ends the scan if the program fails early.
		_ = writer.Close()
		finished <- err
	}()
	var greetings []string
	scanner := bufio.NewScanner(reader)
	for len(greetings) < lines && scanner.Scan() {
		greetings = append(greetings, scanner.Text())
	}
	cancel()
	require.NoError(t, <-finished)
	return greetings
}

func TestUsersAreGreetedOnce(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "queue")
	first := greet(t, directory, 2, "42", "43")
	require.Len(t, first, 2)
	assert.Contains(t, first[0]+first[1], "welcome, user 42 (message ")
	second := greet(t, directory, 1, "042", "43", "44")
	require.Len(t, second, 1)
	assert.Contains(t, second[0], "welcome, user 44 ")
}
