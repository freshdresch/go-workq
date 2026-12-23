//go:build durable_faulttest && (amd64 || arm64) && cgo

package durable

import (
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-workq/durable/internal/sqlitefault"
)

func TestFaultNativeSyncFailure(t *testing.T) {
	if !inFaultChild(t) {
		return
	}
	root, controller := attachFault(t)
	started, err := startStore(t.Context(), root, testConfig(t))
	require.NoError(t, err)
	require.NoError(t, started.close())
	path := filepath.Join(root, "queue.sqlite3")
	for _, tc := range []struct{ role, path string }{
		{"main", path}, {"directory", root}, {"parent", filepath.Dir(root)},
	} {
		t.Run(tc.role, func(t *testing.T) {
			file := openUnsyncable(t, tc.path)
			t.Cleanup(func() { assert.NoError(t, file.Close()) })
			require.ErrorIs(t, syncOwnedDescriptor(file, tc.path), syscall.EBADF)
			events := controller.Events()
			last := events[len(events)-1]
			assert.Equal(t, "after", last.Phase)
			assert.Equal(t, tc.role, last.Role)
			assert.Equal(t, syscall.EBADF, last.Errno)
			assert.NotZero(t, last.Result)
			require.NoError(t, controller.Arm("owned-sync", tc.role, 1, "before", sqlitefault.SyncError))
			err := syncOwnedDescriptor(file, tc.path)
			assert.ErrorIs(t, err, sqlitefault.ErrInjected)
			assert.NotErrorIs(t, err, syscall.EBADF)
			events = controller.Events()
			last = events[len(events)-1]
			assert.Equal(t, "after", last.Phase)
			assert.Zero(t, last.Errno)
			assert.NotZero(t, last.Result)
			assert.NoError(t, controller.Err())
		})
	}
}
