package durable

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openUnsyncable uses O_PATH, which permits identity checks but makes fsync fail with EBADF.
func openUnsyncable(t *testing.T, path string) *os.File {
	t.Helper()
	const openPath = 0x200000
	descriptor, err := syscall.Open(path, openPath|syscall.O_CLOEXEC, 0)
	require.NoError(t, err)
	return os.NewFile(uintptr(descriptor), path)
}

func TestInspectSyncFailure(t *testing.T) {
	t.Parallel()
	directory := offlineFixture(t, testConfig(t))
	observer := offlineTestObserver{observe: func(stage string, opened *validatedStore) error {
		if stage != "before-barrier" {
			return nil
		}
		require.NoError(t, opened.main.Close())
		path := filepath.Join(directory, "queue.sqlite3")
		opened.main = openUnsyncable(t, path)
		require.NoError(t, verifyOwnedDescriptor(opened.main, path))
		return nil
	}}
	inspection, err := inspectObserved(t.Context(), directory, nil, observer)
	assert.ErrorIs(t, err, syscall.EBADF)
	assert.Equal(t, Inspection{}, inspection)
}

func TestInspectSyncFailureAndCancellation(t *testing.T) {
	for _, target := range []string{"main", "directory", "parent"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			directory := offlineFixture(t, testConfig(t))
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("inspection canceled during closure")
			observer := offlineTestObserver{observe: func(stage string, opened *validatedStore) error {
				if stage == "before-close" {
					cancel(cause)
				}
				if stage != "before-barrier" {
					return nil
				}
				file := &opened.main
				path := filepath.Join(directory, "queue.sqlite3")
				switch target {
				case "directory":
					file = &opened.owner.directory
					path = directory
				case "parent":
					file = &opened.owner.parent
					path = filepath.Dir(directory)
				}
				require.NoError(t, (*file).Close())
				*file = openUnsyncable(t, path)
				require.NoError(t, verifyOwnedDescriptor(*file, path))
				return nil
			}}
			inspection, err := inspectObserved(ctx, directory, nil, observer)
			assert.Equal(t, Inspection{}, inspection)
			assert.ErrorIs(t, err, syscall.EBADF)
			assert.ErrorIs(t, err, context.Canceled)
			assert.ErrorIs(t, err, cause)
			assert.ErrorIs(t, err, ErrStorage)
		})
	}
}
