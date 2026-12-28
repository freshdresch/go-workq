package localpath

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolveSeparate(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	queuePath := filepath.Join(root, "queue")
	require.NoError(t, os.Mkdir(queuePath, 0700))
	alias := filepath.Join(root, "alias")
	require.NoError(t, os.Symlink(queuePath, alias))
	for _, destination := range []string{
		root,
		queuePath,
		filepath.Join(queuePath, "db"),
		filepath.Join(alias, "db"),
		filepath.Join(root, "QUEUE", "db"),
	} {
		_, _, err := ResolveSeparate(queuePath, destination)
		assert.Error(t, err, destination)
	}
	_, _, err := ResolveSeparate(queuePath, filepath.Join(root, "queue-other"))
	assert.NoError(t, err)
}
