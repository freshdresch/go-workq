// Package localpath checks the local database paths that an example command receives.
package localpath

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ResolveSeparate returns both paths without symlinks, or an error if they are equal or one is
// inside the other.
func ResolveSeparate(directory, destination string) (string, string, error) {
	queuePath, err := resolve(directory)
	if err != nil {
		return "", "", err
	}
	destinationPath, err := resolve(destination)
	if err != nil {
		return "", "", err
	}

	for _, pair := range [][2]string{{queuePath, destinationPath}, {destinationPath, queuePath}} {
		inside, err := contains(pair[0], pair[1])
		if err != nil {
			return "", "", err
		}
		if inside {
			return "", "", errors.New("queue and destination paths must be separate, not equal or nested")
		}
	}
	return queuePath, destinationPath, nil
}

func contains(outer, inner string) (bool, error) {
	relative, err := filepath.Rel(outer, inner)
	if err != nil {
		return false, err
	}
	if relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
		return true, nil
	}

	outerInfo, err := os.Stat(outer)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	// On a case-insensitive volume, different strings can name the same directory.
	for path := inner; ; path = filepath.Dir(path) {
		info, err := os.Stat(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		if err == nil && os.SameFile(outerInfo, info) {
			return true, nil
		}
		if path == filepath.Dir(path) {
			return false, nil
		}
	}
}

func resolve(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return "", fmt.Errorf("path requires an existing private parent directory: %w", err)
	}
	return filepath.Join(parent, filepath.Base(absolute)), nil
}
