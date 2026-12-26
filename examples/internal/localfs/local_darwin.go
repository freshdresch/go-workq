// Package localfs tells tests whether a directory is on a supported local filesystem.
package localfs

import "syscall"

// Supported reports whether directory is on APFS.
func Supported(directory string) (bool, error) {
	var filesystem syscall.Statfs_t
	if err := syscall.Statfs(directory, &filesystem); err != nil {
		return false, err
	}
	return filesystem.Fstypename == [16]int8{'a', 'p', 'f', 's'}, nil
}
