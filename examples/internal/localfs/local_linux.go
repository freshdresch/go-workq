// Package localfs tells tests whether a directory is on a supported local filesystem.
package localfs

import "syscall"

const ext4Magic = 0xef53

// Supported reports whether directory is on ext4.
func Supported(directory string) (bool, error) {
	var filesystem syscall.Statfs_t
	if err := syscall.Statfs(directory, &filesystem); err != nil {
		return false, err
	}
	return filesystem.Type == ext4Magic, nil
}
