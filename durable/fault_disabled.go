//go:build !(durable_faulttest && (linux || darwin) && (amd64 || arm64) && cgo)

package durable

import "os"

func selectedFaultVFS(string) string { return "" }

func observeOwnedSync(*os.File, string) (func(error) error, error) {
	return unchangedSyncResult, nil
}

func unchangedSyncResult(err error) error { return err }
