//go:build (linux || darwin) && (amd64 || arm64) && !android && !ios

package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const maxDirectoryBytes = 4095

func checkPathLength(path string) error {
	if len(path) <= maxDirectoryBytes {
		return nil
	}
	return fmt.Errorf(
		"directory path of %d bytes, above %d: %w", len(path), maxDirectoryBytes, ErrInvalidInput,
	)
}

// SQLite refuses a database path above 504 bytes, its MAX_PATHNAME less 8 for "-journal".
const maxCanonicalBytes = 504 - len("/"+databaseName)

func longDirectoryError(path string) error {
	return fmt.Errorf(
		"queue directory resolves to %d bytes, above the limit of %d: %w",
		len(path), maxCanonicalBytes, ErrInvalidInput,
	)
}

type directoryOwner struct {
	path        string
	directory   *os.File
	root        *os.Root
	lock        *os.File
	parent      *os.File
	lockCreated bool
}

func acquireDirectory(path string) (*directoryOwner, error) {
	return acquireDirectoryObserved(path, nil)
}

func acquireDirectoryObserved(
	path string,
	observer startupObserver,
) (_ *directoryOwner, err error) {
	return acquireDirectoryMode(path, observer, true)
}

func acquireExistingDirectory(path string) (*directoryOwner, error) {
	return acquireDirectoryMode(path, nil, false)
}

func acquireDirectoryMode(
	path string,
	observer startupObserver,
	create bool,
) (_ *directoryOwner, err error) {
	defer func() {
		if errors.Is(err, syscall.ENAMETOOLONG) {
			err = errors.Join(ErrInvalidInput, err)
		}
	}()
	// Bound caller-controlled cleaning before filepath.Abs can allocate from its length.
	if err := checkPathLength(path); err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := checkPathLength(absolute); err != nil {
		return nil, err
	}
	parentPath, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return nil, err
	}
	if err := checkPathLength(parentPath); err != nil {
		return nil, err
	}
	canonical := filepath.Join(parentPath, filepath.Base(absolute))
	if err := checkPathLength(canonical); err != nil {
		return nil, err
	}
	if create {
		if err := ensureDirectory(canonical); err != nil {
			return nil, err
		}
	}
	canonical, err = filepath.EvalSymlinks(canonical)
	if err != nil {
		return nil, err
	}
	if len(canonical) > maxCanonicalBytes {
		return nil, longDirectoryError(canonical)
	}
	if observer != nil {
		observer.Observe(startupDirectoryReady)
	}
	owner := &directoryOwner{path: canonical}
	defer func() {
		if err != nil {
			err = errors.Join(err, owner.close())
		}
	}()
	owner.directory, err = openOwnedFile(canonical, syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	owner.root, err = os.OpenRoot(canonical)
	if err != nil {
		return nil, err
	}
	if err = owner.verifyRoot(); err != nil {
		return nil, err
	}
	owner.parent, err = openOwnedFile(filepath.Dir(canonical), syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	lockFlags := syscall.O_RDWR
	if create {
		lockFlags |= syscall.O_CREAT | syscall.O_EXCL
	}
	owner.lock, err = openOwnedFile(filepath.Join(canonical, "LOCK"), lockFlags, 0600)
	if create && err == nil {
		owner.lockCreated = true
	}
	if create && errors.Is(err, syscall.EEXIST) {
		owner.lock, err = openOwnedFile(filepath.Join(canonical, "LOCK"), syscall.O_RDWR, 0)
		if errors.Is(err, syscall.ENOENT) {
			return nil, inUse(canonical) // An Open that was refused has just removed this LOCK.
		}
	}
	if !create && errors.Is(err, syscall.ENOENT) {
		return nil, errors.Join(corrupt("the file LOCK is missing"), err)
	}
	if err != nil {
		return nil, err
	}
	if err = owner.lockExclusive(); err != nil {
		return nil, err
	}
	return owner, nil
}

// lockExclusive returns [ErrInUse] if another owner holds LOCK, or removed it after it was opened.
func (o *directoryOwner) lockExclusive() error {
	err := syscall.Flock(int(o.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return inUse(o.path)
	}
	if err != nil {
		return &os.PathError{Op: "lock", Path: o.lock.Name(), Err: err}
	}
	if err := verifyOwnedDescriptor(o.directory, o.path); err != nil {
		return err
	}
	if verifyOwnedDescriptor(o.lock, filepath.Join(o.path, "LOCK")) != nil {
		return inUse(o.path)
	}
	return nil
}

func inUse(directory string) error {
	return fmt.Errorf("queue directory %q: %w", directory, ErrInUse)
}

func ensureDirectory(path string) error {
	// An existing path can be a long symlink to a short directory, so the caller checks its target.
	if _, err := os.Lstat(path); err == nil {
		return nil
	}
	if len(path) > maxCanonicalBytes {
		return longDirectoryError(path)
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

func openOwnedFile(path string, flags int, mode uint32) (*os.File, error) {
	descriptor, err := syscall.Open(path, flags|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(descriptor), path), nil
}

func verifyOwnedDescriptor(file *os.File, path string) error {
	actual, err := file.Stat()
	if err != nil {
		return err
	}
	expected, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(actual, expected) {
		return fmt.Errorf("identity changed: %w", ErrStorage)
	}
	return nil
}

// The retained descriptor, rather than a newly resolved path, is the sync authority.
func syncOwnedDescriptor(file *os.File, path string) error {
	if err := verifyOwnedDescriptor(file, path); err != nil {
		return err
	}
	after, err := observeOwnedSync(file, path)
	if err == nil {
		err = file.Sync()
	}
	return after(err)
}

// verifyRoot makes sure that root is the locked directory, not another one that took its path.
func (o *directoryOwner) verifyRoot() error {
	expected, err := o.directory.Stat()
	if err != nil {
		return err
	}
	actual, err := o.root.Stat(".")
	if err != nil {
		return err
	}
	if !os.SameFile(actual, expected) {
		return fmt.Errorf("identity changed: %w", ErrStorage)
	}
	return nil
}

func (o *directoryOwner) verify() error {
	if err := verifyOwnedDescriptor(o.directory, o.path); err != nil {
		return err
	}
	return verifyOwnedDescriptor(o.lock, filepath.Join(o.path, "LOCK"))
}

func (o *directoryOwner) close() error {
	var err error
	for _, file := range []*os.File{o.parent, o.directory} {
		if file != nil {
			err = errors.Join(err, file.Close())
		}
	}
	if o.root != nil {
		err = errors.Join(err, o.root.Close())
	}
	if o.lock != nil {
		// A forked child can retain this open description until exec despite CLOEXEC.
		// Explicit unlock ends ownership after this owner's other handles have closed.
		err = errors.Join(err, syscall.Flock(int(o.lock.Fd()), syscall.LOCK_UN))
		err = errors.Join(err, o.lock.Close())
	}
	return err
}
