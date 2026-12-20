package journal

import (
	"errors"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// ConfirmableAction withholds the reference while a writer can still
// dispatch a saved intent without incrementing the attempt counter.
// Status stays read-only and never waits or creates a lock file.
func ConfirmableAction(dir string, run *Run) string {
	ref := run.ActionRef()
	if ref == "" {
		return ""
	}

	lockFD, err := unix.Open(filepath.Join(dir, lockFile), fileFlags|unix.O_RDONLY, 0)
	if err != nil {
		return ""
	}

	err = unix.Flock(lockFD, unix.LOCK_SH|unix.LOCK_NB)
	if err == nil {
		err = unix.Flock(lockFD, unix.LOCK_UN)
	}

	if errors.Join(err, unix.Close(lockFD)) != nil {
		return ""
	}

	return ref
}
