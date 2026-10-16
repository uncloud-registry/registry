//go:build !linux && !darwin

package controlplane

import (
	"errors"
	"os"
)

// errWouldBlock is defined on every platform so the shared lock code compiles;
// only the supported builds (linux, darwin) can actually report contention.
var errWouldBlock = errors.New("advisory lock is held by another process")

// flockAcquire fails closed on platforms without a supported flock primitive:
// the single-writer backstop must never silently no-op.
func flockAcquire(*os.File) error { return errDBFileLockUnavailable }

// flockRelease is a no-op because no lock could have been acquired.
func flockRelease(*os.File) error { return nil }

// fileLockIdentity cannot be evaluated where no lock primitive exists; it
// fails closed so the single-writer backstop never silently no-ops.
func fileLockIdentity(string) (string, uint64, error) { return "", 0, errDBFileLockUnavailable }

// statDevice cannot be evaluated where no lock primitive exists; it fails
// closed.
func statDevice(string) (uint64, error) { return 0, errDBFileLockUnavailable }
