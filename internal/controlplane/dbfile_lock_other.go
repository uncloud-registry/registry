//go:build !unix

package controlplane

import (
	"errors"
	"os"
)

// errWouldBlock is defined on every platform so the shared lock code compiles;
// only the Unix build can actually report contention.
var errWouldBlock = errors.New("advisory lock is held by another process")

// flockAcquire fails closed on platforms without flock support: the
// single-writer backstop must never silently no-op.
func flockAcquire(*os.File) error { return errDBFileLockUnavailable }

// flockRelease is a no-op because no lock could have been acquired.
func flockRelease(*os.File) error { return nil }
