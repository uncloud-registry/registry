//go:build unix

package controlplane

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// errWouldBlock reports that another process already holds the advisory lock.
var errWouldBlock = errors.New("advisory lock is held by another process")

// flockAcquire takes a nonblocking exclusive advisory lock on f. It returns
// errWouldBlock when another process holds it, so the caller can fail closed
// with the fixed public error instead of blocking startup.
func flockAcquire(f *os.File) error {
	err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
		return errWouldBlock
	}
	return err
}

// flockRelease drops the advisory lock held on f.
func flockRelease(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_UN)
}
