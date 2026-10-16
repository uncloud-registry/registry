//go:build linux || darwin

package controlplane

import (
	"errors"
	"fmt"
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

// fileLockIdentity returns the stable identity (device:inode) of path and its
// hard-link count. Identity is the inode, so path aliases of one file share it.
func fileLockIdentity(path string) (string, uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return "", 0, err
	}
	return fmt.Sprintf("%d:%d", uint64(st.Dev), st.Ino), uint64(st.Nlink), nil
}

// statDevice returns the filesystem device id of path.
func statDevice(path string) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Dev), nil
}
