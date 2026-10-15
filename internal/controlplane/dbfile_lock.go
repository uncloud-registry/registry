package controlplane

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// ErrControlPlaneDatabaseLocked is the fixed, data-free startup error returned
// when another live process already owns the file-backed control-plane
// database. It deliberately names neither the database path nor any content,
// so a startup failure can be logged without leaking deployment layout.
var ErrControlPlaneDatabaseLocked = errors.New("control plane database is already owned by another process")

// errDBFileLockUnavailable is the fixed, data-free error for a lock that could
// not be created or acquired for a reason other than contention (a missing
// directory, a permission failure, or an unsupported platform). The database
// path is never included.
var errDBFileLockUnavailable = errors.New("control plane database lock is unavailable")

// dbFileLock is one process-lifetime advisory lock over a file-backed
// control-plane database, keyed by the canonical database file path. A single
// process may open the same database more than once (for example two *sql.DB
// handles in tests); those opens SHARE one lock through dbFileLocks and the OS
// lock is released only when the last owner closes. A second PROCESS always
// fails closed.
type dbFileLock struct {
	sidecar string
	file    *os.File
}

var (
	dbFileLocksMu sync.Mutex
	dbFileLocks   = map[string]*dbFileLockEntry{}
)

type dbFileLockEntry struct {
	lock     *dbFileLock
	refcount int
}

// acquireDBFileLock takes the owning PROCESS's advisory lock for dsn's
// database. SQLite memory databases are exempt and return (nil, nil). Within
// the acquiring process, a repeat acquire for the same canonical file reuses
// the existing lock and bumps its reference count. A different process holding
// the lock makes this fail closed with ErrControlPlaneDatabaseLocked.
func acquireDBFileLock(dsn string) (*dbFileLock, error) {
	path, isMemory, err := databaseFilePath(dsn)
	if err != nil {
		return nil, err
	}
	if isMemory {
		return nil, nil
	}
	sidecar := path + ".lock"

	dbFileLocksMu.Lock()
	defer dbFileLocksMu.Unlock()
	if e, ok := dbFileLocks[sidecar]; ok {
		e.refcount++
		return e.lock, nil
	}

	f, err := os.OpenFile(sidecar, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, errDBFileLockUnavailable
	}
	if err := flockAcquire(f); err != nil {
		_ = f.Close()
		if errors.Is(err, errWouldBlock) {
			return nil, ErrControlPlaneDatabaseLocked
		}
		return nil, errDBFileLockUnavailable
	}
	lock := &dbFileLock{sidecar: sidecar, file: f}
	dbFileLocks[sidecar] = &dbFileLockEntry{lock: lock, refcount: 1}
	return lock, nil
}

// release drops one reference to the lock. When the last reference goes, the
// OS advisory lock is released and the sidecar descriptor is closed. It is
// safe on a nil lock and on repeated calls; it never releases a reference that
// belongs to another live owner.
func (l *dbFileLock) release() {
	if l == nil {
		return
	}
	dbFileLocksMu.Lock()
	defer dbFileLocksMu.Unlock()
	e, ok := dbFileLocks[l.sidecar]
	if !ok {
		return
	}
	e.refcount--
	if e.refcount > 0 {
		return
	}
	delete(dbFileLocks, l.sidecar)
	_ = flockRelease(l.file)
	_ = l.file.Close()
}

// databaseFilePath derives the canonical on-disk path of a SQLite DSN and
// reports whether the DSN selects an in-memory database (exempt from the
// single-writer lock). It accepts the forms the repository uses: a plain path,
// `file:<path>`, `file:<path>?<query>`, `:memory:`, `file::memory:`, and any
// `file:` DSN whose query sets `mode=memory`. The returned path is cleaned and
// made absolute so equivalent spellings of the same file collide on one lock.
// Errors are fixed and data-free.
func databaseFilePath(dsn string) (string, bool, error) {
	spec := dsn
	if strings.HasPrefix(spec, "file:") {
		spec = spec[len("file:"):]
	} else if spec == ":memory:" {
		return "", true, nil
	}

	path := spec
	if i := strings.IndexByte(spec, '?'); i >= 0 {
		path = spec[:i]
		if vals, err := url.ParseQuery(spec[i+1:]); err == nil {
			if strings.EqualFold(strings.TrimSpace(vals.Get("mode")), "memory") {
				return "", true, nil
			}
		}
	}
	// `:memory:` (also reached via `file::memory:`) names no on-disk file. An
	// empty path with no memory mode likewise names no file.
	if path == "" || path == ":memory:" {
		return "", true, nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", false, errDBFileLockUnavailable
	}
	return filepath.Clean(abs), false, nil
}
