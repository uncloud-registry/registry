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

// errDBFileDSNInvalid is the fixed, data-free error for a database DSN whose
// `file:` URI path is malformed or uses an unsupported form (for example an
// authority component, or a percent-escape that does not decode). It never
// echoes the DSN.
var errDBFileDSNInvalid = errors.New("control plane database path is invalid or unsupported")

// dbFileLock is one process-lifetime advisory lock over a file-backed
// control-plane database. The lock is keyed by the canonical real path of the
// database file (symlinks resolved), so symlink aliases and percent-encoded URI
// spellings of one file resolve to one lock. A single process may open the same
// database more than once (for example two *sql.DB handles in tests); those
// opens SHARE one lock through dbFileLocks and the OS lock is released only when
// the last owner closes. A second PROCESS always fails closed.
//
// The flock is taken on a sidecar adjacent to the canonical database file, on
// the same (shared) filesystem, rather than on the database file itself: the
// SQLite engine holds its own POSIX record locks on that file and an flock there
// can collide with them. A database with more than one hard link is refused
// instead of locked, because an adjacent sidecar cannot be shared by hard links
// that live in different directories.
type dbFileLock struct {
	key     string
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
//
// The database path is percent-decoded (for `file:` URIs) and canonicalized
// through symlinks, so equivalent spellings contend on one adjacent sidecar on
// the shared database filesystem. A database file with more than one hard link
// is refused fail-closed and data-free before any migration runs.
func acquireDBFileLock(dsn string) (*dbFileLock, error) {
	path, isMemory, err := databaseFilePath(dsn)
	if err != nil {
		return nil, err
	}
	if isMemory {
		return nil, nil
	}

	// Canonicalize through symlinks so equivalent spellings contend on one
	// sidecar. If the database does not exist yet, create it the way SQLite
	// would and then resolve it. An existing database — including a hard-link
	// alias — is only stat-resolved here, never opened.
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, errDBFileLockUnavailable
		}
		f, cerr := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if cerr != nil {
			return nil, errDBFileLockUnavailable
		}
		_ = f.Close()
		real, err = filepath.EvalSymlinks(path)
		if err != nil {
			return nil, errDBFileLockUnavailable
		}
	}
	real = filepath.Clean(real)

	// Hard links in different directories cannot share an adjacent sidecar, so
	// multi-link databases are refused rather than silently locked.
	if err := requireSingleDBLink(real); err != nil {
		return nil, err
	}

	sidecar := real + ".lock"

	dbFileLocksMu.Lock()
	defer dbFileLocksMu.Unlock()
	if e, ok := dbFileLocks[real]; ok {
		// Another handle in THIS process already owns the lock: share it.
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
	// Re-check the link count now that the lock is held: a hard link introduced
	// during setup must not silently bypass the single-writer decision.
	if err := requireSingleDBLink(real); err != nil {
		_ = flockRelease(f)
		_ = f.Close()
		return nil, err
	}
	lock := &dbFileLock{key: real, sidecar: sidecar, file: f}
	dbFileLocks[real] = &dbFileLockEntry{lock: lock, refcount: 1}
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
	e, ok := dbFileLocks[l.key]
	if !ok {
		return
	}
	e.refcount--
	if e.refcount > 0 {
		return
	}
	delete(dbFileLocks, l.key)
	_ = flockRelease(l.file)
	_ = l.file.Close()
}

// databaseFilePath derives the on-disk path of a SQLite DSN and reports whether
// the DSN selects an in-memory database (exempt from the single-writer lock).
// It accepts the forms the repository uses: a plain path, `file:<path>`,
// `file:<path>?<query>`, `:memory:`, `file::memory:`, and any `file:` DSN whose
// query sets `mode=memory`. `file:` URI paths are percent-decoded so an encoded
// spelling of one file resolves to the same path; malformed or unsupported URI
// forms fail closed. The caller canonicalizes the result through symlinks.
// Errors are fixed and data-free.
func databaseFilePath(dsn string) (string, bool, error) {
	if dsn == ":memory:" {
		return "", true, nil
	}
	if strings.HasPrefix(dsn, "file:") {
		return sqliteURIFilePath(dsn[len("file:"):])
	}
	if dsn == "" {
		return "", false, errDBFileDSNInvalid
	}
	// A plain (non-URI) filename: SQLite treats the whole string literally.
	return filepath.Clean(dsn), false, nil
}

// sqliteURIFilePath decodes the part of a `file:` DSN after the scheme. It
// percent-decodes the path component and rejects unsupported forms (an
// authority component, an undecodable escape, or an embedded NUL) with a fixed
// data-free error rather than silently opening a different file.
func sqliteURIFilePath(spec string) (string, bool, error) {
	pathPart := spec
	query := ""
	if i := strings.IndexByte(spec, '?'); i >= 0 {
		pathPart, query = spec[:i], spec[i+1:]
	}
	if query != "" {
		vals, err := url.ParseQuery(query)
		if err != nil {
			return "", false, errDBFileDSNInvalid
		}
		if strings.EqualFold(strings.TrimSpace(vals.Get("mode")), "memory") {
			return "", true, nil
		}
	}
	// `:memory:` (also reached via `file::memory:`) names no on-disk file. An
	// empty path with no memory mode likewise names no file.
	if pathPart == "" || pathPart == ":memory:" {
		return "", true, nil
	}
	if strings.HasPrefix(pathPart, "//") {
		// file://authority/path is not an accepted repository form.
		return "", false, errDBFileDSNInvalid
	}
	decoded, err := url.PathUnescape(pathPart)
	if err != nil {
		return "", false, errDBFileDSNInvalid
	}
	if decoded == "" || strings.IndexByte(decoded, 0) >= 0 {
		return "", false, errDBFileDSNInvalid
	}
	return filepath.Clean(decoded), false, nil
}
