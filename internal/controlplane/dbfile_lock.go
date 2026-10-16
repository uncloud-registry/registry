package controlplane

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrControlPlaneDatabaseLocked is the fixed, data-free startup error returned
// when another live process already owns the file-backed control-plane
// database. It deliberately names neither the database path nor any content,
// so a startup failure can be logged without leaking deployment layout.
var ErrControlPlaneDatabaseLocked = errors.New("control plane database is already owned by another process")

// errDBFileLockUnavailable is the fixed, data-free error for a lock that could
// not be created or acquired for a reason other than contention (a missing
// directory, a permission failure, a multi-link database, or an unsupported
// platform). The database path is never included.
var errDBFileLockUnavailable = errors.New("control plane database lock is unavailable")

// errDBFileDSNInvalid is the fixed, data-free error for a database DSN whose
// `file:` URI path is malformed or uses an unsupported form (for example a
// nonempty authority, or a percent-escape that does not decode). It never
// echoes the DSN.
var errDBFileDSNInvalid = errors.New("control plane database path is invalid or unsupported")

// afterDatabaseTargetResolved is a TEST-ONLY seam invoked by OpenSQLite after
// the database target is resolved and before the lock is acquired and the
// database is opened. It exists so a test can mutate the filesystem (for
// example swap a symlink) in the window that a split-identity bug would exploit.
// It is stored atomically so the seam can never be a data race, and production
// never sets it.
var afterDatabaseTargetResolved atomic.Pointer[func()]

// afterDatabaseLockAcquired is a TEST-ONLY seam invoked after the single-writer
// lock is acquired and before SQLite's first real (lazy) open. It lets a test
// exercise the window in which the canonical path is renamed/replaced after the
// lock is taken but before the engine opens it. Stored atomically; production
// never sets it.
var afterDatabaseLockAcquired atomic.Pointer[func()]

// dbFileLock is one process-lifetime advisory lock over a file-backed
// control-plane database. The lock is keyed by the stable identity of the
// database file itself (device plus inode), and the flock sidecar is named from
// that identity. The sidecar lives in a shared lock-root directory: by default
// the canonical database's own directory, or an explicitly configured shared
// root (see acquireDatabaseLock). Because identity is the inode, symlinks,
// percent-encoded URI spellings and hard-link aliases in any directory map to
// one sidecar — provided the sidecar directory is the same for every alias
// (hence the configurable shared root). A database with more than one name at
// acquisition is refused outright. A single process may open the same database
// more than once (for example two *sql.DB handles in tests); those opens SHARE
// one lock through dbFileLocks and the OS lock is released only when the last
// owner closes. A second PROCESS always fails closed.
//
// The flock is taken on a sidecar rather than on the database file itself: on
// macOS (and on this repository's tested toolchain) holding an flock on the
// database file collides with the SQLite engine, which uses flock for its own
// locking (observed as SQLITE_BUSY).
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

// dsnParts is a parsed SQLite DSN.
type dsnParts struct {
	path     string // percent-decoded filesystem path (file-backed DSNs)
	query    string // raw query string without '?' (file: URIs only)
	isMemory bool
}

// resolveDatabaseTarget parses dsn, returns the DSN SQLite must open and the
// canonical filesystem path whose ownership the caller must acquire. The
// open DSN names exactly the resolved path, so a symlink swapped after
// resolution cannot leave the process locking one file and using another.
func resolveDatabaseTarget(dsn string) (openDSN, lockPath string, isMemory bool, err error) {
	parts, err := parseDSN(dsn)
	if err != nil {
		return "", "", false, err
	}
	if parts.isMemory {
		return dsn, "", true, nil
	}
	real, err := canonicalDatabasePath(parts.path)
	if err != nil {
		return "", "", false, err
	}
	return buildOpenDSN(real, parts.query), real, false, nil
}

// canonicalDatabasePath resolves path through symlinks, creating the file the
// way SQLite would when it does not exist yet. The returned path is the stable
// target both for locking and for opening. The file is never truncated.
func canonicalDatabasePath(path string) (string, error) {
	real, err := filepath.EvalSymlinks(path)
	if err == nil {
		return filepath.Clean(real), nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", errDBFileLockUnavailable
	}
	f, cerr := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if cerr != nil {
		return "", errDBFileLockUnavailable
	}
	_ = f.Close()
	real, err = filepath.EvalSymlinks(path)
	if err != nil {
		return "", errDBFileLockUnavailable
	}
	return filepath.Clean(real), nil
}

// buildOpenDSN renders the DSN SQLite opens for a resolved file path, preserving
// the caller's query parameters. The path is percent-escaped so characters such
// as spaces, '?' and '#' keep their literal meaning for the URI parser.
func buildOpenDSN(real, query string) string {
	uri := "file:" + url.PathEscape(real)
	if query != "" {
		uri += "?" + query
	}
	return uri
}

// acquireDatabaseLock takes the owning PROCESS's advisory lock for the resolved
// database file. Memory databases are exempt. Within the acquiring process, a
// repeat acquire for the same file identity reuses the existing lock and bumps
// its reference count. A different process holding the lock makes this fail
// closed with ErrControlPlaneDatabaseLocked.
//
// lockRoot, when non-empty, names the shared lock-root directory: a writable
// directory on the SAME filesystem as the database that every process using the
// database is given identically (for example the shared volume's mount point or
// a dedicated directory on it). Because the sidecar file name is derived solely
// from the database file's stable identity (device:inode) and the sidecar lives
// in lockRoot, hard-link aliases in DIFFERENT directories necessarily map to the
// same sidecar and contend — but only when every opener passes the same
// lockRoot. When lockRoot is empty the sidecar instead sits beside the canonical
// database file, which still unifies symlink, percent-encoded and same-directory
// hard-link aliases but CANNOT unify a hard-link alias in another directory;
// deployments where the database is reachable under more than one directory must
// configure a shared lock root. A configured lockRoot is never silently
// downgraded: if it is missing, is not a directory, or cannot hold the sidecar,
// the acquire fails closed.
func acquireDatabaseLock(lockPath, lockRoot string, isMemory bool) (*dbFileLock, error) {
	if isMemory {
		return nil, nil
	}

	identity, nlink, err := fileLockIdentity(lockPath)
	if err != nil {
		return nil, errDBFileLockUnavailable
	}
	// More than one name for the file: refuse rather than risk a second process
	// reaching the same inode under a name this lock cannot correlate.
	if nlink != 1 {
		return nil, errDBFileLockUnavailable
	}
	lockDir, err := resolveLockDir(lockPath, lockRoot)
	if err != nil {
		return nil, err
	}
	// The shared lock root must live on the SAME filesystem as the database: a
	// sidecar on a different device would not be on the shared volume, so a
	// container with a different view of the filesystem could still open the
	// database. Fail closed and data-free otherwise.
	sameDevice, err := dirAndFileShareDevice(lockDir, lockPath)
	if err != nil || !sameDevice {
		return nil, errDBFileLockUnavailable
	}
	sidecar := filepath.Join(lockDir, dblockSidecarName(identity))

	dbFileLocksMu.Lock()
	defer dbFileLocksMu.Unlock()
	if e, ok := dbFileLocks[identity]; ok {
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
	// Re-check identity and link count now that the lock is held: a rename or a
	// hard link introduced during acquisition must not silently bypass the
	// single-writer decision.
	identity2, nlink2, err := fileLockIdentity(lockPath)
	if err != nil || nlink2 != 1 || identity2 != identity {
		_ = flockRelease(f)
		_ = f.Close()
		return nil, errDBFileLockUnavailable
	}
	lock := &dbFileLock{key: identity, sidecar: sidecar, file: f}
	dbFileLocks[identity] = &dbFileLockEntry{lock: lock, refcount: 1}
	return lock, nil
}

// resolveLockDir chooses the directory that holds the lock sidecar. With a
// configured lockRoot it canonicalises that directory (so equivalent symlinked
// spellings of the SAME directory agree) and fails closed if it is absent or not
// a directory — a configured root is never silently replaced by the
// alias-relative default. With no lockRoot it returns the canonical database's
// own directory.
func resolveLockDir(lockPath, lockRoot string) (string, error) {
	if lockRoot == "" {
		return filepath.Dir(lockPath), nil
	}
	real, err := filepath.EvalSymlinks(lockRoot)
	if err != nil {
		return "", errDBFileLockUnavailable
	}
	fi, err := os.Stat(real)
	if err != nil || !fi.IsDir() {
		return "", errDBFileLockUnavailable
	}
	return real, nil
}

// dirAndFileShareDevice reports whether the lock-root directory and the
// database file live on the same filesystem device. It fails closed (returns an
// error) when the device cannot be determined.
func dirAndFileShareDevice(dir, file string) (bool, error) {
	dirDev, err := statDevice(dir)
	if err != nil {
		return false, err
	}
	fileDev, err := statDevice(file)
	if err != nil {
		return false, err
	}
	return dirDev == fileDev, nil
}

// dblockSidecarName names the lock sidecar from the database file's stable
// identity alone (never from the path or basename), so two names for one inode
// map to the same sidecar within a shared lock directory.
func dblockSidecarName(identity string) string {
	return ".uncloud-controlplane-dblock-" + strings.ReplaceAll(identity, ":", "_")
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

// parseDSN splits a SQLite DSN into the filesystem path to resolve, the
// preserved query string, and whether the database is in-memory (exempt from
// the single-writer lock). It accepts the repository's forms: a plain path,
// `file:<path>`, `file:<path>?<query>`, `:memory:`, `file::memory:`, and any
// `file:` DSN whose query sets `mode=memory`. Malformed or unsupported URI forms
// fail closed with a fixed, data-free error.
func parseDSN(dsn string) (dsnParts, error) {
	if dsn == ":memory:" {
		return dsnParts{isMemory: true}, nil
	}
	if strings.HasPrefix(dsn, "file:") {
		return parseURIDSN(dsn[len("file:"):])
	}
	if dsn == "" {
		return dsnParts{}, errDBFileDSNInvalid
	}
	// A plain (non-URI) filename: SQLite treats the whole string literally.
	return dsnParts{path: filepath.Clean(dsn)}, nil
}

// parseURIDSN parses the part of a `file:` DSN after the scheme. It
// percent-decodes the path component and rejects unsupported forms (a nonempty
// authority, an undecodable escape, or an embedded NUL) with a fixed data-free
// error rather than silently opening a different file.
func parseURIDSN(spec string) (dsnParts, error) {
	pathPart, query := spec, ""
	if i := strings.IndexByte(spec, '?'); i >= 0 {
		pathPart, query = spec[:i], spec[i+1:]
	}
	memoryMode := false
	if query != "" {
		vals, err := url.ParseQuery(query)
		if err != nil {
			return dsnParts{}, errDBFileDSNInvalid
		}
		memoryMode = strings.EqualFold(strings.TrimSpace(vals.Get("mode")), "memory")
	}
	// Validate the URI authority and path form BEFORE applying the memory
	// exemption, so a nonempty authority is rejected even when mode=memory.
	pathPart, ok := splitURIAuthority(pathPart)
	if !ok {
		return dsnParts{}, errDBFileDSNInvalid
	}
	// `:memory:` (also reached via `file::memory:`) names no on-disk file. An
	// empty path with no memory mode likewise names no file.
	if pathPart == "" || pathPart == ":memory:" {
		return dsnParts{isMemory: true}, nil
	}
	decoded, err := url.PathUnescape(pathPart)
	if err != nil || decoded == "" || strings.IndexByte(decoded, 0) >= 0 {
		return dsnParts{}, errDBFileDSNInvalid
	}
	if memoryMode {
		return dsnParts{isMemory: true}, nil
	}
	return dsnParts{path: filepath.Clean(decoded), query: query}, nil
}

// splitURIAuthority separates the optional authority from a `file:` URI path.
// It accepts the standard empty-authority forms (`file:/abs`, `file:///abs`) and
// rejects any nonempty authority, returning ok=false.
func splitURIAuthority(pathPart string) (string, bool) {
	if !strings.HasPrefix(pathPart, "//") {
		return pathPart, true
	}
	rest := pathPart[2:]
	i := strings.IndexByte(rest, '/')
	switch {
	case i < 0:
		// `file://` or `file://host` with no path: only an empty authority is
		// accepted, and it names no file.
		if rest == "" {
			return "", true
		}
		return "", false
	case i > 0:
		// A nonempty authority precedes the path.
		return "", false
	default:
		// i == 0: empty authority; the path is the remainder (begins with '/').
		return rest, true
	}
}
