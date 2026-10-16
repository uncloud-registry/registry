//go:build linux || darwin

package controlplane

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

// TestDBFileLockSubprocessHelper is the re-exec entrypoint used by the lock
// tests to model a SECOND PROCESS. When CP_DB_LOCK_HELPER is unset (every
// normal `go test` run) it is skipped. It intentionally never calls
// t.Fatalf after printing, so the parent parses its stdout.
func TestDBFileLockSubprocessHelper(t *testing.T) {
	mode := os.Getenv("CP_DB_LOCK_HELPER")
	if mode == "" {
		t.Skip("subprocess helper; driven by TestDBFileLock* tests")
	}
	dsn := os.Getenv("CP_DB_LOCK_DSN")
	store, err := OpenSQLiteWithLockRoot(dsn, os.Getenv("CP_DB_LOCK_ROOT"))
	if err != nil {
		if errors.Is(err, ErrControlPlaneDatabaseLocked) {
			fmt.Println("RESULT=LOCKED")
			fmt.Println("ERR=" + err.Error())
			os.Exit(0)
		}
		fmt.Println("RESULT=ERROR")
		fmt.Println("ERR=" + err.Error())
		os.Exit(0)
	}
	switch mode {
	case "hold":
		fmt.Println("RESULT=HELD")
		_, _ = io.ReadAll(os.Stdin)
	case "open":
		fmt.Println("RESULT=OPEN")
	}
	_ = store.Close()
	os.Exit(0)
}

// runDBFileLockHelper runs the helper above in a separate PROCESS and returns
// its combined output. The helper always exits 0, so the caller inspects the
// RESULT= line rather than the process status.
func runDBFileLockHelper(t *testing.T, mode, dsn string) string {
	t.Helper()
	return runDBFileLockHelperRoot(t, mode, dsn, "")
}

// runDBFileLockHelperRoot is runDBFileLockHelper with an explicit shared lock
// root, so cross-process tests can exercise the configured-lock-root path.
func runDBFileLockHelperRoot(t *testing.T, mode, dsn, lockRoot string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=TestDBFileLockSubprocessHelper")
	cmd.Env = append(os.Environ(),
		"CP_DB_LOCK_HELPER="+mode,
		"CP_DB_LOCK_DSN="+dsn,
		"CP_DB_LOCK_ROOT="+lockRoot,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("lock helper (%s) exited nonzero: %v\n%s", mode, err, out)
	}
	return string(out)
}

func mustOpenStore(t *testing.T, dsn string) *Store {
	t.Helper()
	store, err := OpenSQLite(dsn)
	if err != nil {
		t.Fatalf("open %q: %v", dsn, err)
	}
	return store
}

func mustOpenStoreRoot(t *testing.T, dsn, lockRoot string) *Store {
	t.Helper()
	store, err := OpenSQLiteWithLockRoot(dsn, lockRoot)
	if err != nil {
		t.Fatalf("open %q (lock root %q): %v", dsn, lockRoot, err)
	}
	return store
}

// TestDBFileLockContentionAndRelease proves the single-writer invariant: while
// one live owner holds the file-backed database, a second PROCESS fails closed
// with the fixed sentinel, and once the owner closes, the next process opens
// cleanly. Same-process flock semantics would hide this, so contention is
// driven across real processes.
func TestDBFileLockContentionAndRelease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "contention.sqlite")
	store := mustOpenStore(t, path)

	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("a second process must fail closed while the database is owned; helper output:\n%s", out)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close owner: %v", err)
	}
	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("the lock must be released by Close so the next process opens; helper output:\n%s", out)
	}
}

// TestDBFileLockEquivalentDSNFormsConflict proves the same physical database is
// recognised across the repository's accepted DSN spellings: a plain path and
// the `file:` URI+query form collide on one lock.
func TestDBFileLockEquivalentDSNFormsConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "equivalent.sqlite")
	store := mustOpenStore(t, path)
	defer func() { _ = store.Close() }()

	uriForm := "file:" + path + "?_pragma=foreign_keys(1)"
	if out := runDBFileLockHelper(t, "open", uriForm); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("equivalent DSN form must collide on the same lock; helper output:\n%s", out)
	}
}

// TestDBFileLockDistinctFilesIndependent proves distinct database files never
// conflict: three separate files can be owned at once, and a second process
// can still open a distinct fourth file.
func TestDBFileLockDistinctFilesIndependent(t *testing.T) {
	dir := t.TempDir()
	a := mustOpenStore(t, filepath.Join(dir, "a.sqlite"))
	b := mustOpenStore(t, filepath.Join(dir, "b.sqlite"))
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	if out := runDBFileLockHelper(t, "open", filepath.Join(dir, "c.sqlite")); !strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("a distinct database file must not conflict; helper output:\n%s", out)
	}
}

// TestDBFileLockMemoryExempt proves SQLite memory databases are exempt from the
// file lock: a memory DSN still opens even while the backing file whose name it
// borrows is held by another owner.
func TestDBFileLockMemoryExempt(t *testing.T) {
	base := filepath.Join(t.TempDir(), "memdb")
	lockFile, err := os.OpenFile(base, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("create backing file: %v", err)
	}
	defer lockFile.Close()
	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatalf("hold backing file lock: %v", err)
	}
	defer func() { _ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN) }()

	for _, dsn := range []string{
		":memory:",
		"file:" + base + "?mode=memory&cache=shared",
		"file::memory:?cache=shared",
	} {
		store := mustOpenStore(t, dsn)
		if store.lock != nil {
			t.Fatalf("memory DSN %q must not hold a file lock", dsn)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close memory store %q: %v", dsn, err)
		}
	}
}

// TestDBFileLockReleasedOnConstructorFailure proves a constructor failure after
// the lock is taken (migrations against a corrupt file) releases the lock: a
// second process must be able to try (and fail on the file, never on the lock).
func TestDBFileLockReleasedOnConstructorFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.sqlite")
	if err := os.WriteFile(path, []byte("not a sqlite database"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	_, err := OpenSQLite(path)
	if err == nil {
		t.Fatal("expected opening a corrupt database to fail")
	}
	if errors.Is(err, ErrControlPlaneDatabaseLocked) {
		t.Fatalf("corrupt open must fail on the migration, not the lock: %v", err)
	}
	out := runDBFileLockHelper(t, "open", path)
	if strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("constructor failure leaked the database lock; helper output:\n%s", out)
	}
}

// TestDBFileLockErrorIsFixedAndDataFree proves the contention error is the
// fixed sentinel and never carries the database path.
func TestDBFileLockErrorIsFixedAndDataFree(t *testing.T) {
	distinctive := "lock-leak-canary-0f3a7c91.sqlite"
	path := filepath.Join(t.TempDir(), distinctive)
	store := mustOpenStore(t, path)
	defer func() { _ = store.Close() }()

	out := runDBFileLockHelper(t, "open", path)
	if !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("expected a locked result; helper output:\n%s", out)
	}
	if !strings.Contains(out, ErrControlPlaneDatabaseLocked.Error()) {
		t.Fatalf("helper must surface the fixed sentinel; output:\n%s", out)
	}
	if strings.Contains(out, distinctive) {
		t.Fatalf("the lock error must never contain the database path; output:\n%s", out)
	}
}

// TestDBFileLockSymlinkAliasConflicts proves the lock is keyed by stable file
// identity, not by textual path: a symlink to the owned database names the same
// inode and must contend at the OS boundary.
func TestDBFileLockSymlinkAliasConflicts(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.sqlite")
	link := filepath.Join(dir, "alias.sqlite")
	store := mustOpenStore(t, target)
	defer func() { _ = store.Close() }()

	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	if out := runDBFileLockHelper(t, "open", link); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("a symlink alias must collide on the same lock; helper output:\n%s", out)
	}
}

// TestDBFileLockHardLinkRefusedFailClosed proves a multi-link database is
// refused fail-closed and data-free instead of being locked under an adjacent
// sidecar it cannot share across directories. A hard link introduced after the
// owner opened the database must make every subsequent open (including the very
// same path) fail before any migration runs.
func TestDBFileLockHardLinkRefusedFailClosed(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.sqlite")
	link := filepath.Join(dir, "hardlink.sqlite")
	store := mustOpenStore(t, target)
	defer func() { _ = store.Close() }()

	if err := os.Link(target, link); err != nil {
		t.Fatalf("create hard link: %v", err)
	}
	if _, err := OpenSQLite(target); err == nil {
		t.Fatal("a multi-link database must be refused even via its original path")
	} else if errors.Is(err, ErrControlPlaneDatabaseLocked) {
		t.Fatalf("multi-link refusal must not masquerade as contention: %v", err)
	} else if strings.Contains(err.Error(), target) {
		t.Fatalf("multi-link refusal must be data-free, got %q", err.Error())
	}

	out := runDBFileLockHelper(t, "open", link)
	if strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("a hard-link alias must never open the database; helper output:\n%s", out)
	}
	if strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("a hard-link alias must be refused, not reported as contention; helper output:\n%s", out)
	}
	if !strings.Contains(out, "RESULT=ERROR") {
		t.Fatalf("a hard-link alias must fail closed; helper output:\n%s", out)
	}
	if strings.Contains(out, link) {
		t.Fatalf("the refusal must never contain the database path; helper output:\n%s", out)
	}
}

// TestDBFileLockSidecarAdjacentToDatabase proves the sidecar lives on the shared
// database filesystem next to the canonical database file, not in a
// process-private temporary directory (which containers may not share), and that
// its name carries the file's stable identity.
func TestDBFileLockSidecarAdjacentToDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "adjacent.sqlite")
	store := mustOpenStore(t, path)
	defer func() { _ = store.Close() }()

	if store.lock == nil {
		t.Fatal("file-backed store must hold a lock")
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatalf("resolve database path: %v", err)
	}
	if filepath.Dir(store.lock.sidecar) != filepath.Dir(real) {
		t.Fatalf("sidecar must share the database directory: got %q want dir %q", store.lock.sidecar, filepath.Dir(real))
	}
	if !strings.Contains(filepath.Base(store.lock.sidecar), strings.ReplaceAll(store.lock.key, ":", "_")) {
		t.Fatalf("sidecar name must carry the stable identity %q: got %q", store.lock.key, store.lock.sidecar)
	}
}

// TestDBFileLockForeignDirectoryLinkThenUnlinkAliasConflicts proves the lock is
// keyed by stable inode identity within a SHARED lock root, not by path: create
// a hard link in a DIFFERENT (sibling) directory and unlink the original name
// (so the file is back to nlink==1 under a new name in another directory), and
// the surviving name must still contend on the held lock. This is the
// cross-directory bypass the configured shared lock root exists to close: the
// identity-named sidecar must land in the root, not beside whichever alias was
// used.
func TestDBFileLockForeignDirectoryLinkThenUnlinkAliasConflicts(t *testing.T) {
	root := t.TempDir()
	dirA := filepath.Join(root, "a")
	dirB := filepath.Join(root, "b")
	for _, d := range []string{dirA, dirB} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	target := filepath.Join(dirA, "target.sqlite")
	alias := filepath.Join(dirB, "alias.sqlite")

	store := mustOpenStoreRoot(t, target, root)
	defer func() { _ = store.Close() }()

	if err := os.Link(target, alias); err != nil {
		t.Fatalf("create cross-directory hard link: %v", err)
	}
	if err := os.Remove(target); err != nil {
		t.Fatalf("unlink original: %v", err)
	}

	out := runDBFileLockHelperRoot(t, "open", alias, root)
	if strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("a cross-directory link-then-unlink alias must never open the locked inode; helper output:\n%s", out)
	}
	if !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("a cross-directory link-then-unlink alias must contend on the held lock; helper output:\n%s", out)
	}
}

// TestDBFileLockConfiguredRootMissingFailsClosed proves a configured shared
// lock root is never silently downgraded: an absent or non-directory root fails
// closed with the fixed, data-free error rather than falling back to an
// alias-relative sidecar.
func TestDBFileLockConfiguredRootMissingFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "root-required.sqlite")
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := OpenSQLiteWithLockRoot(path, missing)
	if err == nil {
		t.Fatal("a missing configured lock root must fail closed")
	}
	if errors.Is(err, ErrControlPlaneDatabaseLocked) {
		t.Fatalf("a missing lock root is a configuration error, not contention: %v", err)
	}
	if strings.Contains(err.Error(), missing) || strings.Contains(err.Error(), path) {
		t.Fatalf("lock-root failure must be data-free, got %q", err.Error())
	}
}

// TestDBFileLockFileTripleSlashAbsoluteConflicts proves the standard
// empty-authority `file:///absolute/path` form is accepted and collides with the
// equivalent plain absolute path.
func TestDBFileLockFileTripleSlashAbsoluteConflicts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "triple.sqlite")
	store := mustOpenStore(t, path)
	defer func() { _ = store.Close() }()

	uriForm := "file://" + path // file:// + /abs/... == file:///abs/...
	if out := runDBFileLockHelper(t, "open", uriForm); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("file:/// absolute form must collide on the same lock; helper output:\n%s", out)
	}
}

// TestDBFileLockNonemptyAuthorityRejected proves a nonempty authority is still
// refused fail-closed and data-free.
func TestDBFileLockNonemptyAuthorityRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "authority-canary.sqlite")
	dsn := "file://host" + path
	_, err := OpenSQLite(dsn)
	if err == nil {
		t.Fatalf("nonempty authority %q must be rejected", dsn)
	}
	if strings.Contains(err.Error(), path) {
		t.Fatalf("authority rejection must be data-free, got %q", err.Error())
	}
}

// TestOpenSQLiteLocksAndOpensCanonicalTarget proves the fixed split-identity:
// SQLite opens the canonical target whose ownership was acquired. A symlink is
// swapped to a DIFFERENT database after resolution but before the open; the
// store must still use the originally resolved database.
func TestOpenSQLiteLocksAndOpensCanonicalTarget(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.sqlite")
	b := filepath.Join(dir, "b.sqlite")
	link := filepath.Join(dir, "link.sqlite")
	for _, p := range []string{a, b} {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
	}
	if err := os.Symlink(a, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	swap := func() {
		_ = os.Remove(link)
		_ = os.Symlink(b, link)
	}
	old := afterDatabaseTargetResolved.Swap(&swap)
	defer afterDatabaseTargetResolved.Store(old)

	store := mustOpenStore(t, link)
	defer func() { _ = store.Close() }()
	if _, err := store.DB.Exec("CREATE TABLE probe(x)"); err != nil {
		t.Fatalf("create probe table: %v", err)
	}

	if !directTableExists(t, a, "probe") {
		t.Fatal("SQLite must have opened the resolved canonical target (a), not the swapped symlink")
	}
	if directTableExists(t, b, "probe") {
		t.Fatal("SQLite must not have opened the symlink's new target (b)")
	}
}

// directTableExists opens path directly (bypassing the single-writer lock) and
// reports whether the named table exists.
func directTableExists(t *testing.T, path, table string) bool {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow("select count(*) from sqlite_master where type='table' and name=?", table).Scan(&n); err != nil {
		t.Fatalf("query %s: %v", path, err)
	}
	return n > 0
}

// TestDBFileLockPercentEncodedAliasConflicts proves a percent-encoded file: URI
// that decodes to the owned path is recognised as the same database rather than
// being treated as a distinct (literal '%'-containing) filename.
func TestDBFileLockPercentEncodedAliasConflicts(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "db with space.sqlite")
	store := mustOpenStore(t, path)
	defer func() { _ = store.Close() }()

	encoded := "file:" + strings.ReplaceAll(url.PathEscape(path), "%2F", "/")
	if out := runDBFileLockHelper(t, "open", encoded); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("a percent-encoded URI alias must collide on the same lock; helper output:\n%s", out)
	}
}

// TestDBFileLockMalformedURIFailsClosedDataFree proves malformed or unsupported
// file: URI forms fail closed with a fixed, data-free error instead of opening.
func TestDBFileLockMalformedURIFailsClosedDataFree(t *testing.T) {
	path := filepath.Join(t.TempDir(), "malformed-canary.sqlite")
	for _, dsn := range []string{
		"file:" + path + "?mode=%zz",
		"file://authority" + path,
	} {
		_, err := OpenSQLite(dsn)
		if err == nil {
			t.Fatalf("malformed DSN %q must fail closed", dsn)
		}
		if strings.Contains(err.Error(), path) {
			t.Fatalf("DSN error must be data-free, got %q", err.Error())
		}
	}
}

// TestDBFileLockSharedProcessRefcount proves same-process multi-handle
// compatibility and correct refcounting: two handles share one OS lock, the
// lock survives closing either handle, and is released only after the last.
func TestDBFileLockSharedProcessRefcount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "refcount.sqlite")
	first := mustOpenStore(t, path)
	second := mustOpenStore(t, path)

	if first.lock == nil || second.lock == nil || first.lock != second.lock {
		t.Fatal("two in-process handles must share one lock")
	}
	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("shared handles must still hold the lock; helper output:\n%s", out)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}
	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("lock must survive the first close out of two; helper output:\n%s", out)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("close second: %v", err)
	}
	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("lock must release after the last close; helper output:\n%s", out)
	}
}

// TestDBFileLockConcurrentCloseIsSafe proves concurrent Close calls on shared
// in-process handles neither double-release nor deadlock: the lock ends open
// for the next process and all Closes return without error.
func TestDBFileLockConcurrentCloseIsSafe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent-close.sqlite")
	const handles = 4
	stores := make([]*Store, handles)
	for i := range stores {
		stores[i] = mustOpenStore(t, path)
	}
	var wg sync.WaitGroup
	errs := make([]error, handles)
	for i := range stores {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = stores[i].Close()
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent close %d: %v", i, err)
		}
	}
	if out := runDBFileLockHelper(t, "open", path); !strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("lock must be fully released after concurrent closes; helper output:\n%s", out)
	}
}

// TestDBFileLockAuthorityBeforeMemoryExemption proves the URI authority is
// validated BEFORE the mode=memory exemption: a nonempty authority is rejected
// even when mode=memory, while the valid memory spellings keep working.
func TestDBFileLockAuthorityBeforeMemoryExemption(t *testing.T) {
	// parseDSN is the decision point; the driver would also reject the authority,
	// so assert the parser itself rejects it rather than classify it as memory.
	if _, err := parseDSN("file://host/path.db?mode=memory"); err == nil {
		t.Fatal("a nonempty authority must be rejected before the mode=memory exemption")
	}
	for _, dsn := range []string{
		":memory:",
		"file::memory:",
		"file:cp_authority_mem?mode=memory&cache=shared",
		"file:///var/lib/ignored.db?mode=memory",
	} {
		parts, err := parseDSN(dsn)
		if err != nil || !parts.isMemory {
			t.Fatalf("%q must parse as a memory database: parts=%+v err=%v", dsn, parts, err)
		}
		store, err := OpenSQLite(dsn)
		if err != nil {
			t.Fatalf("valid memory DSN %q must open: %v", dsn, err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close %q: %v", dsn, err)
		}
	}
}

// TestOpenSQLiteFailsClosedWhenTargetReplacedBeforeOpen closes the remaining
// window: the canonical path can be renamed/replaced AFTER the lock is acquired
// but BEFORE SQLite's lazy first open. The engine would then open a different
// inode than the lock owns. OpenSQLite must detect the mismatch, fail closed
// data-free, and leave the replacement unmigrated.
func TestOpenSQLiteFailsClosedWhenTargetReplacedBeforeOpen(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "db.sqlite")
	other := filepath.Join(dir, "other.sqlite")
	for _, p := range []string{target, other} {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
	}

	swap := func() {
		_ = os.Rename(target, target+".orig")
		_ = os.Rename(other, target)
	}
	old := afterDatabaseLockAcquired.Swap(&swap)
	defer afterDatabaseLockAcquired.Store(old)

	store, err := OpenSQLite(target)
	if store != nil {
		_ = store.Close()
	}
	if err == nil {
		t.Fatal("must fail closed when the locked path is replaced before SQLite opens it")
	}
	if errors.Is(err, ErrControlPlaneDatabaseLocked) {
		t.Fatalf("a replaced path is not lock contention: %v", err)
	}
	if strings.Contains(err.Error(), target) || strings.Contains(err.Error(), dir) {
		t.Fatalf("failure must be data-free, got %q", err.Error())
	}
	if directTableExists(t, target, "schema_migrations") {
		t.Fatal("the replaced database must not have been migrated")
	}
}

// TestDBFileLockRejectsLockRootOnDifferentDevice proves the shared lock root
// must be on the same filesystem as the database: a root on a different device
// fails closed data-free.
func TestDBFileLockRejectsLockRootOnDifferentDevice(t *testing.T) {
	dbDir := t.TempDir()
	db := filepath.Join(dbDir, "db.sqlite")
	if err := os.WriteFile(db, nil, 0o600); err != nil {
		t.Fatalf("create db: %v", err)
	}
	other := differentDeviceDir(t, db)
	if other == "" {
		t.Skip("no second filesystem available to exercise the device check")
	}
	// Sanity: the database's own directory shares its device.
	if ok, err := dirAndFileShareDevice(dbDir, db); err != nil || !ok {
		t.Fatalf("database directory must share the database device: ok=%v err=%v", ok, err)
	}
	_, err := OpenSQLiteWithLockRoot(db, other)
	if err == nil {
		t.Fatalf("a lock root on a different device (%q) must fail closed", other)
	}
	if errors.Is(err, ErrControlPlaneDatabaseLocked) {
		t.Fatalf("a device mismatch is not lock contention: %v", err)
	}
	if strings.Contains(err.Error(), other) || strings.Contains(err.Error(), db) {
		t.Fatalf("device-mismatch failure must be data-free, got %q", err.Error())
	}
}

// differentDeviceDir returns a WRITABLE existing directory whose filesystem
// device differs from ref's, or "" when none is available. Writability matters:
// the device check must be the reason OpenSQLite fails, not a permission error
// creating the sidecar.
func differentDeviceDir(t *testing.T, ref string) string {
	t.Helper()
	refDev, err := statDevice(ref)
	if err != nil {
		t.Fatalf("statDevice(%s): %v", ref, err)
	}
	for _, cand := range []string{"/dev", "/", "/System/Volumes/VM", os.TempDir()} {
		fi, err := os.Stat(cand)
		if err != nil || !fi.IsDir() {
			continue
		}
		if d, err := statDevice(cand); err != nil || d == refDev {
			continue
		}
		if !dirIsWritable(cand) {
			continue
		}
		return cand
	}
	return ""
}

// dirIsWritable reports whether a probe file can be created in dir and removed.
func dirIsWritable(dir string) bool {
	f, err := os.CreateTemp(dir, ".uncloud-device-probe-")
	if err != nil {
		return false
	}
	name := f.Name()
	_ = f.Close()
	_ = os.Remove(name)
	return true
}

// TestStatDeviceMatchesIdentity is a deterministic check of the device plumbing
// used by the same-filesystem guard: statDevice and fileLockIdentity must agree
// on the device of a file.
func TestStatDeviceMatchesIdentity(t *testing.T) {
	f := filepath.Join(t.TempDir(), "dev.sqlite")
	if err := os.WriteFile(f, nil, 0o600); err != nil {
		t.Fatalf("create: %v", err)
	}
	dev, err := statDevice(f)
	if err != nil {
		t.Fatalf("statDevice: %v", err)
	}
	identity, _, err := fileLockIdentity(f)
	if err != nil {
		t.Fatalf("fileLockIdentity: %v", err)
	}
	if want := strconv.FormatUint(dev, 10) + ":"; !strings.HasPrefix(identity, want) {
		t.Fatalf("identity %q must encode device %d", identity, dev)
	}
}
