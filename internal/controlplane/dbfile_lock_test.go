//go:build linux || darwin

package controlplane

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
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
	store, err := OpenSQLite(dsn)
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
	cmd := exec.Command(os.Args[0], "-test.run=TestDBFileLockSubprocessHelper")
	cmd.Env = append(os.Environ(),
		"CP_DB_LOCK_HELPER="+mode,
		"CP_DB_LOCK_DSN="+dsn,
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
// process-private temporary directory (which containers may not share).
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
	want := real + ".lock"
	if store.lock.sidecar != want {
		t.Fatalf("sidecar must be adjacent to the canonical database: got %q want %q", store.lock.sidecar, want)
	}
	if filepath.Dir(store.lock.sidecar) != filepath.Dir(real) {
		t.Fatalf("sidecar must share the database directory: got %q want dir %q", store.lock.sidecar, filepath.Dir(real))
	}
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
