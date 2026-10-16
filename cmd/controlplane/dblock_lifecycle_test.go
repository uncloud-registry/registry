package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
)

// TestCPDBLockHelper is the re-exec entrypoint that models a SECOND PROCESS
// attempting to open a database path. It is inert unless CP_DB_LOCK_HELPER is
// set by the parent test.
func TestCPDBLockHelper(t *testing.T) {
	if os.Getenv("CP_DB_LOCK_HELPER") == "" {
		t.Skip("subprocess helper; driven by TestPrepareFailureReleasesDatabaseLock")
	}
	dsn := os.Getenv("CP_DB_LOCK_DSN")
	store, err := controlplane.OpenSQLite(dsn)
	if err != nil {
		if errors.Is(err, controlplane.ErrControlPlaneDatabaseLocked) {
			fmt.Println("RESULT=LOCKED")
		} else {
			fmt.Println("RESULT=ERROR")
		}
		fmt.Println("ERR=" + err.Error())
		os.Exit(0)
	}
	fmt.Println("RESULT=OPEN")
	_ = store.Close()
	os.Exit(0)
}

func runCPDBLockHelper(t *testing.T, dsn string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=TestCPDBLockHelper")
	cmd.Env = append(os.Environ(), "CP_DB_LOCK_HELPER=open", "CP_DB_LOCK_DSN="+dsn)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helper exited nonzero: %v\n%s", err, out)
	}
	return string(out)
}

// TestPrepareFailureReleasesDatabaseLock proves production assembly releases
// the database lock when a LATER step (after the database opens) fails: the
// opened store is closed, so a second process can open the same database.
func TestPrepareFailureReleasesDatabaseLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cp-lifecycle.sqlite")
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	// A Bee URL is configured but no internal signer address/secret is: that
	// combination fails AFTER the database opens, exercising the cleanup path.
	cfg.BeeAPIURL = &url.URL{Scheme: "http", Host: "bee.invalid"}
	cfg.InternalAddr = ""
	cfg.InternalSecretFile = ""

	var opened *controlplane.Store
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(string, string) (*controlplane.Store, error) {
		store, err := controlplane.OpenSQLite(path)
		if err != nil {
			return nil, err
		}
		opened = store
		return store, nil
	}

	if _, err := prepareControlPlane(cfg, deps); err == nil {
		t.Fatal("expected assembly to fail on the missing internal signer configuration")
	}
	if opened == nil {
		t.Fatal("expected the store to have been opened before the failure")
	}
	if err := opened.DB.Ping(); err == nil {
		t.Fatal("prepareControlPlane must close the opened store on a later assembly failure")
	}

	out := runCPDBLockHelper(t, path)
	if strings.Contains(out, "RESULT=LOCKED") {
		t.Fatalf("the database lock leaked after a failed assembly; helper output:\n%s", out)
	}
	if !strings.Contains(out, "RESULT=OPEN") {
		t.Fatalf("the released database must be openable by the next process; helper output:\n%s", out)
	}
}
