package main

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
)

// mustExternalURL parses an absolute external-origin URL for the wiring tests.
func mustExternalURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse external URL %q: %v", raw, err)
	}
	return u
}

// smtpWiringCfg returns a production config with a complete SMTP block (inline
// password) and a canonical external origin, so prepareControlPlane's SMTP
// wiring is the only variable under test.
func smtpWiringCfg(t *testing.T, termination string) *config.ControlPlaneConfig {
	t.Helper()
	cfg := testCfg(config.ModeProduction, termination)
	cfg.ExternalURL = mustExternalURL(t, "https://cp.example.com/") // trailing slash: canonicalized to origin
	cfg.SMTPHost = "smtp.example.com"
	cfg.SMTPPort = "587"
	cfg.SMTPUser = "invites"
	cfg.SMTPFrom = "invites@example.com"
	cfg.SMTPPass = "s3cr3t-inline-password"
	return cfg
}

// TestPrepareWiresSMTPMailerAndCanonicalOrigin proves a complete inline-password
// SMTP block is wired during startup: the assembled Service gets a non-nil
// Mailer and the canonical external origin (no trailing slash/path) used to
// build the emailed accept link.
func TestPrepareWiresSMTPMailerAndCanonicalOrigin(t *testing.T) {
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) { return &controlplane.Store{}, nil }

	comps, err := prepareControlPlane(cfg, deps)
	if err != nil {
		t.Fatalf("prepare with complete SMTP config: %v", err)
	}
	if comps.service == nil {
		t.Fatal("assembled service must be non-nil")
	}
	if comps.service.Mailer == nil {
		t.Fatal("configured SMTP must wire a non-nil Mailer (must never silently degrade to manual)")
	}
	if comps.service.ExternalURL == nil {
		t.Fatal("configured SMTP must wire the canonical external origin")
	}
	if got := comps.service.ExternalURL.String(); got != "https://cp.example.com" {
		t.Fatalf("external origin must be canonical with no trailing slash/path: got %q", got)
	}
}

func TestPrepareWiresCanonicalOriginWithoutSMTP(t *testing.T) {
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	cfg.ExternalURL = mustExternalURL(t, "https://cp.example.com/")
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) { return &controlplane.Store{}, nil }

	comps, err := prepareControlPlane(cfg, deps)
	if err != nil {
		t.Fatalf("prepare without SMTP: %v", err)
	}
	if comps.service.Mailer != nil {
		t.Fatal("unconfigured SMTP must retain manual invite delivery")
	}
	if comps.service.ExternalURL == nil || comps.service.ExternalURL.String() != "https://cp.example.com" {
		t.Fatalf("manual delivery external origin = %v", comps.service.ExternalURL)
	}
}

// TestPrepareSMTPPasswordFileFailurePrecedesOpenStore proves a password-file
// read failure aborts startup BEFORE the database opens (zero persistent side
// effects) and the error is data-free (no path, no password).
func TestPrepareSMTPPasswordFileFailurePrecedesOpenStore(t *testing.T) {
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	cfg.SMTPPass = ""
	cfg.SMTPPassFile = "/definitely/missing/smtp-9f17b2.pass"
	var storeOpened int
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) {
		storeOpened++
		return &controlplane.Store{}, nil
	}

	_, err := prepareControlPlane(cfg, deps)
	if err == nil {
		t.Fatal("an unreadable SMTP password file must fail startup")
	}
	if storeOpened != 0 {
		t.Fatalf("SMTP password-file failure must precede DB open, got store=%d", storeOpened)
	}
	if strings.Contains(err.Error(), cfg.SMTPPassFile) {
		t.Fatalf("error must not leak the password-file path: %v", err)
	}
	if strings.Contains(err.Error(), "s3cr3t-inline-password") {
		t.Fatalf("error must not leak the SMTP password: %v", err)
	}
}

// TestPrepareSMTPConstructionFailurePrecedesOpenStore proves a sender
// construction failure (invalid SMTP_FROM) aborts startup BEFORE the database
// opens.
func TestPrepareSMTPConstructionFailurePrecedesOpenStore(t *testing.T) {
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	cfg.SMTPFrom = "not-an-email" // header-unsafe: NewSMTPSender must reject it
	var storeOpened int
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) {
		storeOpened++
		return &controlplane.Store{}, nil
	}

	_, err := prepareControlPlane(cfg, deps)
	if err == nil {
		t.Fatal("SMTP sender construction failure must fail startup")
	}
	if storeOpened != 0 {
		t.Fatalf("SMTP construction failure must precede DB open, got store=%d", storeOpened)
	}
}

// TestPrepareAbsentSMTPLeavesManualMode proves an absent SMTP block is preserved
// as manual delivery: no Mailer (and no external origin) is wired.
func TestPrepareAbsentSMTPLeavesManualMode(t *testing.T) {
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) { return &controlplane.Store{}, nil }

	comps, err := prepareControlPlane(cfg, deps)
	if err != nil {
		t.Fatalf("prepare without SMTP: %v", err)
	}
	if comps.service.Mailer != nil {
		t.Fatal("absent SMTP must leave a nil Mailer (manual delivery)")
	}
}

// TestPrepareSMTPWithoutExternalOriginFailsClosed proves a configured SMTP block
// with no external origin fails startup before the database opens, so the email
// can never be rendered with a relative/incomplete accept link.
func TestPrepareSMTPWithoutExternalOriginFailsClosed(t *testing.T) {
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	cfg.ExternalURL = nil
	var storeOpened int
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) {
		storeOpened++
		return &controlplane.Store{}, nil
	}

	_, err := prepareControlPlane(cfg, deps)
	if err == nil {
		t.Fatal("configured SMTP without an external origin must fail closed")
	}
	if storeOpened != 0 {
		t.Fatalf("SMTP-without-origin failure must precede DB open, got store=%d", storeOpened)
	}
	if strings.Contains(err.Error(), cfg.SMTPPass) {
		t.Fatalf("error must not leak the SMTP password: %v", err)
	}
}

// TestPrepareSMTPWiresResolvedPasswordToSender pins that the resolved inline
// password and every SMTP field are threaded to the sender constructor during
// startup wiring (not dropped or swapped).
func TestPrepareSMTPWiresResolvedPasswordToSender(t *testing.T) {
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	var gotHost, gotPort, gotUser, gotPass, gotFrom string
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) { return &controlplane.Store{}, nil }
	deps.newSMTPSender = func(host, port, username, password, from string) (*controlplane.SMTPSender, error) {
		gotHost, gotPort, gotUser, gotPass, gotFrom = host, port, username, password, from
		return &controlplane.SMTPSender{}, nil
	}

	if _, err := prepareControlPlane(cfg, deps); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if gotPass != "s3cr3t-inline-password" {
		t.Fatalf("inline SMTP password must be threaded to the sender: got %q", gotPass)
	}
	if gotHost != "smtp.example.com" || gotPort != "587" || gotUser != "invites" || gotFrom != "invites@example.com" {
		t.Fatalf("sender args: host=%q port=%q user=%q from=%q", gotHost, gotPort, gotUser, gotFrom)
	}
}

// TestPrepareSMTPWiresFilePasswordToSender proves the password-file path is
// resolved through the real ReadSMTPPasswordFile dependency (0600 file) and its
// trimmed content is threaded to the sender.
func TestPrepareSMTPWiresFilePasswordToSender(t *testing.T) {
	passFile := filepath.Join(t.TempDir(), "smtp.pass")
	if err := os.WriteFile(passFile, []byte("file-secret\n"), 0o600); err != nil {
		t.Fatalf("write password file: %v", err)
	}
	cfg := smtpWiringCfg(t, config.TLSTermTrustedProxy)
	cfg.SMTPPass = ""
	cfg.SMTPPassFile = passFile
	var gotPass string
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(_, _ string) (*controlplane.Store, error) { return &controlplane.Store{}, nil }
	deps.newSMTPSender = func(_, _, _, password, _ string) (*controlplane.SMTPSender, error) {
		gotPass = password
		return &controlplane.SMTPSender{}, nil
	}

	if _, err := prepareControlPlane(cfg, deps); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if gotPass != "file-secret" {
		t.Fatalf("file password must be resolved and threaded: got %q", gotPass)
	}
}
