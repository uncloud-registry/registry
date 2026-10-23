package config

import (
	"os"
	"path/filepath"
	"testing"
)

// smtpEnv returns a minimal valid SMTP block for the all-or-absent contract.
func smtpEnv(overrides map[string]string) map[string]string {
	m := map[string]string{
		envSMTPHost: "mail.example.test",
		envSMTPPort: "587",
		envSMTPUser: "invites",
		envSMTPFrom: "invites@example.test",
		envSMTPPass: "s3cret",
	}
	for k, v := range overrides {
		m[k] = v
	}
	return m
}

// TestSMTPAbsentMeansManualMode pins that a development config with no SMTP
// block is valid and reports SMTPConfigured() == false (manual invite
// delivery). The SMTP block is optional in EVERY mode.
func TestSMTPAbsentMeansManualMode(t *testing.T) {
	cfg, err := loadValidated(t, devBase(nil))
	if err != nil {
		t.Fatalf("absent SMTP block must validate: %v", err)
	}
	if cfg.SMTPConfigured() {
		t.Fatal("absent SMTP block must report SMTPConfigured() == false")
	}
}

// TestSMTPCompleteBlockValidates pins that a complete SMTP block validates in
// production and reports SMTPConfigured() == true.
func TestSMTPCompleteBlockValidates(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(smtpEnv(nil)))
	if err != nil {
		t.Fatalf("complete SMTP block must validate: %v", err)
	}
	if !cfg.SMTPConfigured() {
		t.Fatal("complete SMTP block must report SMTPConfigured() == true")
	}
}

// TestSMTPPasswordFileFormValidates pins that a password-file (instead of an
// inline password) is a valid complete block.
func TestSMTPPasswordFileFormValidates(t *testing.T) {
	dir := t.TempDir()
	passFile := filepath.Join(dir, "smtp.pass")
	if err := os.WriteFile(passFile, []byte("file-secret\n"), 0o600); err != nil {
		t.Fatalf("write password file: %v", err)
	}
	m := smtpEnv(nil)
	delete(m, envSMTPPass)
	m[envSMTPPassFile] = passFile
	cfg, err := loadValidated(t, devBase(m))
	if err != nil {
		t.Fatalf("password-file SMTP block must validate: %v", err)
	}
	if !cfg.SMTPConfigured() {
		t.Fatal("password-file SMTP block must report SMTPConfigured() == true")
	}
}

// TestSMTPPartialBlockFailsStartup pins that any present-but-incomplete SMTP
// block fails validation (all-or-absent).
func TestSMTPPartialBlockFailsStartup(t *testing.T) {
	cases := []struct {
		name string
		m    map[string]string
	}{
		{"host only", map[string]string{envSMTPHost: "mail.example.test"}},
		{"port only", map[string]string{envSMTPPort: "587"}},
		{"user only", map[string]string{envSMTPUser: "invites"}},
		{"from only", map[string]string{envSMTPFrom: "invites@example.test"}},
		{"password only", map[string]string{envSMTPPass: "s3cret"}},
		{"password-file only", map[string]string{envSMTPPassFile: "/run/secrets/smtp"}},
		{"missing host", map[string]string{envSMTPPort: "587", envSMTPUser: "invites", envSMTPFrom: "invites@example.test", envSMTPPass: "s3cret"}},
		{"missing user", map[string]string{envSMTPHost: "mail.example.test", envSMTPPort: "587", envSMTPFrom: "invites@example.test", envSMTPPass: "s3cret"}},
		{"missing from", map[string]string{envSMTPHost: "mail.example.test", envSMTPPort: "587", envSMTPUser: "invites", envSMTPPass: "s3cret"}},
		{"missing port", map[string]string{envSMTPHost: "mail.example.test", envSMTPUser: "invites", envSMTPFrom: "invites@example.test", envSMTPPass: "s3cret"}},
		{"missing password", map[string]string{envSMTPHost: "mail.example.test", envSMTPPort: "587", envSMTPUser: "invites", envSMTPFrom: "invites@example.test"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := loadValidated(t, devBase(tc.m)); err == nil {
				t.Fatalf("partial SMTP block %q must fail validation, got nil", tc.name)
			}
		})
	}
}

// TestSMTPPasswordMutualExclusion pins that SMTP_PASS and SMTP_PASS_FILE are
// mutually exclusive.
func TestSMTPPasswordMutualExclusion(t *testing.T) {
	m := smtpEnv(nil)
	m[envSMTPPassFile] = "/run/secrets/smtp"
	if _, err := loadValidated(t, devBase(m)); err == nil {
		t.Fatal("SMTP_PASS and SMTP_PASS_FILE together must fail validation")
	}
}

// TestSMTPPortMustBe587 pins that STARTTLS delivery requires port 587.
func TestSMTPPortMustBe587(t *testing.T) {
	for _, port := range []string{"", "25", "465", "2525", "not-a-port"} {
		m := smtpEnv(map[string]string{envSMTPPort: port})
		if _, err := loadValidated(t, devBase(m)); err == nil {
			t.Fatalf("SMTP_PORT=%q must fail validation (only 587 is allowed)", port)
		}
	}
}

// TestSMTPFromMustBePlainEmail pins that SMTP_FROM must be a bare mailbox
// address with no display name and no header injection.
func TestSMTPFromMustBePlainEmail(t *testing.T) {
	for _, from := range []string{
		"",
		"Invites <invites@example.test>",
		"invites@example.test\r\nBcc: attacker@example.test",
	} {
		m := smtpEnv(map[string]string{envSMTPFrom: from})
		if _, err := loadValidated(t, devBase(m)); err == nil {
			t.Fatalf("SMTP_FROM=%q must fail validation", from)
		}
	}
}

// TestSMTPHostOrUserRejectsLineBreaks pins that SMTP_HOST and SMTP_USER never
// carry SMTP header-injection line breaks.
func TestSMTPHostOrUserRejectsLineBreaks(t *testing.T) {
	for _, tc := range []struct{ k, v string }{
		{envSMTPHost, "mail.example.test\r\nBcc: x@example.test"},
		{envSMTPUser, "invites\r\nBcc: x@example.test"},
	} {
		m := smtpEnv(map[string]string{tc.k: tc.v})
		if _, err := loadValidated(t, devBase(m)); err == nil {
			t.Fatalf("%s with a line break must fail validation", tc.k)
		}
	}
}

// TestReadSMTPPasswordFile pins the bounded secret-file reader: it trims one
// trailing newline and rejects missing, empty, oversized, and group/world
// readable files.
func TestReadSMTPPasswordFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string, mode os.FileMode) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), mode); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	got, err := ReadSMTPPasswordFile(write("ok.pass", "secret\n", 0o600))
	if err != nil {
		t.Fatalf("read password file: %v", err)
	}
	if got != "secret" {
		t.Fatalf("password must trim the trailing newline, got %q", got)
	}

	// CRLF trimming.
	if got, err := ReadSMTPPasswordFile(write("crlf.pass", "secret\r\n", 0o600)); err != nil || got != "secret" {
		t.Fatalf("CRLF password must trim to %q, got %q err %v", "secret", got, err)
	}

	// Missing file.
	if _, err := ReadSMTPPasswordFile(filepath.Join(dir, "missing.pass")); err == nil {
		t.Fatal("missing password file must be rejected")
	}
	// Empty file.
	if _, err := ReadSMTPPasswordFile(write("empty.pass", "", 0o600)); err == nil {
		t.Fatal("empty password file must be rejected")
	}
	// Insecure permissions.
	if _, err := ReadSMTPPasswordFile(write("world.pass", "secret\n", 0o644)); err == nil {
		t.Fatal("world-readable password file must be rejected")
	}
	// Oversized.
	if _, err := ReadSMTPPasswordFile(write("big.pass", string(make([]byte, 5000)), 0o600)); err == nil {
		t.Fatal("oversized password file must be rejected")
	}
}
