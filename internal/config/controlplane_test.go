package config

import (
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// validProductionSeed is a structurally valid 64-hex Ed25519 seed for tests.
const validProductionSeed = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

func strongSecret() string {
	return "prod-session-secret-0123456789abcdefghijklmnopqrstuvwxyz"
}

func mustURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return u
}

// setEnv clears control-plane env vars and sets a minimal production set.
func setEnv(t *testing.T, m map[string]string) {
	t.Helper()
	for _, k := range []string{
		envMode, envListenAddr, envDBPath, envDBLockRoot, envSessionSecret, envSessionTTL,
		envExternalURL, envRegistryDomain, envENSSuffix, envRegistryKey, envRegistryKeyID,
		envMasterKeyFile, chunkstore.EnvGateways, envTrustedProxies, envTLSTermination,
		envTLSCertFile, envTLSKeyFile, envMigrateLegacy,
		envInternalAddr, envInternalSecretFile, envInternalTLSCert, envInternalTLSKey,
		envChainID, envChainName, envChainRPCURL, envChainPublicRPCURL, envChainBZZToken, envChainPostage,
		envChainExplorerURL, envChainNativeSymbol, envChainBlockTime, envChainQuoteTTL,
		envChainGasMarginBPS, envChainReceiptTimeout,
		envSMTPHost, envSMTPPort, envSMTPUser, envSMTPFrom, envSMTPPass, envSMTPPassFile,
	} {
		t.Setenv(k, "")
	}
	for k, v := range m {
		t.Setenv(k, v)
	}
}

func prodEnv(overrides map[string]string) map[string]string {
	m := map[string]string{
		envMode:          "production",
		envSessionSecret: strongSecret(),
		envExternalURL:   "https://cp.example.com",
		envRegistryKey:   validProductionSeed,
		envMasterKeyFile: "/run/secrets/master.key",
		envTLSCertFile:   "/run/secrets/tls.crt",
		envTLSKeyFile:    "/run/secrets/tls.key",
		envDBLockRoot:    "/var/lib/uncloud-registry-lock",
		// Production requires the chunk gateway backend, which requires the
		// paired internal feed-signing listener.
		chunkstore.EnvGateways: "https://gateway.example.test",
		envInternalAddr:        "127.0.0.1:8089",
		envInternalSecretFile:  "/var/secrets/internal",
	}
	// Production also requires the full postage-chain configuration.
	for k, v := range chainEnvDefaults() {
		m[k] = v
	}
	for k, v := range overrides {
		m[k] = v
	}
	return m
}

// chainEnvDefaults is the minimal valid set of CONTROLPLANE_CHAIN_* knobs: the
// pinned Sepolia network values used by every production-shaped fixture.
func chainEnvDefaults() map[string]string {
	return map[string]string{
		envChainID:             "11155111",
		envChainName:           "sepolia",
		envChainRPCURL:         "https://rpc.example.test",
		envChainPublicRPCURL:   "https://public-rpc.example.test",
		envChainBZZToken:       "0x543ddb01ba47acb11de34891cd86b675f04840db",
		envChainPostage:        "0xcdfdc3752caaa826fe62531e0000c40546ec56a6",
		envChainExplorerURL:    "https://sepolia.etherscan.io",
		envChainNativeSymbol:   "sETH",
		envChainBlockTime:      "12",
		envChainQuoteTTL:       "10m",
		envChainGasMarginBPS:   "2000",
		envChainReceiptTimeout: "2m",
	}
}

// devBase is a validating development fixture: development must still name the
// registry signing seed, the master-key file, and (for the default direct TLS
// termination) the certificate/key paths.
func devBase(overrides map[string]string) map[string]string {
	m := map[string]string{
		envMode:          "development",
		envSessionSecret: strongSecret(),
		envRegistryKey:   validProductionSeed,
		envMasterKeyFile: "/run/secrets/master.key",
		envTLSCertFile:   "/run/secrets/tls.crt",
		envTLSKeyFile:    "/run/secrets/tls.key",
	}
	for k, v := range overrides {
		m[k] = v
	}
	return m
}

func loadValidated(t *testing.T, m map[string]string) (*ControlPlaneConfig, error) {
	t.Helper()
	setEnv(t, m)
	cfg, err := Load()
	if err != nil {
		return nil, err
	}
	return cfg, cfg.Validate()
}

func TestProductionConfigValid(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(nil))
	if err != nil {
		t.Fatalf("valid production config rejected: %v", err)
	}
	if !cfg.IsProduction() {
		t.Fatal("expected production mode")
	}
	if !cfg.SecureCookie {
		t.Fatal("expected https external URL to force Secure cookies")
	}
	if cfg.ExternalOrigin() != "https://cp.example.com" {
		t.Fatalf("unexpected origin %q", cfg.ExternalOrigin())
	}
}

func TestProductionRejectsUnknownMode(t *testing.T) {
	for _, mode := range []string{"unknown", "staging", "prod", ""} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envMode: mode})); err == nil {
			t.Errorf("mode %q must be rejected", mode)
		}
	}
}

func TestProductionRejectsInsecurePlaceholderSecret(t *testing.T) {
	// A genuinely strong secret with plenty of entropy is accepted.
	long := strongSecret() + "xyz012"
	if _, err := loadValidated(t, prodEnv(map[string]string{envSessionSecret: long})); err != nil {
		t.Fatalf("strong secret rejected: %v", err)
	}
	// The literal placeholder, even padded past the length minimum, is rejected
	// in production so a drifted deployment cannot run on it.
	padded := strings.Repeat("a", 16) + "dev-secret-change-me" + strings.Repeat("z", 16)
	if _, err := loadValidated(t, prodEnv(map[string]string{envSessionSecret: padded})); err == nil {
		t.Fatal("production must reject the development placeholder secret")
	}
}

func TestRejectsWeakOrMissingSessionSecret(t *testing.T) {
	for _, secret := range []string{"", "   ", "short", "0123456789abcdef"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envSessionSecret: secret})); err == nil {
			t.Errorf("weak secret %q must be rejected", secret)
		}
	}
}

func TestErrorNeverEchoesSecret(t *testing.T) {
	distinct := "$ecret_Not_to_echo-9f81"
	_, err := loadValidated(t, prodEnv(map[string]string{envSessionSecret: distinct[:20]}))
	if err == nil {
		t.Fatal("expected weak secret to be rejected")
	}
	if strings.Contains(err.Error(), distinct[:20]) {
		t.Fatalf("error must not echo the secret value: %v", err)
	}
}

func TestProductionRequiresExternalURL(t *testing.T) {
	if _, err := loadValidated(t, prodEnv(map[string]string{envExternalURL: ""})); err == nil {
		t.Fatal("production must require an external URL")
	}
}

func TestProductionRejectsHttpExternalURL(t *testing.T) {
	if _, err := loadValidated(t, prodEnv(map[string]string{envExternalURL: "http://cp.example.com"})); err == nil {
		t.Fatal("production must require an https external URL (insecure cookie)")
	}
}

func TestRejectsMalformedExternalURL(t *testing.T) {
	for _, u := range []string{"not a url", "://nohost", "ftp://x", "//nohost", "https://"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envExternalURL: u})); err == nil {
			t.Errorf("malformed external URL %q must be rejected", u)
		}
	}
}

func TestProductionRequiresRegistryKey(t *testing.T) {
	if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryKey: ""})); err == nil {
		t.Fatal("production must require the registry signing key")
	}
}

func TestRejectsMalformedRegistryKeyInAnyMode(t *testing.T) {
	for _, bad := range []string{"zzzz", strings.Repeat("0", 62), strings.Repeat("g", 64), validProductionSeed + "00"} {
		dev := prodEnv(map[string]string{envMode: "development", envRegistryKey: bad})
		if _, err := loadValidated(t, dev); err == nil {
			t.Errorf("malformed registry key %q must be rejected even in development", bad)
		}
	}
}

func TestProductionRequiresMasterKeyFile(t *testing.T) {
	if _, err := loadValidated(t, prodEnv(map[string]string{envMasterKeyFile: ""})); err == nil {
		t.Fatal("production must require the master-key file setting")
	}
	if _, err := loadValidated(t, prodEnv(map[string]string{envMasterKeyFile: "   "})); err == nil {
		t.Fatal("production must require a non-blank master-key file setting")
	}
}

func TestTrustedProxyValidation(t *testing.T) {
	// Valid canonical list passes.
	base := prodEnv(nil)
	if _, err := loadValidated(t, base); err != nil {
		t.Fatalf("valid proxies rejected: %v", err)
	}
	// Duplicates rejected.
	dup := prodEnv(map[string]string{envTrustedProxies: "10.0.0.0/8,10.0.0.0/8"})
	if _, err := loadValidated(t, dup); err == nil {
		t.Fatal("duplicate proxy prefixes must be rejected")
	}
	// Overlaps rejected.
	ovl := prodEnv(map[string]string{envTrustedProxies: "10.0.0.0/8,10.1.0.0/16"})
	if _, err := loadValidated(t, ovl); err == nil {
		t.Fatal("overlapping proxy prefixes must be rejected")
	}
	// Non-canonical host bits rejected.
	hostbits := prodEnv(map[string]string{envTrustedProxies: "10.0.0.1/24"})
	if _, err := loadValidated(t, hostbits); err == nil {
		t.Fatal("non-canonical CIDR with host bits must be rejected")
	}
	// Unspecified /0 rejected.
	unspec := prodEnv(map[string]string{envTrustedProxies: "0.0.0.0/0"})
	if _, err := loadValidated(t, unspec); err == nil {
		t.Fatal("unspecified broad range must be rejected")
	}
	// Malformed entry rejected.
	bad := prodEnv(map[string]string{envTrustedProxies: "10.0.0.0/8,not-a-cidr"})
	if _, err := loadValidated(t, bad); err == nil {
		t.Fatal("malformed proxy entry must be rejected")
	}
}

func TestTLSTerminationValidation(t *testing.T) {
	// trusted-proxy requires proxies.
	proxy := prodEnv(map[string]string{envTLSTermination: "trusted-proxy", envTrustedProxies: ""})
	if _, err := loadValidated(t, proxy); err == nil {
		t.Fatal("trusted-proxy termination must require trusted proxies")
	}
	// Unknown termination rejected.
	unknown := prodEnv(map[string]string{envTLSTermination: "bogus"})
	if _, err := loadValidated(t, unknown); err == nil {
		t.Fatal("unknown TLS termination must be rejected")
	}
	// Valid trusted-proxy with proxies passes.
	valid := prodEnv(map[string]string{envTLSTermination: "trusted-proxy", envTrustedProxies: "10.0.0.0/8"})
	if _, err := loadValidated(t, valid); err != nil {
		t.Fatalf("valid trusted-proxy termination rejected: %v", err)
	}
}

func TestDevelopmentExplicitAndLenient(t *testing.T) {
	// Development must be explicit: it never results from a missing/unknown
	// mode. It permits an absent external URL but still requires the crypto
	// primitives the running server needs (registry seed, master key) and the
	// TLS key/cert paths for its default direct termination.
	dev := devBase(nil)
	cfg, err := loadValidated(t, dev)
	if err != nil {
		t.Fatalf("valid development config rejected: %v", err)
	}
	if cfg.SecureCookie {
		t.Fatal("development with no external URL must not force Secure cookies")
	}
	if cfg.MasterKeyFile == "" {
		t.Fatal("development must still name a master-key file")
	}
	// Missing mode is NOT an implicit development fallback.
	missing := map[string]string{envSessionSecret: strongSecret()}
	if _, err := loadValidated(t, missing); err == nil {
		t.Fatal("missing mode must be rejected, never silently default to development")
	}
}

func TestDevelopmentRequiresCryptoPrimitivesInAllModes(t *testing.T) {
	// Registry seed and master-key file are required in development too (no
	// optional mismatch with startup, which always needs both).
	noSeed := devBase(map[string]string{envRegistryKey: ""})
	if _, err := loadValidated(t, noSeed); err == nil {
		t.Fatal("development must require the registry signing seed")
	}
	noMaster := devBase(map[string]string{envMasterKeyFile: ""})
	if _, err := loadValidated(t, noMaster); err == nil {
		t.Fatal("development must require the master-key file")
	}
	// Direct termination always needs the TLS key/cert paths.
	noCert := devBase(map[string]string{envTLSCertFile: ""})
	if _, err := loadValidated(t, noCert); err == nil {
		t.Fatal("direct termination must require the TLS certificate path even in development")
	}
}

func TestDevelopmentSecureCookieFromHttpsURL(t *testing.T) {
	dev := devBase(map[string]string{envExternalURL: "https://localhost:8443"})
	cfg, err := loadValidated(t, dev)
	if err != nil {
		t.Fatalf("dev https url rejected: %v", err)
	}
	if !cfg.SecureCookie {
		t.Fatal("https external URL must force Secure cookies even in development")
	}
	if cfg.ExternalOrigin() != "https://localhost:8443" {
		t.Fatalf("unexpected origin %q", cfg.ExternalOrigin())
	}
}

func TestExternalOriginDropsDefaultPort(t *testing.T) {
	cfg := &ControlPlaneConfig{Mode: ModeDevelopment}
	// https default port 443 is dropped from the origin.
	cfg.ExternalURL = mustURL("https://cp.example.com:443")
	if got := cfg.ExternalOrigin(); got != "https://cp.example.com" {
		t.Fatalf("origin %q should drop default https port", got)
	}
	cfg.ExternalURL = mustURL("https://cp.example.com:4443")
	if got := cfg.ExternalOrigin(); got != "https://cp.example.com:4443" {
		t.Fatalf("origin %q should keep non-default port", got)
	}
}

func TestSessionTTLValidation(t *testing.T) {
	if _, err := loadValidated(t, prodEnv(map[string]string{envSessionTTL: "0s"})); err == nil {
		t.Fatal("non-positive session TTL must be rejected")
	}
	if _, err := loadValidated(t, prodEnv(map[string]string{envSessionTTL: "garbage"})); err == nil {
		t.Fatal("malformed session TTL must be rejected")
	}
	cfg, err := loadValidated(t, prodEnv(map[string]string{envSessionTTL: "2h"}))
	if err != nil {
		t.Fatalf("valid TTL rejected: %v", err)
	}
	if cfg.SessionTTL != 2*time.Hour {
		t.Fatalf("unexpected TTL %v", cfg.SessionTTL)
	}
}

// TestControlPlaneConfigAggregate is the aggregate end-to-end config test the
// prescribed focused regex ("TestControlPlaneConfig") selects: it loads and
// validates a full production matrix and a full development matrix, confirming
// every knob composes into a usable config with the derived values populated.
func TestControlPlaneConfigAggregate(t *testing.T) {
	prod, err := loadValidated(t, prodEnv(map[string]string{
		envSessionTTL:     "1h",
		envRegistryDomain: "Registry.Example.COM", envRegistryKeyID: "cp-ed25519-1",
		// The internal feed signer is REQUIRED to serve chunk-network signing; a
		// loopback plaintext bind (with its secret file) satisfies the pairing.
		envInternalAddr: "127.0.0.1:8089", envInternalSecretFile: "/var/secrets/internal",
	}))
	if err != nil {
		t.Fatalf("aggregate production config rejected: %v", err)
	}
	if !prod.IsProduction() || !prod.SecureCookie {
		t.Fatal("production aggregate must be secure")
	}
	if prod.SessionTTL != time.Hour {
		t.Fatalf("aggregate TTL not wired: %v", prod.SessionTTL)
	}
	if prod.RegistryDomain != "registry.example.com" {
		t.Fatalf("registry domain must be canonical lowercased, got %q", prod.RegistryDomain)
	}
	if prod.ChunkGateways != "https://gateway.example.test" {
		t.Fatalf("chunk gateways not parsed: %v", prod.ChunkGateways)
	}
	if prod.ExternalOrigin() != "https://cp.example.com" {
		t.Fatalf("unexpected origin %q", prod.ExternalOrigin())
	}

	dev, err := loadValidated(t, devBase(nil))
	if err != nil {
		t.Fatalf("aggregate development config rejected: %v", err)
	}
	if dev.IsProduction() || dev.SecureCookie {
		t.Fatal("development aggregate must not be secure-cookie without https")
	}
}

func TestListenAddrValidation(t *testing.T) {
	for _, addr := range []string{":8081", "127.0.0.1:8081", "[::1]:8081"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envListenAddr: addr})); err != nil {
			t.Errorf("valid listen addr %q rejected: %v", addr, err)
		}
	}
	for _, addr := range []string{":0", ":99999", "8081", "host", ":abc"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envListenAddr: addr})); err == nil {
			t.Errorf("invalid listen addr %q must be rejected", addr)
		}
	}
}

func TestExternalURLOriginOnlyValidation(t *testing.T) {
	for _, u := range []string{
		"https://cp.example.com/path", "https://cp.example.com?x=1",
		"https://cp.example.com#frag", "https://user:pass@cp.example.com",
		"https://cp.example.com/api",
	} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envExternalURL: u})); err == nil {
			t.Errorf("non-origin external URL %q must be rejected", u)
		}
	}
}

func TestRegistryDomainValidation(t *testing.T) {
	for _, d := range []string{"Uncloud-Registry.com", "registry.example.com"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryDomain: d})); err != nil {
			t.Errorf("valid registry domain %q rejected: %v", d, err)
		}
	}
	for _, d := range []string{
		"http://reg.example.com", "reg.example.com:8080", "*.example.com",
		"reg.example.com.", "192.168.1.1", "reg example", "reg_example.com",
		"reg.example.com/path", "reg..com", "reg.",
	} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryDomain: d})); err == nil {
			t.Errorf("invalid registry domain %q must be rejected", d)
		}
		// Also the SQLite file-vs-host marker: a bare hyphen-only label is fine,
		// but a host-form must not slip through as an IP.
	}
}

func TestRegistryDomainLeavesRoomForSlug(t *testing.T) {
	longest := strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 61)
	if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryDomain: longest})); err != nil {
		t.Fatalf("189-byte domain must validate: %v", err)
	}
	if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryDomain: longest + "c"})); err == nil {
		t.Fatal("190-byte domain must fail validation")
	}
}

func TestENSSuffixValidation(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(map[string]string{}))
	if err != nil {
		t.Fatalf("default config: %v", err)
	}
	if cfg.ENSSuffix != "" {
		t.Fatalf("ENS suffix must default to empty (disabled), got %q", cfg.ENSSuffix)
	}
	for raw, want := range map[string]string{
		"uncloud.eth":          "uncloud.eth",
		"Registry.Uncloud.ETH": "registry.uncloud.eth",
	} {
		cfg, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: raw}))
		if err != nil {
			t.Fatalf("%q must validate: %v", raw, err)
		}
		if cfg.ENSSuffix != want {
			t.Fatalf("%q canonical = %q, want %q", raw, cfg.ENSSuffix, want)
		}
	}
	for _, bad := range []string{"eth", ".uncloud.eth", "uncloud.eth.", "un cloud.eth", "*.eth", "uncloud..eth", " uncloud.eth", "-a.eth"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: bad})); err == nil {
			t.Errorf("CONTROLPLANE_ENS_SUFFIX=%q must fail validation", bad)
		}
	}
	// A 189-byte suffix leaves room for a 63-byte slug within 253 bytes.
	longest := strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 61)
	if _, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: longest})); err != nil {
		t.Fatalf("189-byte suffix must validate: %v", err)
	}
	if _, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: longest + "c"})); err == nil {
		t.Fatal("190-byte suffix must fail validation")
	}
}

func TestDBPathValidation(t *testing.T) {
	for _, p := range []string{"file:controlplane.db?_pragma=foreign_keys(1)", "file:db?mode=memory&cache=shared"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envDBPath: p})); err != nil {
			t.Errorf("valid db path %q rejected: %v", p, err)
		}
	}
	for _, p := range []string{"file:", "file:db?bad=%zz"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envDBPath: p})); err == nil {
			t.Errorf("invalid db path %q must be rejected", p)
		}
	}
	// Control characters/NUL are rejected by validateDBPath itself (they cannot
	// be injected through an env var, so test the method directly).
	if err := (&ControlPlaneConfig{DBPath: "db\x00"}).validateDBPath(); err == nil {
		t.Fatal("NUL in DB path must be rejected")
	}
	if err := (&ControlPlaneConfig{DBPath: "db\x01file"}).validateDBPath(); err == nil {
		t.Fatal("control character in DB path must be rejected")
	}
}

func TestDBLockRootValidation(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(map[string]string{envDBLockRoot: "/var/lib/uncloud-registry-lock"}))
	if err != nil {
		t.Fatalf("valid lock root rejected: %v", err)
	}
	if cfg.DBLockRoot != "/var/lib/uncloud-registry-lock" {
		t.Fatalf("CONTROLPLANE_DB_LOCK_ROOT not loaded: %q", cfg.DBLockRoot)
	}
	// Production MUST name a shared lock root: an empty value is the optional
	// fallback that reopens the cross-directory bypass.
	if _, err := loadValidated(t, prodEnv(map[string]string{envDBLockRoot: ""})); err == nil {
		t.Fatal("production must require CONTROLPLANE_DB_LOCK_ROOT")
	}
	// Production must not use the process temp directory (never a shared-volume
	// location).
	if _, err := loadValidated(t, prodEnv(map[string]string{envDBLockRoot: filepath.Join(os.TempDir(), "cp-lock")})); err == nil {
		t.Fatal("production must reject a lock root under the process temp directory")
	}
	// Development may omit it (the documented fallback).
	if cfg, err := loadValidated(t, devBase(nil)); err != nil || cfg.DBLockRoot != "" {
		t.Fatalf("development may omit the lock root: cfg=%q err=%v", cfg.DBLockRoot, err)
	}
	// Control characters/NUL are rejected by validateDBLockRoot itself (they
	// cannot be injected through an env var, so test the method directly).
	if err := (&ControlPlaneConfig{DBLockRoot: "root\x00"}).validateDBLockRoot(); err == nil {
		t.Fatal("NUL in lock root must be rejected")
	}
	if err := (&ControlPlaneConfig{DBLockRoot: "root\x01x"}).validateDBLockRoot(); err == nil {
		t.Fatal("control character in lock root must be rejected")
	}
}

func TestRegistryKeyIDValidation(t *testing.T) {
	for _, id := range []string{"cp-ed25519-1", "abc123"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryKeyID: id})); err != nil {
			t.Errorf("valid registry key id %q rejected: %v", id, err)
		}
	}
	for _, id := range []string{"-lead", "UPPER", "has space", "bad/id", "x?"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envRegistryKeyID: id})); err == nil {
			t.Errorf("invalid registry key id %q must be rejected", id)
		}
	}
}

func TestProductionRejectsWeakSessionSecret(t *testing.T) {
	weak := []string{
		strings.Repeat("a", 32),         // one repeated byte
		strings.Repeat("ab", 16),        // repeated 2-byte period
		strings.Repeat("abab", 8),       // repeated 4-byte period
		strings.Repeat("0123456789", 4), // 10 distinct < 16
		strings.Repeat("01234567", 4),   // 8 distinct < 16
	}
	for _, s := range weak {
		if _, err := loadValidated(t, prodEnv(map[string]string{envSessionSecret: s})); err == nil {
			t.Errorf("predictable production secret must be rejected (len %d)", len(s))
		}
	}
	if _, err := loadValidated(t, prodEnv(nil)); err != nil {
		t.Fatalf("strong random-ish secret must be accepted: %v", err)
	}
}

func TestLegacyMigrationValueParsed(t *testing.T) {
	// Unset means disabled.
	if _, err := loadValidated(t, prodEnv(nil)); err != nil {
		t.Fatalf("unset migration loaded: %v", err)
	}
	// Literal "true" enables it.
	on, err := loadValidated(t, prodEnv(map[string]string{envMigrateLegacy: "true"}))
	if err != nil {
		t.Fatalf("migration true rejected: %v", err)
	}
	if !on.LegacyKeyMigration {
		t.Fatal("CONTROLPLANE_MIGRATE_LEGACY_KEYS=true must set LegacyKeyMigration")
	}
	// Any other value is rejected at Load (before side effects).
	for _, v := range []string{"false", "TRUE", "1", "yes", "ture"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envMigrateLegacy: v})); err == nil {
			t.Errorf("migration value %q must be rejected", v)
		}
	}
	// Development with migration off still fine.
	if _, err := loadValidated(t, devBase(map[string]string{envMigrateLegacy: "true"})); err != nil {
		t.Errorf("development migration true rejected: %v", err)
	}
}

// TestComposeSetsDBLockRoot guards the production wiring: every shipped Compose
// definition must set CONTROLPLANE_DB_LOCK_ROOT to the database volume directory
// so the single-writer lock namespace is shared and on the database filesystem.
// ---------------------------------------------------------------------------
// Postage-chain configuration (Task 4.1)
// ---------------------------------------------------------------------------

func TestChainConfigValid(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(nil))
	if err != nil {
		t.Fatalf("valid production chain config rejected: %v", err)
	}
	if cfg.ChainID != 11155111 {
		t.Fatalf("chain id not loaded: %d", cfg.ChainID)
	}
	if cfg.ChainName != "sepolia" {
		t.Fatalf("chain name not loaded: %q", cfg.ChainName)
	}
	if cfg.ChainRPCURL != "https://rpc.example.test" {
		t.Fatalf("rpc url not loaded: %q", cfg.ChainRPCURL)
	}
	if cfg.ChainPublicRPCURL != "https://public-rpc.example.test" {
		t.Fatalf("public rpc url not loaded: %q", cfg.ChainPublicRPCURL)
	}
	if cfg.ChainBZZToken != common.HexToAddress("0x543ddb01ba47acb11de34891cd86b675f04840db") {
		t.Fatalf("bzz token not loaded: %s", cfg.ChainBZZToken.Hex())
	}
	if cfg.ChainPostageContract != common.HexToAddress("0xcdfdc3752caaa826fe62531e0000c40546ec56a6") {
		t.Fatalf("postage contract not loaded: %s", cfg.ChainPostageContract.Hex())
	}
	if cfg.ChainExplorerURL != "https://sepolia.etherscan.io" {
		t.Fatalf("explorer url not loaded: %q", cfg.ChainExplorerURL)
	}
	if cfg.ChainNativeSymbol != "sETH" {
		t.Fatalf("native symbol not loaded: %q", cfg.ChainNativeSymbol)
	}
	if cfg.ChainBlockTime != 12*time.Second {
		t.Fatalf("block time not loaded: %v", cfg.ChainBlockTime)
	}
	if cfg.ChainQuoteTTL != 10*time.Minute {
		t.Fatalf("quote ttl not loaded: %v", cfg.ChainQuoteTTL)
	}
	if cfg.ChainGasMarginBPS != 2000 {
		t.Fatalf("gas margin not loaded: %d", cfg.ChainGasMarginBPS)
	}
	if cfg.ChainReceiptTimeout != 2*time.Minute {
		t.Fatalf("receipt timeout not loaded: %v", cfg.ChainReceiptTimeout)
	}
}

func TestChainPublicRPCURLAcceptsPathWithoutQuery(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(map[string]string{envChainPublicRPCURL: "https://public-rpc.example.test/rpc/v1"}))
	if err != nil {
		t.Fatalf("path-based public rpc rejected: %v", err)
	}
	if cfg.ChainPublicRPCURL != "https://public-rpc.example.test/rpc/v1" {
		t.Fatalf("public rpc path not preserved: %q", cfg.ChainPublicRPCURL)
	}
}

func TestChainConfigRejectsIDsOutsideFrozenInt64Contract(t *testing.T) {
	max := strconv.FormatInt(math.MaxInt64, 10)
	if _, err := loadValidated(t, prodEnv(map[string]string{envChainID: max})); err != nil {
		t.Fatalf("chain id MaxInt64 rejected: %v", err)
	}
	above := strconv.FormatUint(uint64(math.MaxInt64)+1, 10)
	if _, err := loadValidated(t, prodEnv(map[string]string{envChainID: above})); err == nil {
		t.Fatalf("chain id MaxInt64+1 accepted")
	}
}

func TestChainConfigRejectsMissingAndMalformed(t *testing.T) {
	cases := []struct{ name, key, value string }{
		{"missing chain id", envChainID, ""},
		{"zero chain id", envChainID, "0"},
		{"negative chain id", envChainID, "-1"},
		{"non-numeric chain id", envChainID, "abc"},
		{"missing name", envChainName, ""},
		{"unsafe name", envChainName, "Sepolia Main; drop"},
		{"missing rpc", envChainRPCURL, ""},
		{"malformed rpc", envChainRPCURL, "not a url"},
		{"rpc wrong scheme", envChainRPCURL, "ftp://rpc.example.test"},
		{"rpc userinfo", envChainRPCURL, "https://user:pass@rpc.example.test"},
		{"rpc fragment", envChainRPCURL, "https://rpc.example.test#frag"},
		{"missing public rpc", envChainPublicRPCURL, ""},
		{"malformed public rpc", envChainPublicRPCURL, "not a url"},
		{"public rpc query", envChainPublicRPCURL, "https://public-rpc.example.test?api_key=secret"},
		{"public rpc force query", envChainPublicRPCURL, "https://public-rpc.example.test?"},
		{"missing bzz", envChainBZZToken, ""},
		{"short bzz", envChainBZZToken, "0x1234"},
		{"nonhex bzz", envChainBZZToken, "0xZZ3ddb01ba47acb11de34891cd86b675f04840db"},
		{"bad checksum bzz", envChainBZZToken, "0x543Ddb01Ba47acB11de34891cD86B675F04840db"},
		{"missing postage", envChainPostage, ""},
		{"short postage", envChainPostage, "0x1234"},
		{"missing explorer", envChainExplorerURL, ""},
		{"malformed explorer", envChainExplorerURL, "sepolia.etherscan.io"},
		{"explorer fragment", envChainExplorerURL, "https://sepolia.etherscan.io#x"},
		{"missing symbol", envChainNativeSymbol, ""},
		{"unsafe symbol", envChainNativeSymbol, "s ETH"},
		{"missing block time", envChainBlockTime, ""},
		{"zero block time", envChainBlockTime, "0"},
		{"negative block time", envChainBlockTime, "-3"},
		{"malformed block time", envChainBlockTime, "abc"},
		{"overflowing block time", envChainBlockTime, "20000000000"},
		{"missing quote ttl", envChainQuoteTTL, ""},
		{"zero quote ttl", envChainQuoteTTL, "0s"},
		{"negative quote ttl", envChainQuoteTTL, "-1m"},
		{"malformed quote ttl", envChainQuoteTTL, "soon"},
		{"missing margin", envChainGasMarginBPS, ""},
		{"zero margin", envChainGasMarginBPS, "0"},
		{"negative margin", envChainGasMarginBPS, "-1"},
		{"high margin", envChainGasMarginBPS, "10001"},
		{"malformed margin", envChainGasMarginBPS, "1.5"},
		{"missing receipt timeout", envChainReceiptTimeout, ""},
		{"zero receipt timeout", envChainReceiptTimeout, "0s"},
		{"negative receipt timeout", envChainReceiptTimeout, "-1s"},
		{"malformed receipt timeout", envChainReceiptTimeout, "later"},
	}
	for _, tc := range cases {
		if _, err := loadValidated(t, prodEnv(map[string]string{tc.key: tc.value})); err == nil {
			t.Errorf("%s must be rejected", tc.name)
		}
	}
}

func TestChainConfigStagedCompatibility(t *testing.T) {
	// While the chain client is not wired into startup and the shipped Compose
	// files provide no chain block, an entirely absent block must be valid in
	// BOTH modes.
	prodNoChain := prodEnv(nil)
	for k := range chainEnvDefaults() {
		delete(prodNoChain, k)
	}
	if _, err := loadValidated(t, prodNoChain); err != nil {
		t.Fatalf("production without any chain config must be allowed during staging: %v", err)
	}
	if _, err := loadValidated(t, devBase(nil)); err != nil {
		t.Fatalf("development without any chain config must be allowed: %v", err)
	}

	// A complete block keeps every strict check in both modes.
	if _, err := loadValidated(t, prodEnv(nil)); err != nil {
		t.Fatalf("complete production chain config must be allowed: %v", err)
	}
	if _, err := loadValidated(t, devBase(chainEnvDefaults())); err != nil {
		t.Fatalf("complete development chain config must be allowed: %v", err)
	}

	// A partial block fails closed in both modes.
	if _, err := loadValidated(t, devBase(map[string]string{envChainID: "11155111"})); err == nil {
		t.Fatal("partial chain config in development must be rejected")
	}
	if _, err := loadValidated(t, prodEnv(map[string]string{envChainRPCURL: ""})); err == nil {
		t.Fatal("partial chain config in production must be rejected")
	}
}

func TestChainConfigLoneZeroKnobRejected(t *testing.T) {
	// A lone explicitly set zero-valued knob is a present partial block and
	// must fail, never be mistaken for an absent block because its parsed value
	// equals the zero value.
	cases := []struct{ name, key, value string }{
		{"chain id zero", envChainID, "0"},
		{"block time zero", envChainBlockTime, "0"},
		{"gas margin zero", envChainGasMarginBPS, "0"},
		{"quote ttl zero", envChainQuoteTTL, "0s"},
		{"receipt timeout zero", envChainReceiptTimeout, "0s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := prodEnv(map[string]string{tc.key: tc.value})
			for k := range chainEnvDefaults() {
				if k != tc.key {
					delete(m, k)
				}
			}
			if _, err := loadValidated(t, m); err == nil {
				t.Fatalf("lone %s=%q must be rejected as a partial chain block", tc.key, tc.value)
			}
		})
	}
}

func TestChainConfigBlankVersusUnset(t *testing.T) {
	// Explicitly blank knobs are absent, not a partial block.
	blank := prodEnv(nil)
	for k := range chainEnvDefaults() {
		delete(blank, k)
	}
	if _, err := loadValidated(t, blank); err != nil {
		t.Fatalf("blank chain knobs must be treated as absent: %v", err)
	}

	// Truly unset knobs are also absent.
	setEnv(t, prodEnv(nil))
	for _, k := range chainEnvNames {
		_ = os.Unsetenv(k)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load with unset chain knobs: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("unset chain knobs must be treated as absent: %v", err)
	}
}

func TestChainConfigAcceptsChecksummedAddress(t *testing.T) {
	// An EIP-55 checksummed address is canonical and accepted unchanged.
	checksummed := common.HexToAddress("0x543ddb01ba47acb11de34891cd86b675f04840db").Hex()
	if checksummed == "0x543ddb01ba47acb11de34891cd86b675f04840db" {
		t.Fatal("fixture must exercise a checksummed (mixed-case) address")
	}
	cfg, err := loadValidated(t, prodEnv(map[string]string{envChainBZZToken: checksummed}))
	if err != nil {
		t.Fatalf("checksummed address rejected: %v", err)
	}
	if cfg.ChainBZZToken != common.HexToAddress(checksummed) {
		t.Fatalf("checksummed address not canonicalised: %s", cfg.ChainBZZToken.Hex())
	}
}

func TestComposeSetsDBLockRoot(t *testing.T) {
	for _, name := range []string{"compose.yaml", "compose.testnet.yaml", "compose.mainnet.yaml"} {
		data, err := os.ReadFile(filepath.Join("..", "..", name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		text := string(data)
		if !strings.Contains(text, "CONTROLPLANE_DB_LOCK_ROOT: /var/lib/uncloud-registry") {
			t.Errorf("%s must set CONTROLPLANE_DB_LOCK_ROOT: /var/lib/uncloud-registry", name)
		}
	}
}
