// Package config centralises control-plane configuration loading and
// validation. Startup reads every CONTROLPLANE_* knob exactly once, validates
// the whole matrix before any side effect (opening the database, reading
// secret files, or listening), and never reveals secret values in errors.
//
// The package intentionally separates structural validation (this file) from
// final cryptographic validation (the token-manager and key loaders in
// cmd/controlplane and internal/controlplane). Secrets stay in memory only
// long enough for the caller to hand them to the cryptographic constructors;
// errors and logs never echo them.
package config

import (
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net"
	"net/mail"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// Mode selects explicit development or production behaviour. It must be
// declared — there is no implicit fallback, so a production deployment can
// never accidentally run with development-only laxness.
type Mode string

const (
	ModeDevelopment Mode = "development"
	ModeProduction  Mode = "production"
)

// insecurePlaceholder is a credential every production deployment must reject
// even if, through configuration drift, it would pass a length check.
const insecurePlaceholder = "dev-secret-change-me"

// TLSTermination modes. "direct" means the control plane serves TLS itself;
// "trusted-proxy" means an explicitly trusted reverse proxy terminates TLS
// and forwards the original client IP/scheme.
const (
	TLSTermDirect       = "direct"
	TLSTermTrustedProxy = "trusted-proxy"
)

// ControlPlaneConfig is the fully validated configuration for the control
// plane. After Load+Validate it is safe for components to trust.
type ControlPlaneConfig struct {
	Mode       Mode
	ListenAddr string
	DBPath     string
	// DBLockRoot names a shared, writable directory on the same
	// filesystem as the database that every process opening the database is
	// given identically. The single-writer lock sidecar is named from the
	// database file's stable identity and placed there, so hard-link aliases in
	// different directories contend. Production requires a nonempty value.
	// Development may leave it empty to select the database's own directory,
	// which only unifies aliases within that directory. An unusable directory
	// fails startup closed rather than silently downgrading.
	DBLockRoot         string
	SessionSecret      string
	SessionTTL         time.Duration
	ExternalURL        *url.URL // nil when not configured
	SecureCookie       bool
	RegistryDomain     string
	ENSSuffix          string
	RegistryEd25519Key string
	RegistryKeyID      string
	MasterKeyFile      string
	// ChunkGateways holds the RAW trimmed value of CHUNKSTORE_GATEWAYS: a
	// comma-separated list of chunk-network gateway base URLs. Empty selects
	// no chunk backend (the control plane still serves auth/persistence but
	// publishes no policy feeds). It is validated with chunkstore.ParseGateways
	// during Validate, and production requires at least one gateway.
	ChunkGateways     string
	TrustedProxyCIDRs []netip.Prefix
	TLSTermination    string
	// TLSCertFile/TLSKeyFile name the X.509 certificate and private key used
	// to serve TLS directly. Both are required whenever TLSTermination is
	// "direct"; trusted-proxy termination does not need them.
	TLSCertFile string
	TLSKeyFile  string
	// LegacyKeyMigration records whether the operator opted in to migrating
	// legacy plaintext feed keys at startup (CONTROLPLANE_MIGRATE_LEGACY_KEYS).
	// Only the literal value "true" enables it; absent is the default (off);
	// any other value is rejected during Load so a typo can never silently
	// skip or run the migration.
	LegacyKeyMigration bool
	// InternalAddr is the separate internal listener address serving the
	// constrained feed-signing endpoint (/internal/v1/feed-updates). It is a
	// dedicated listener, never the public router, so the internal endpoint can
	// never inherit public browser CSRF/session assumptions. Empty disables the
	// internal feed server.
	InternalAddr string
	// InternalSecretFile names the secure file holding the high-entropy
	// internal service credential that the registry data plane must present to
	// call the internal feed-signing endpoint. It is mounted from a file and
	// never supplied directly in env/flags/JSON/logs, and is loaded/validated
	// before the database opens.
	InternalSecretFile string
	// InternalTLSCertFile/InternalTLSKeyFile name the X.509 certificate and
	// private key used to serve the internal feed-signing listener over TLS.
	// They are REQUIRED together whenever the internal listener binds a
	// NON-loopback host (plaintext bind is allowed only on loopback);
	// loopback listeners may use TLS optionally. The keypair is loaded and
	// validated BEFORE the database opens.
	InternalTLSCertFile string
	InternalTLSKeyFile  string

	// ChainID is the EIP-155 chain id the postage RPC endpoint must report.
	ChainID uint64
	// ChainName is the operator-facing network name (for example "sepolia").
	ChainName string
	// ChainRPCURL is the postage JSON-RPC endpoint. It is never logged or
	// echoed in errors, even though it may carry a provider key in its path.
	ChainRPCURL string
	// ChainPublicRPCURL is a credential-free JSON-RPC endpoint exposed to the
	// dashboard. It is kept separate from the server's provider endpoint.
	ChainPublicRPCURL string
	// ChainBZZToken is the canonical ERC-20 BZZ/sBZZ token address.
	ChainBZZToken common.Address
	// ChainPostageContract is the canonical PostageStamp contract address.
	ChainPostageContract common.Address
	// ChainExplorerURL is the block explorer origin for operator links.
	ChainExplorerURL string
	// ChainNativeSymbol is the gas-token symbol (for example "xDAI").
	ChainNativeSymbol string
	// ChainBlockTime is the expected seconds per block.
	ChainBlockTime time.Duration
	// ChainQuoteTTL bounds how long a funding quote stays valid.
	ChainQuoteTTL time.Duration
	// ChainGasMarginBPS is the gas-estimate safety margin in basis points.
	ChainGasMarginBPS uint32
	// ChainReceiptTimeout bounds how long the read client waits for a receipt.
	ChainReceiptTimeout time.Duration

	// chainBlockPresent records whether any CONTROLPLANE_CHAIN_* variable was
	// set (non-blank) during Load, independently of its parsed value. A lone
	// explicitly set zero-valued knob (for example CONTROLPLANE_CHAIN_ID=0) is
	// a present partial block and must fail closed even though its parsed value
	// equals the zero value.
	chainBlockPresent bool

	// SMTP invite-delivery block (all-or-absent manual mode). SMTPPass is the
	// RAW password — read without trimming, never echoed in an error or log.
	// SMTPPassFile names a secure file holding the password; SMTPPass and
	// SMTPPassFile are mutually exclusive.
	SMTPHost     string
	SMTPPort     string
	SMTPUser     string
	SMTPFrom     string
	SMTPPass     string
	SMTPPassFile string
	// smtpBlockPresent records whether any SMTP_* knob was set (non-blank)
	// during Load, so a lone explicitly set zero-valued knob is still a
	// present partial block and fails closed.
	smtpBlockPresent bool
}

const (
	defaultListenAddr     = ":8081"
	defaultDBPath         = "file:controlplane.db?_pragma=foreign_keys(1)"
	defaultRegistryDomain = "uncloud-registry.com"
	defaultRegistryKeyID  = "cp-ed25519-1"
	defaultTLSTermination = TLSTermDirect
	defaultSessionTTL     = 24 * time.Hour
	minSessionSecretBytes = 32
	registrySeedHexLen    = 64
)

const (
	envMode               = "CONTROLPLANE_MODE"
	envListenAddr         = "CONTROLPLANE_ADDR"
	envDBPath             = "CONTROLPLANE_DB_PATH"
	envDBLockRoot         = "CONTROLPLANE_DB_LOCK_ROOT"
	envSessionSecret      = "CONTROLPLANE_TOKEN_SECRET"
	envSessionTTL         = "CONTROLPLANE_SESSION_TTL"
	envExternalURL        = "CONTROLPLANE_EXTERNAL_URL"
	envRegistryDomain     = "CONTROLPLANE_REGISTRY_DOMAIN"
	envENSSuffix          = "CONTROLPLANE_ENS_SUFFIX"
	envRegistryKey        = "CONTROLPLANE_REGISTRY_ED25519_KEY"
	envRegistryKeyID      = "CONTROLPLANE_REGISTRY_KEY_ID"
	envMasterKeyFile      = "CONTROLPLANE_MASTER_KEY_FILE"
	envTrustedProxies     = "CONTROLPLANE_TRUSTED_PROXIES"
	envTLSTermination     = "CONTROLPLANE_TLS_TERMINATION"
	envTLSCertFile        = "CONTROLPLANE_TLS_CERT_FILE"
	envTLSKeyFile         = "CONTROLPLANE_TLS_KEY_FILE"
	envMigrateLegacy      = "CONTROLPLANE_MIGRATE_LEGACY_KEYS"
	envInternalAddr       = "CONTROLPLANE_INTERNAL_ADDR"
	envInternalSecretFile = "CONTROLPLANE_INTERNAL_SECRET_FILE"
	envInternalTLSCert    = "CONTROLPLANE_INTERNAL_TLS_CERT_FILE"
	envInternalTLSKey     = "CONTROLPLANE_INTERNAL_TLS_KEY_FILE"
)

// Postage-chain knobs (Phase 4). The control plane reads postage economics,
// balances, batches, gas estimates, and receipts from this chain before it buys
// or tops up any batch.
const (
	envChainID             = "CONTROLPLANE_CHAIN_ID"
	envChainName           = "CONTROLPLANE_CHAIN_NAME"
	envChainRPCURL         = "CONTROLPLANE_CHAIN_RPC_URL"
	envChainPublicRPCURL   = "CONTROLPLANE_CHAIN_PUBLIC_RPC_URL"
	envChainBZZToken       = "CONTROLPLANE_CHAIN_BZZ_TOKEN"
	envChainPostage        = "CONTROLPLANE_CHAIN_POSTAGE_CONTRACT"
	envChainExplorerURL    = "CONTROLPLANE_CHAIN_EXPLORER_URL"
	envChainNativeSymbol   = "CONTROLPLANE_CHAIN_NATIVE_SYMBOL"
	envChainBlockTime      = "CONTROLPLANE_CHAIN_BLOCK_TIME_SECONDS"
	envChainQuoteTTL       = "CONTROLPLANE_CHAIN_QUOTE_TTL"
	envChainGasMarginBPS   = "CONTROLPLANE_CHAIN_GAS_MARGIN_BPS"
	envChainReceiptTimeout = "CONTROLPLANE_CHAIN_RECEIPT_TIMEOUT"
)

// chainEnvNames lists every postage-chain knob so raw environment presence can
// be recorded independently of the parsed (possibly zero) values.
var chainEnvNames = []string{
	envChainID, envChainName, envChainRPCURL, envChainPublicRPCURL, envChainBZZToken, envChainPostage,
	envChainExplorerURL, envChainNativeSymbol, envChainBlockTime, envChainQuoteTTL,
	envChainGasMarginBPS, envChainReceiptTimeout,
}

// SMTP knobs (Phase 4 invite delivery). These deliberately use Mendikot's
// unprefixed names (SMTP_*), per the frozen spec ruling "same env names", so
// the shared STARTTLS sender contract stays portable. The block is
// all-or-absent: an absent block selects manual invite delivery (valid in
// every mode); a present-but-partial block fails startup.
const (
	envSMTPHost     = "SMTP_HOST"
	envSMTPPort     = "SMTP_PORT"
	envSMTPUser     = "SMTP_USER"
	envSMTPFrom     = "SMTP_FROM"
	envSMTPPass     = "SMTP_PASS"
	envSMTPPassFile = "SMTP_PASS_FILE"
)

// smtpEnvNames lists every SMTP knob so raw environment presence can be
// recorded independently of the parsed (possibly zero) values. SMTP_PASS is a
// raw secret (never trimmed), so its presence is recorded separately.
var smtpEnvNames = []string{
	envSMTPHost, envSMTPPort, envSMTPUser, envSMTPFrom, envSMTPPassFile,
}

func rawEnv(name string) string { return os.Getenv(name) }

func trimmedEnv(name string) string { return strings.TrimSpace(os.Getenv(name)) }

// Load reads every CONTROLPLANE_* variable into a ControlPlaneConfig without
// validating it. Callers must run Validate before using the value.
func Load() (*ControlPlaneConfig, error) {
	cfg := &ControlPlaneConfig{
		Mode:                Mode(trimmedEnv(envMode)),
		ListenAddr:          envOr(envListenAddr, defaultListenAddr),
		DBPath:              envOr(envDBPath, defaultDBPath),
		DBLockRoot:          trimmedEnv(envDBLockRoot),
		SessionSecret:       rawEnv(envSessionSecret),
		SessionTTL:          defaultSessionTTL,
		RegistryDomain:      envOr(envRegistryDomain, defaultRegistryDomain),
		ENSSuffix:           rawEnv(envENSSuffix),
		RegistryEd25519Key:  trimmedEnv(envRegistryKey),
		RegistryKeyID:       envOr(envRegistryKeyID, defaultRegistryKeyID),
		MasterKeyFile:       trimmedEnv(envMasterKeyFile),
		ChunkGateways:       trimmedEnv(chunkstore.EnvGateways),
		InternalAddr:        trimmedEnv(envInternalAddr),
		InternalSecretFile:  trimmedEnv(envInternalSecretFile),
		InternalTLSCertFile: envOr(envInternalTLSCert, ""),
		InternalTLSKeyFile:  envOr(envInternalTLSKey, ""),
		TLSTermination:      envOr(envTLSTermination, defaultTLSTermination),
		TLSCertFile:         envOr(envTLSCertFile, ""),
		TLSKeyFile:          envOr(envTLSKeyFile, ""),
		SMTPHost:            trimmedEnv(envSMTPHost),
		SMTPPort:            trimmedEnv(envSMTPPort),
		SMTPUser:            trimmedEnv(envSMTPUser),
		SMTPFrom:            trimmedEnv(envSMTPFrom),
		SMTPPass:            rawEnv(envSMTPPass),
		SMTPPassFile:        trimmedEnv(envSMTPPassFile),
	}

	if raw := strings.TrimSpace(os.Getenv(envSessionTTL)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return nil, fmt.Errorf("CONTROLPLANE_SESSION_TTL is invalid; use a Go duration like %q", "24h")
		}
		cfg.SessionTTL = d
	}

	if raw := trimmedEnv(envMigrateLegacy); raw != "" {
		if raw != "true" {
			// Parsed here so the value is validated in the same place as every
			// other knob, before any file or DB side effect.
			return nil, fmt.Errorf("CONTROLPLANE_MIGRATE_LEGACY_KEYS must be exactly \"true\" to enable legacy feed-key migration, or unset to skip it")
		}
		cfg.LegacyKeyMigration = true
	}

	if err := loadChainConfig(cfg); err != nil {
		return nil, err
	}
	loadSMTPConfig(cfg)

	var err error
	if cfg.ExternalURL, err = parseAbsoluteURL(envExternalURL); err != nil {
		return nil, err
	}

	if raw := trimmedEnv(envTrustedProxies); raw != "" {
		parts := splitCSV(raw)
		for _, p := range parts {
			prefix, perr := netip.ParsePrefix(p)
			if perr != nil {
				return nil, fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES contains an invalid CIDR %q", p)
			}
			cfg.TrustedProxyCIDRs = append(cfg.TrustedProxyCIDRs, prefix)
		}
	}
	return cfg, nil
}

func envOr(name, fallback string) string {
	if v := trimmedEnv(name); v != "" {
		return v
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if v := strings.TrimSpace(p); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// loadChainConfig parses the postage-chain knobs into typed fields. Malformed
// numerics, durations, and addresses are rejected here (before any RPC call);
// missing values are left zero for Validate to reject where required.
func loadChainConfig(cfg *ControlPlaneConfig) error {
	// Record raw presence before parsing: a knob set to a zero value ("0",
	// "0s") is still a present partial block and must not collapse into the
	// absent case.
	for _, name := range chainEnvNames {
		if trimmedEnv(name) != "" {
			cfg.chainBlockPresent = true
			break
		}
	}

	cfg.ChainName = trimmedEnv(envChainName)
	cfg.ChainRPCURL = trimmedEnv(envChainRPCURL)
	cfg.ChainPublicRPCURL = trimmedEnv(envChainPublicRPCURL)
	cfg.ChainExplorerURL = trimmedEnv(envChainExplorerURL)
	cfg.ChainNativeSymbol = trimmedEnv(envChainNativeSymbol)

	if raw := trimmedEnv(envChainID); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("CONTROLPLANE_CHAIN_ID must be a positive integer")
		}
		cfg.ChainID = v
	}
	if raw := trimmedEnv(envChainBlockTime); raw != "" {
		secs, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || secs == 0 || secs > uint64(math.MaxInt64/int64(time.Second)) {
			return fmt.Errorf("CONTROLPLANE_CHAIN_BLOCK_TIME_SECONDS must be a positive integer number of seconds")
		}
		cfg.ChainBlockTime = time.Duration(secs) * time.Second
	}
	if raw := trimmedEnv(envChainGasMarginBPS); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return fmt.Errorf("CONTROLPLANE_CHAIN_GAS_MARGIN_BPS must be an integer in 1-10000")
		}
		cfg.ChainGasMarginBPS = uint32(v)
	}

	var err error
	if cfg.ChainBZZToken, err = parseChainAddress(envChainBZZToken); err != nil {
		return err
	}
	if cfg.ChainPostageContract, err = parseChainAddress(envChainPostage); err != nil {
		return err
	}
	if cfg.ChainQuoteTTL, err = parseChainDuration(envChainQuoteTTL); err != nil {
		return err
	}
	if cfg.ChainReceiptTimeout, err = parseChainDuration(envChainReceiptTimeout); err != nil {
		return err
	}
	return nil
}

func parseChainDuration(name string) (time.Duration, error) {
	raw := trimmedEnv(name)
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s is invalid; use a Go duration like %q", name, "10m")
	}
	return d, nil
}

// parseChainAddress parses a canonical 20-byte hex address. An all-lowercase or
// correctly EIP-55 checksummed value is canonical; a mixed-case value with a
// wrong checksum is rejected. Errors name the variable, never the value.
func parseChainAddress(name string) (common.Address, error) {
	raw := trimmedEnv(name)
	if raw == "" {
		return common.Address{}, nil
	}
	if !common.IsHexAddress(raw) {
		return common.Address{}, fmt.Errorf("%s must be a 0x-prefixed 20-byte hex address", name)
	}
	addr := common.HexToAddress(raw)
	checksummed := addr.Hex() // EIP-55
	if raw != checksummed && raw != strings.ToLower(checksummed) {
		return common.Address{}, fmt.Errorf("%s must be lowercase or EIP-55 checksummed", name)
	}
	return addr, nil
}

// loadSMTPConfig records the raw presence of the SMTP block so a lone
// explicitly set zero-valued knob is still a present partial block. SMTP_PASS
// is a raw secret, so its presence is checked on the untrimmed value.
func loadSMTPConfig(cfg *ControlPlaneConfig) {
	for _, name := range smtpEnvNames {
		if trimmedEnv(name) != "" {
			cfg.smtpBlockPresent = true
			return
		}
	}
	if rawEnv(envSMTPPass) != "" {
		cfg.smtpBlockPresent = true
	}
}

// smtpConfigured reports whether the SMTP block is present. Raw environment
// presence (recorded by Load) marks an explicitly set block present even when
// every parsed value is zero; any nonzero parsed SMTP field also counts, so a
// manually constructed ControlPlaneConfig remains compatible.
func (c *ControlPlaneConfig) smtpConfigured() bool {
	if c.smtpBlockPresent {
		return true
	}
	return c.SMTPHost != "" || c.SMTPPort != "" || c.SMTPUser != "" ||
		c.SMTPFrom != "" || c.SMTPPass != "" || c.SMTPPassFile != ""
}

// SMTPConfigured reports whether email delivery is configured. False means
// manual invite delivery (the absent block is valid in every mode).
func (c *ControlPlaneConfig) SMTPConfigured() bool { return c.smtpConfigured() }

// validateSMTP enforces the all-or-absent SMTP contract. An absent block is
// valid in every mode (manual delivery). A present block must be complete and
// structurally safe: SMTP_HOST and SMTP_USER with no line breaks, a plain
// SMTP_FROM mailbox, SMTP_PORT exactly 587 (STARTTLS), and exactly one of
// SMTP_PASS / SMTP_PASS_FILE. The password value is never echoed. This
// validation is side-effect free; the password FILE content is loaded only at
// construction time (see ReadSMTPPasswordFile).
func (c *ControlPlaneConfig) validateSMTP() error {
	if !c.smtpConfigured() {
		return nil
	}
	if c.SMTPHost == "" {
		return fmt.Errorf("SMTP_HOST is required when SMTP is configured")
	}
	if c.SMTPUser == "" {
		return fmt.Errorf("SMTP_USER is required when SMTP is configured")
	}
	if strings.ContainsAny(c.SMTPHost+c.SMTPUser, "\r\n") {
		return fmt.Errorf("SMTP_HOST and SMTP_USER must not contain line breaks")
	}
	if !IsPlainEmailAddress(c.SMTPFrom) {
		return fmt.Errorf("SMTP_FROM must be a plain email address")
	}
	if c.SMTPPort != "587" {
		return fmt.Errorf("SMTP_PORT must be 587 (STARTTLS)")
	}
	hasPass := c.SMTPPass != ""
	hasPassFile := c.SMTPPassFile != ""
	if hasPass && hasPassFile {
		return fmt.Errorf("exactly one of SMTP_PASS or SMTP_PASS_FILE must be set")
	}
	if !hasPass && !hasPassFile {
		return fmt.Errorf("SMTP_PASS or SMTP_PASS_FILE is required when SMTP is configured")
	}
	return nil
}

// IsPlainEmailAddress accepts a bare mailbox address and rejects display names
// and line breaks so it is safe to use in SMTP envelope and header fields.
func IsPlainEmailAddress(value string) bool {
	if strings.ContainsAny(value, "\r\n") {
		return false
	}
	parsed, err := mail.ParseAddress(value)
	return err == nil && parsed.Address == value
}

// maxSMTPPasswordFileSize bounds a password-file read (4 KiB, mirroring the
// shared sender contract).
const maxSMTPPasswordFileSize int64 = 4 * 1024

// ReadSMTPPasswordFile reads an SMTP password file with bounded size, trims at
// most one trailing newline, and rejects empty, oversized, non-regular,
// swapped-during-open, and group/world-readable secret files. The password
// value is returned to the caller and never logged here.
func ReadSMTPPasswordFile(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", fmt.Errorf("SMTP_PASS_FILE %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("SMTP_PASS_FILE %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open SMTP_PASS_FILE %q: %w", path, err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat SMTP_PASS_FILE %q: %w", path, err)
	}
	if !fi.Mode().IsRegular() || !os.SameFile(info, fi) {
		return "", fmt.Errorf("SMTP_PASS_FILE %q changed during open", path)
	}
	if fi.Size() > maxSMTPPasswordFileSize {
		return "", fmt.Errorf("SMTP_PASS_FILE %q exceeds %d bytes", path, maxSMTPPasswordFileSize)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("SMTP_PASS_FILE %q has insecure group/world permissions", path)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSMTPPasswordFileSize+1))
	if err != nil {
		return "", fmt.Errorf("read SMTP_PASS_FILE %q: %w", path, err)
	}
	if len(data) > int(maxSMTPPasswordFileSize) {
		return "", fmt.Errorf("SMTP_PASS_FILE %q exceeds %d bytes", path, maxSMTPPasswordFileSize)
	}
	if len(data) == 0 {
		return "", fmt.Errorf("SMTP_PASS_FILE %q is empty", path)
	}
	if data[len(data)-1] == '\n' {
		data = data[:len(data)-1]
		if len(data) > 0 && data[len(data)-1] == '\r' {
			data = data[:len(data)-1]
		}
	}
	if len(data) == 0 {
		return "", fmt.Errorf("SMTP_PASS_FILE %q content is empty", path)
	}
	return string(data), nil
}

// parseAbsoluteURL validates and returns an absolute http(s) URL from an env
// value, or nil when the variable is unset/blank. A non-blank value that is
// not a valid absolute HTTP(S) URL is rejected. Never echoes the value.
func parseAbsoluteURL(name string) (*url.URL, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return nil, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("%s is not a valid absolute URL", name)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("%s must be an http or https URL", name)
	}
	return u, nil
}

// Validate verifies the whole configuration matrix. In production it rejects
// every known-insecure or missing setting. Development permits server-local
// laxness (absent external URL) but still requires the crypto primitives the
// running server necessarily needs (registry signing seed, master-key file)
// and rejects malformed structural values that would break startup or
// security invariants in any mode. Validation never logs or returns secret
// material or file paths.
func (c *ControlPlaneConfig) Validate() error {
	if c.Mode != ModeDevelopment && c.Mode != ModeProduction {
		return fmt.Errorf("CONTROLPLANE_MODE must be exactly %q or %q", ModeDevelopment, ModeProduction)
	}
	if err := c.validateListenAddr(); err != nil {
		return err
	}
	if err := c.validateDBPath(); err != nil {
		return err
	}
	if err := c.validateDBLockRoot(); err != nil {
		return err
	}
	if err := c.validateSessionSecret(); err != nil {
		return err
	}
	if c.SessionTTL <= 0 {
		return fmt.Errorf("CONTROLPLANE_SESSION_TTL must be positive")
	}
	if err := c.validateExternalURL(); err != nil {
		return err
	}
	if err := c.validateRegistryDomain(); err != nil {
		return err
	}
	if err := c.validateENSSuffix(); err != nil {
		return err
	}
	if err := c.validateRegistryKey(); err != nil {
		return err
	}
	if err := c.validateRegistryKeyID(); err != nil {
		return err
	}
	if err := c.validateMasterKey(); err != nil {
		return err
	}
	if err := c.validateChunkstore(); err != nil {
		return err
	}
	if err := c.validateInternalFeed(); err != nil {
		return err
	}
	if err := c.validateProxies(); err != nil {
		return err
	}
	if err := c.validateTermination(); err != nil {
		return err
	}
	if err := c.validateChain(); err != nil {
		return err
	}
	if err := c.validateSMTP(); err != nil {
		return err
	}
	return nil
}

// validateListenAddr parses the listen address as host:port (host may be
// empty for all interfaces) and requires a numeric port in the valid range.
func (c *ControlPlaneConfig) validateListenAddr() error {
	if c.ListenAddr == "" {
		return fmt.Errorf("CONTROLPLANE_ADDR must not be empty")
	}
	_, portStr, err := net.SplitHostPort(c.ListenAddr)
	if err != nil {
		return fmt.Errorf("CONTROLPLANE_ADDR must be a host:port address like %q", ":8081")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("CONTROLPLANE_ADDR must carry a numeric port in 1-65535")
	}
	return nil
}

// validateDBPath rejects control characters (including NUL) and malformed
// file: DSN/query forms without opening the database. Opening happens much
// later in startup, strictly after every value has validated.
func (c *ControlPlaneConfig) validateDBPath() error {
	if c.DBPath == "" {
		return fmt.Errorf("CONTROLPLANE_DB_PATH must not be empty")
	}
	for i := 0; i < len(c.DBPath); i++ {
		if c.DBPath[i] < 0x20 || c.DBPath[i] == 0x7f {
			return fmt.Errorf("CONTROLPLANE_DB_PATH must not contain control characters")
		}
	}
	if strings.HasPrefix(c.DBPath, "file:") {
		dsn := strings.TrimPrefix(c.DBPath, "file:")
		if dsn == "" {
			return fmt.Errorf("CONTROLPLANE_DB_PATH file DSN must name a database file")
		}
		if q := strings.IndexByte(dsn, '?'); q >= 0 {
			if _, err := url.ParseQuery(dsn[q+1:]); err != nil {
				return fmt.Errorf("CONTROLPLANE_DB_PATH file DSN has a malformed query")
			}
		}
	}
	return nil
}

// validateDBLockRoot rejects control characters (including NUL) in the optional
// shared lock root. In PRODUCTION the root is required and must not sit under
// the process temp directory: the single-writer invariant depends on a shared
// volume namespace, so production cannot silently fall back to an
// alias-relative sidecar. Development may leave it empty (a documented fallback
// used by tests and single-directory local runs). Whether the directory exists,
// is writable, and shares the database's filesystem is checked fail-closed when
// the database opens, so validation stays side-effect free and never echoes a
// path.
func (c *ControlPlaneConfig) validateDBLockRoot() error {
	for i := 0; i < len(c.DBLockRoot); i++ {
		if c.DBLockRoot[i] < 0x20 || c.DBLockRoot[i] == 0x7f {
			return fmt.Errorf("CONTROLPLANE_DB_LOCK_ROOT must not contain control characters")
		}
	}
	if c.Mode != ModeProduction {
		return nil
	}
	if c.DBLockRoot == "" {
		return fmt.Errorf("CONTROLPLANE_DB_LOCK_ROOT is required in production: name a shared writable directory on the same filesystem as the database")
	}
	tmp := filepath.Clean(os.TempDir())
	root := filepath.Clean(c.DBLockRoot)
	if root == tmp || strings.HasPrefix(root, tmp+string(filepath.Separator)) {
		return fmt.Errorf("CONTROLPLANE_DB_LOCK_ROOT must not be under the process temp directory; use a shared-volume directory on the database filesystem")
	}
	return nil
}

// validateSessionSecret rejects missing, too-short, or placeholder session
// secrets. In production the explicit insecure placeholder AND predictable
// low-entropy values are rejected even if a length check alone would pass, so
// a drifted deployment cannot serve HMAC-signed sessions with a guessable or
// public key. The acceptance contract for production secrets is explicit:
// at least 32 raw bytes, at least 16 distinct byte values, and no short
// repeated period. Operators should use 32 cryptographically random bytes.
// The secret value is never echoed.
func (c *ControlPlaneConfig) validateSessionSecret() error {
	if c.SessionSecret == "" {
		return fmt.Errorf("CONTROLPLANE_TOKEN_SECRET is required and must not be empty")
	}
	if len([]byte(c.SessionSecret)) < minSessionSecretBytes {
		return fmt.Errorf("CONTROLPLANE_TOKEN_SECRET must be at least %d bytes", minSessionSecretBytes)
	}
	if c.Mode == ModeProduction {
		if strings.Contains(c.SessionSecret, insecurePlaceholder) {
			return fmt.Errorf("CONTROLPLANE_TOKEN_SECRET must not use the development placeholder value")
		}
		if weakSessionSecret(c.SessionSecret) {
			return fmt.Errorf("CONTROLPLANE_TOKEN_SECRET is not sufficiently random: use %d random bytes with no repeated pattern", minSessionSecretBytes)
		}
	}
	return nil
}

// weakSessionSecret reports whether a production session secret is
// predictable: fewer than 16 distinct byte values, an exact repeated block of
// any period up to len/2 (including `0123456789abcdef` repeated twice), a
// monotonic/sequential byte sequence, or a known common literal. Raw-byte
// compatibility is preserved in both modes — the value is never trimmed or
// otherwise mutated — but production rejects values that are structurally
// guessable. Ordinary high-entropy random bytes are accepted.
func weakSessionSecret(s string) bool {
	n := len(s)
	if n < minSessionSecretBytes {
		return false // length is guarded separately; a short secret is weak by length
	}
	distinct := make(map[byte]struct{}, n)
	for i := 0; i < n; i++ {
		distinct[s[i]] = struct{}{}
	}
	if len(distinct) < 16 {
		return true
	}
	// An exact repeated block of ANY period p in 1..len/2 covering the whole
	// value is predictable (e.g. a single repeated byte, an abab pattern, or
	// the 16-byte hex-alphabet block `0123456789abcdef` repeated twice).
	for p := 1; p <= n/2; p++ {
		if n%p != 0 {
			continue
		}
		block := s[:p]
		whole := true
		for i := p; i < n; i += p {
			if s[i:i+p] != block {
				whole = false
				break
			}
		}
		if whole {
			return true
		}
	}
	// Monotonic/sequential byte sequences and known common literals are also
	// predictable (real random bytes are effectively never fully sorted).
	if predictableSequence(s) {
		return true
	}
	for _, known := range knownWeakSecrets {
		if s == known {
			return true
		}
	}
	return false
}

// predictableSequence reports whether s is a monotonic/sequential byte run:
// either a constant-delta arithmetic progression or a strictly increasing or
// strictly decreasing sequence. Such values are trivially guessable.
func predictableSequence(s string) bool {
	n := len(s)
	if n < 3 {
		return false
	}
	d := int(s[1]) - int(s[0])
	if d != 0 {
		all := true
		for i := 2; i < n; i++ {
			if int(s[i])-int(s[i-1]) != d {
				all = false
				break
			}
		}
		if all {
			return true
		}
	}
	inc, dec := true, true
	for i := 1; i < n; i++ {
		if s[i] <= s[i-1] {
			inc = false
		}
		if s[i] >= s[i-1] {
			dec = false
		}
	}
	return inc || dec
}

// knownWeakSecrets is a small table of common predictable 32+ byte literals
// that pass the structural guards above but are still recognizable defaults.
var knownWeakSecrets = []string{
	"0123456789abcdef0123456789abcdef",
	"1234567890abcdef1234567890abcdef",
	"0123456789abcdefghijklmnopqrstuv",
	"abcdefghijklmnopqrstuvwxyz0123456789",
	"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
	"abcabcabcabcabcabcabcabcabcabcab",
	"deadbeefdeadbeefdeadbeefdeadbeef",
	"passwordpasswordpasswordpassword",
}

// validateExternalURL enforces the origin-only secure-origin contract:
// absolute http(s), no userinfo, no non-root path, no query, no fragment, and
// canonical host/port. Production requires an https URL (browser origin,
// secure cookies). Development permits an absent URL but, when one is
// configured, it must still satisfy the origin-only rule, and an https URL
// still forces Secure cookies.
func (c *ControlPlaneConfig) validateExternalURL() error {
	if c.ExternalURL == nil {
		if c.Mode == ModeProduction {
			return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL is required in production and must be an absolute https origin")
		}
		return nil
	}
	if c.Mode == ModeProduction && c.ExternalURL.Scheme != "https" {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must use https in production (an http public origin would force insecure cookies)")
	}
	if err := c.externalURLIsOriginOnly(); err != nil {
		return err
	}
	c.SecureCookie = c.ExternalURL.Scheme == "https"
	return nil
}

// externalURLIsOriginOnly rejects userinfo, a non-root path, a query, and a
// fragment so the value is a canonical browser origin (scheme + host[:port]).
func (c *ControlPlaneConfig) externalURLIsOriginOnly() error {
	u := c.ExternalURL
	if u.User != nil {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must not contain userinfo")
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must be an origin with no path")
	}
	if u.RawQuery != "" {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must not contain a query")
	}
	if u.Fragment != "" {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must not contain a fragment")
	}
	if h := u.Hostname(); h == "" {
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must carry a host")
	} else if strings.Contains(h, "%") {
		// An IPv6 zone identifier is local-interface scope only (e.g.
		// [fe80::1%eth0] after decoding %25eth0); it is not a canonical
		// public origin and would leak a host-local scope into the browser
		// Origin we compare against. Accept only zone-free, globally
		// meaningful hosts.
		return fmt.Errorf("CONTROLPLANE_EXTERNAL_URL must not contain an IPv6 zone identifier")
	}
	return nil
}

// validateRegistryDomain enforces the canonical lowercase DNS hostname
// contract: each label 1..63 chars of ASCII letters/digits/hyphens, starting
// and ending with a letter or digit (internal hyphens only), a total length of
// at most 189, no scheme/path/port/wildcard/IP literal/trailing dot, and
// canonical lowercase. Raw bytes are preserved and the lowercased canonical
// value is stored so host construction is unambiguous.
func (c *ControlPlaneConfig) validateRegistryDomain() error {
	raw := strings.TrimSpace(c.RegistryDomain)
	if raw == "" {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must not be empty")
	}
	if net.ParseIP(raw) != nil {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must be a DNS hostname, not an IP address")
	}
	if strings.HasSuffix(raw, ".") {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must not end with a trailing dot")
	}
	if strings.HasPrefix(raw, ".") || strings.Contains(raw, "..") {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must be a bare hostname with non-empty dot-separated labels")
	}
	if strings.ContainsAny(raw, ":/\\@%?#*_= ") {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must be a bare DNS hostname with no scheme, port, or wildcard")
	}
	domain := strings.ToLower(raw)
	// 189 = 253 (max host) - 63 (max slug) - 1 (dot), so every derived host fits.
	if len(domain) > 189 {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must be at most 189 characters")
	}
	for _, label := range strings.Split(domain, ".") {
		if len(label) > 63 {
			return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN labels must each be at most 63 characters")
		}
		if !isDNSAlphaNum(label[0]) || !isDNSAlphaNum(label[len(label)-1]) {
			return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN labels must start and end with a letter or digit")
		}
		for i := 0; i < len(label); i++ {
			ch := label[i]
			if ch == '-' {
				if i == 0 || i == len(label)-1 {
					return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN labels must not begin or end with a hyphen")
				}
				continue
			}
			if !isDNSAlphaNum(ch) {
				return fmt.Errorf("CONTROLPLANE_REGISTRY_DOMAIN must contain only letters, digits, hyphens, and dots")
			}
		}
	}
	c.RegistryDomain = domain
	return nil
}

var ensSuffixPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)

// validateENSSuffix accepts an empty suffix (ENS names disabled) or a
// dotted lowercase name such as "uncloud.eth"; the canonical lowercase value
// is stored so derived ENS names are unambiguous.
func (c *ControlPlaneConfig) validateENSSuffix() error {
	raw := c.ENSSuffix
	if raw == "" {
		return nil
	}
	suffix := strings.ToLower(raw)
	// 189 = 253 (max ENS name) - 63 (max slug) - 1 (dot), so every derived name fits.
	if raw != strings.TrimSpace(raw) || len(suffix) > 189 || !ensSuffixPattern.MatchString(suffix) {
		return fmt.Errorf("CONTROLPLANE_ENS_SUFFIX must be a dotted name such as uncloud.eth")
	}
	c.ENSSuffix = suffix
	return nil
}

// isDNSAlphaNum reports whether b is an ASCII letter or digit.
func isDNSAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

// validateRegistryKey requires the Ed25519 signing seed in EVERY mode — the
// running control plane always needs it to issue registry tokens, so there is
// no development-only optional path. It validates the shape in every mode.
// Errors describe the problem generally and never echo the seed.
func (c *ControlPlaneConfig) validateRegistryKey() error {
	trimmed := strings.TrimSpace(c.RegistryEd25519Key)
	if c.RegistryEd25519Key == "" || trimmed == "" {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_ED25519_KEY is required: set a stable %d-character hex Ed25519 seed", registrySeedHexLen)
	}
	if len(trimmed) != registrySeedHexLen {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_ED25519_KEY must be exactly %d hex characters", registrySeedHexLen)
	}
	if _, err := hex.DecodeString(trimmed); err != nil {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_ED25519_KEY is not valid hex")
	}
	return nil
}

// validateRegistryKeyID enforces a strict safe token shape for the public
// registry key ID: lowercase alphanumerics and internal hyphens, bounded
// length, so it is safe to emit in JWKS and logs.
func (c *ControlPlaneConfig) validateRegistryKeyID() error {
	id := c.RegistryKeyID
	if id == "" {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_KEY_ID must not be empty")
	}
	if len(id) > 64 {
		return fmt.Errorf("CONTROLPLANE_REGISTRY_KEY_ID must be at most 64 characters")
	}
	for i, ch := range id {
		if i == 0 && ch == '-' {
			return fmt.Errorf("CONTROLPLANE_REGISTRY_KEY_ID must not start with a hyphen")
		}
		if !(ch == '-' || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
			return fmt.Errorf("CONTROLPLANE_REGISTRY_KEY_ID must contain only lowercase letters, digits, and hyphens")
		}
	}
	return nil
}

// validateMasterKey requires the master-key file setting in EVERY mode. The
// value is a path and never appears in errors. The running control plane
// always loads the master key before the database so registry feed keys are
// never stored in a development-only unencrypted path.
func (c *ControlPlaneConfig) validateMasterKey() error {
	if c.MasterKeyFile == "" {
		return fmt.Errorf("CONTROLPLANE_MASTER_KEY_FILE is required; startup always loads it before the database")
	}
	return nil
}

// validateChunkstore validates the CHUNKSTORE_GATEWAYS selection: production
// requires at least one gateway (the chunk network is the sole production
// backend), and when set the raw value must parse as a gateway list. Errors are
// data-free: chunkstore.ParseGateways names only positions and never echoes a
// URL, so no gateway value can reach a log line.
func (c *ControlPlaneConfig) validateChunkstore() error {
	if c.ChunkGateways == "" {
		if c.Mode == ModeProduction {
			return fmt.Errorf("%s is required in production; the chunk gateway backend is the sole production backend", chunkstore.EnvGateways)
		}
		return nil
	}
	if _, err := chunkstore.ParseGateways(c.ChunkGateways); err != nil {
		return fmt.Errorf("%s is invalid: %w", chunkstore.EnvGateways, err)
	}
	return nil
}

// validateInternalFeed enforces the fail-closed internal feed-signing
// listener contract as a CONFIG-LOAD/TIME prerequisite, decided before any key
// material is loaded or the database is opened:
//
//   - the internal address and internal secret file must either both be
//     configured or both be absent (no listening without the credential);
//   - the internal listener exists ONLY to serve control-plane feed signing, so
//     it must be configured EXACTLY when the chunk gateway backend is enabled —
//     a chunk-gateway deployment without the internal pair, or an internal
//     pair with no backend, fails startup here, never discovered after the DB
//     opens;
//   - a NON-loopback internal bind requires a paired internal TLS certificate/
//     key (plaintext internal wiring is allowed only on loopback); loopback
//     may use TLS optionally, and a partial TLS cert/key pair is rejected.
func (c *ControlPlaneConfig) validateInternalFeed() error {
	hasAddr := c.InternalAddr != ""
	hasSecret := c.InternalSecretFile != ""
	if hasAddr != hasSecret {
		return fmt.Errorf("CONTROLPLANE_INTERNAL_ADDR and CONTROLPLANE_INTERNAL_SECRET_FILE must be configured together")
	}
	chunkEnabled := c.ChunkGateways != ""
	if chunkEnabled != hasAddr {
		// Feed signing is served ONLY through the internal signer; the
		// internal listener serves ONLY feed signing.
		if chunkEnabled {
			return fmt.Errorf("%s requires CONTROLPLANE_INTERNAL_ADDR and CONTROLPLANE_INTERNAL_SECRET_FILE (control-plane chunk-network feed signing)", chunkstore.EnvGateways)
		}
		return fmt.Errorf("CONTROLPLANE_INTERNAL_ADDR and CONTROLPLANE_INTERNAL_SECRET_FILE require %s (control-plane chunk-network feed signing)", chunkstore.EnvGateways)
	}
	if !hasAddr {
		return nil
	}
	host, portStr, err := net.SplitHostPort(c.InternalAddr)
	if err != nil {
		return fmt.Errorf("CONTROLPLANE_INTERNAL_ADDR must be a host:port address like %q", ":8089")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("CONTROLPLANE_INTERNAL_ADDR must carry a numeric port in 1-65535")
	}
	hasTLSCert, hasTLSKey := c.InternalTLSCertFile != "", c.InternalTLSKeyFile != ""
	if hasTLSCert != hasTLSKey {
		return fmt.Errorf("CONTROLPLANE_INTERNAL_TLS_CERT_FILE and CONTROLPLANE_INTERNAL_TLS_KEY_FILE must be configured together")
	}
	if !hasTLSCert && !isLoopbackHost(host) {
		return fmt.Errorf("CONTROLPLANE_INTERNAL_ADDR must bind a loopback host for plaintext, or configure CONTROLPLANE_INTERNAL_TLS_CERT_FILE / CONTROLPLANE_INTERNAL_TLS_KEY_FILE for a non-loopback internal listener")
	}
	return nil
}

// isLoopbackHost reports whether an internal listener host is loopback
// (localhost resolves to loopback; 127.0.0.0/8 and ::1 are loopback; an empty
// host binds all interfaces and is never treated as loopback).
func isLoopbackHost(host string) bool {
	if host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	h := host
	if len(h) > 1 && h[0] == '[' && h[len(h)-1] == ']' {
		h = h[1 : len(h)-1]
	}
	addr, err := netip.ParseAddr(h)
	if err != nil {
		return false // a DNS name is not provably loopback
	}
	return addr.IsLoopback()
}

// validateProxies parses and canonicalises the trusted-proxy prefix list,
// rejecting duplicates, overlaps, unspecified, and broad unsafe ranges. Only
// explicit, canonical CIDRs may be trusted to supply forwarded client IPs.
func (c *ControlPlaneConfig) validateProxies() error {
	seen := make(map[netip.Prefix]bool, len(c.TrustedProxyCIDRs))
	for _, p := range c.TrustedProxyCIDRs {
		if !p.IsValid() {
			return fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES contains an invalid prefix")
		}
		if p.Addr().IsUnspecified() {
			return fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES must not trust the unspecified address %s", p)
		}
		canonical := p.Masked()
		if canonical != p {
			// Distinguish the exact offending prefix without echoing secrets.
			return fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES requires canonical CIDRs without host bits")
		}
		if seen[canonical] {
			return fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES contains a duplicate prefix")
		}
		for other := range seen {
			if overlaps(canonical, other) {
				return fmt.Errorf("CONTROLPLANE_TRUSTED_PROXIES contains overlapping prefixes")
			}
		}
		seen[canonical] = true
	}
	return nil
}

func overlaps(a, b netip.Prefix) bool {
	if a.Bits() > b.Bits() {
		a, b = b, a
	}
	return a.Contains(b.Addr())
}

// validateTermination ensures the TLS-termination declaration is coherent: a
// trusted-proxy termination must declare trusted proxies and never needs a
// local certificate; a direct termination always requires both TLS certificate
// and private-key file paths (any mode), because a direct server must serve
// TLS and cannot do so without them. Also, an https external URL served
// directly must have a coherent in-process TLS termination, while a
// trusted-proxy termination legitimately terminates https at the proxy.
func (c *ControlPlaneConfig) validateTermination() error {
	switch c.TLSTermination {
	case TLSTermTrustedProxy:
		if len(c.TrustedProxyCIDRs) == 0 {
			return fmt.Errorf("CONTROLPLANE_TLS_TERMINATION=trusted-proxy requires CONTROLPLANE_TRUSTED_PROXIES")
		}
	case TLSTermDirect:
		if c.TLSCertFile == "" || c.TLSKeyFile == "" {
			return fmt.Errorf("CONTROLPLANE_TLS_TERMINATION=direct requires both CONTROLPLANE_TLS_CERT_FILE and CONTROLPLANE_TLS_KEY_FILE")
		}
	default:
		return fmt.Errorf("CONTROLPLANE_TLS_TERMINATION must be %q or %q", TLSTermDirect, TLSTermTrustedProxy)
	}
	return nil
}

// validateChain validates the postage-chain configuration. An entirely absent
// block is valid in BOTH modes for now: the shipped Compose files provide no
// chain block and the chain client is not wired into startup yet. Any partial
// block always fails closed, and a complete block keeps every strict check
// (canonical addresses, positive timings, gas margin in (0, 10000]).
func (c *ControlPlaneConfig) validateChain() error {
	if !c.chainConfigured() {
		return nil
	}
	if c.ChainID == 0 {
		return fmt.Errorf("%s must be a positive integer", envChainID)
	}
	if c.ChainID > uint64(math.MaxInt64) {
		return fmt.Errorf("%s must fit the frozen int64 chain id contract", envChainID)
	}
	if !validChainName(c.ChainName) {
		return fmt.Errorf("%s must be a lowercase alphanumeric/hyphen token", envChainName)
	}
	if err := validateChainURL(envChainRPCURL, c.ChainRPCURL); err != nil {
		return err
	}
	if err := validatePublicChainURL(envChainPublicRPCURL, c.ChainPublicRPCURL); err != nil {
		return err
	}
	if c.ChainBZZToken == (common.Address{}) {
		return fmt.Errorf("%s is required and must be a canonical address", envChainBZZToken)
	}
	if c.ChainPostageContract == (common.Address{}) {
		return fmt.Errorf("%s is required and must be a canonical address", envChainPostage)
	}
	if err := validateChainURL(envChainExplorerURL, c.ChainExplorerURL); err != nil {
		return err
	}
	if !validNativeSymbol(c.ChainNativeSymbol) {
		return fmt.Errorf("%s must be a short alphanumeric token", envChainNativeSymbol)
	}
	if c.ChainBlockTime <= 0 {
		return fmt.Errorf("%s must be positive", envChainBlockTime)
	}
	if c.ChainQuoteTTL <= 0 {
		return fmt.Errorf("%s must be positive", envChainQuoteTTL)
	}
	if c.ChainReceiptTimeout <= 0 {
		return fmt.Errorf("%s must be positive", envChainReceiptTimeout)
	}
	if c.ChainGasMarginBPS == 0 || c.ChainGasMarginBPS > 10_000 {
		return fmt.Errorf("%s must be in (0, 10000] basis points", envChainGasMarginBPS)
	}
	return nil
}

// chainConfigured reports whether the chain block is present. Raw environment
// presence (recorded by Load) marks an explicitly set block present even when
// every parsed value is zero; any nonzero parsed chain field also counts, so a
// manually constructed ControlPlaneConfig remains compatible.
func (c *ControlPlaneConfig) chainConfigured() bool {
	if c.chainBlockPresent {
		return true
	}
	return c.ChainID != 0 || c.ChainName != "" || c.ChainRPCURL != "" || c.ChainPublicRPCURL != "" ||
		c.ChainBZZToken != (common.Address{}) || c.ChainPostageContract != (common.Address{}) ||
		c.ChainExplorerURL != "" || c.ChainNativeSymbol != "" ||
		c.ChainBlockTime != 0 || c.ChainQuoteTTL != 0 || c.ChainGasMarginBPS != 0 ||
		c.ChainReceiptTimeout != 0
}

func validChainName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	if name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' {
			continue
		}
		return false
	}
	return true
}

func validNativeSymbol(sym string) bool {
	if sym == "" || len(sym) > 16 {
		return false
	}
	for i := 0; i < len(sym); i++ {
		ch := sym[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
			continue
		}
		return false
	}
	return true
}

// validateChainURL requires an absolute http(s) URL with a host and no
// userinfo; the value itself is never echoed.
func validateChainURL(name, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%s must be an absolute http(s) URL", name)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("%s must be an http or https URL", name)
	}
	if u.User != nil {
		return fmt.Errorf("%s must not contain userinfo", name)
	}
	if u.Fragment != "" {
		return fmt.Errorf("%s must not contain a fragment", name)
	}
	return nil
}

// validatePublicChainURL applies the common endpoint rules and additionally
// forbids query credentials on the URL emitted to untrusted dashboard clients.
func validatePublicChainURL(name, raw string) error {
	if err := validateChainURL(name, raw); err != nil {
		return err
	}
	u, err := url.Parse(raw)
	if err != nil || u.RawQuery != "" || u.ForceQuery {
		return fmt.Errorf("%s must not contain a query", name)
	}
	return nil
}

// ExternalOrigin returns the scheme+host of the configured external URL, or "".
// It is the only value the control plane compares browser Origins against. The
// host/port are built with net.JoinHostPort / URL semantics so a bracketed
// zone-free IPv6 host keeps its brackets while a scheme-default port is
// dropped (the browser Origin header omits it); the host is never
// hand-constructed, so an invalid host with stray colons cannot be produced.
func (c *ControlPlaneConfig) ExternalOrigin() string {
	if c.ExternalURL == nil {
		return ""
	}
	u := c.ExternalURL
	host := u.Hostname()
	port := u.Port()
	defaultPort := ""
	switch u.Scheme {
	case "http":
		defaultPort = "80"
	case "https":
		defaultPort = "443"
	}
	if port != "" && port != defaultPort {
		// Non-default port: JoinHostPort brackets IPv6 and leaves IPv4/DNS as-is.
		return u.Scheme + "://" + net.JoinHostPort(host, port)
	}
	// No port, or the scheme-default port: emit the bare host. An IPv6 host
	// must keep its brackets, produced by JoinHostPort (the empty port yields
	// "[….]:", whose trailing ':' is the cleared marker, dropped here).
	if strings.Contains(host, ":") {
		return u.Scheme + "://" + strings.TrimSuffix(net.JoinHostPort(host, ""), ":")
	}
	return u.Scheme + "://" + host
}

// IsProduction reports whether the mode is production.
func (c *ControlPlaneConfig) IsProduction() bool { return c.Mode == ModeProduction }
