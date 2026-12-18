package main

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/credential"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/server"
	"github.com/uncloud-registry/registry/internal/stamper"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatal(err)
	}

	comps, err := assembleProductionControlPlane(cfg, defaultDeps())
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Synchronous stamper readiness runs BEFORE the reconciler, the internal
	// listener and the public listener. A readiness failure exits here, before
	// any listener binds or any background traffic starts. The reconciler and
	// the snapshot loop are started only after readiness returns, and both are
	// joined at shutdown so no goroutine outlives main.
	var wg sync.WaitGroup
	startBackground := func() {
		if comps.reconciler != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := comps.reconciler.Run(ctx); err != nil && ctx.Err() == nil {
					log.Printf("control plane reconciler: %v", err)
				}
			}()
		}
		if comps.lifecycle != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := comps.lifecycle.Run(ctx); err != nil && ctx.Err() == nil {
					log.Printf("control plane registry lifecycle: %v", err)
				}
			}()
		}
		if comps.stamperRuntime != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// A normal cancellation is shutdown, not a failure: it is
				// neither logged nor counted.
				if err := comps.stamperRuntime.Run(ctx); err != nil && ctx.Err() == nil {
					log.Printf("control plane snapshot loop: %v", err)
				}
			}()
		}
	}
	var gate readinessGate
	if comps.stamperRuntime != nil {
		gate = comps.stamperRuntime
	}
	// Validate every fallible server option before readiness or either
	// background worker can perform a side effect. The public router is served
	// through the bounded server lifecycle
	// (Task 22): configured read-header/read/write/idle timeouts applied to
	// the http.Server, graceful drain on context cancellation, forced close
	// after the shutdown deadline. Direct TLS termination uses the already
	// parsed certificate — never plaintext, never a deferred file read.
	publicCfg, err := startAfterConfigValidation(ctx, cfg.ListenAddr, gate, startBackground)
	if err != nil {
		log.Fatal(err)
	}
	var publicOpts []server.Option
	if comps.tlsCert != nil {
		tlsConfig := &tls.Config{
			Certificates: []tls.Certificate{*comps.tlsCert},
			MinVersion:   tls.VersionTLS12,
		}
		publicOpts = append(publicOpts, server.WithTLSConfig(tlsConfig))
		log.Printf("control plane serving TLS (direct) on %s", cfg.ListenAddr)
	} else {
		// Trusted-proxy termination: a trusted reverse proxy terminates TLS
		// and forwards to this internal plaintext listener.
		log.Printf("control plane serving internal HTTP behind trusted proxy on %s", cfg.ListenAddr)
	}

	// The internal feed-signing listener is served on its own dedicated
	// socket, separate from the public router, so it can never inherit the
	// public browser CSRF/session assumptions. It runs through the same
	// bounded lifecycle with its fixed strict timeouts, and is stopped
	// gracefully with the process; a serve failure here aborts the whole
	// process with a nonzero exit (never log-and-continue), while a forced
	// close during shutdown is logged and joined without cutting the public
	// drain short.
	var internalDone chan struct{}
	if comps.internalHandler != nil && comps.internalAddr != "" {
		internalCfg := server.Config{
			Address:           comps.internalAddr,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			ShutdownTimeout:   publicCfg.ShutdownTimeout,
			MaxHeaderBytes:    64 * 1024,
		}
		var internalOpts []server.Option
		mode := "plaintext"
		if comps.internalTLS != nil {
			tlsConfig := &tls.Config{
				Certificates: []tls.Certificate{*comps.internalTLS},
				MinVersion:   tls.VersionTLS12,
			}
			internalOpts = append(internalOpts, server.WithTLSConfig(tlsConfig))
			mode = "TLS"
		}
		log.Printf("control plane internal feed signer (%s) listening on %s", mode, comps.internalAddr)
		internalDone = make(chan struct{})
		go func() {
			defer close(internalDone)
			if err := server.Run(ctx, internalCfg, comps.internalHandler, internalOpts...); err != nil {
				if ctx.Err() != nil {
					// Shutdown path: a forced-close deadline is a degraded but
					// complete shutdown; log it and let the graceful exit
					// finish instead of aborting mid-drain.
					log.Printf("control plane internal feed signer shutdown: %v", err)
					return
				}
				log.Fatal(err)
			}
		}()
	}

	if err := server.Run(ctx, publicCfg, comps.handler, publicOpts...); err != nil {
		log.Fatal(err)
	}

	// Graceful join: stop the reconciler and the snapshot loop and wait for
	// both to exit, and wait for the internal feed-signing listener to finish
	// its own drain so no server socket or worker outlives main.
	stop()
	wg.Wait()
	if internalDone != nil {
		<-internalDone
	}
	if comps.chunk != nil {
		if c, ok := comps.chunk.gateways.(io.Closer); ok {
			_ = c.Close()
		}
	}
}

// readinessGate is the synchronous startup contract main depends on: Start
// runs to completion (success or failure) before any listener or background
// loop starts. *controlplane.StamperRuntime satisfies it.
type readinessGate interface {
	Start(ctx context.Context) error
}

// startAfterReadiness runs the synchronous readiness gate to completion and
// only then invokes startBackground, so a listener or background loop the
// caller starts after this returns can never run before readiness. A nil gate
// (no-backend mode) skips straight to startBackground. A readiness
// failure returns immediately and startBackground never runs.
func startAfterReadiness(ctx context.Context, gate readinessGate, startBackground func()) error {
	if gate != nil {
		if err := gate.Start(ctx); err != nil {
			return err
		}
	}
	if startBackground != nil {
		startBackground()
	}
	return nil
}

// startAfterConfigValidation validates the remaining fallible server
// configuration before stamper readiness or background workers can run.
func startAfterConfigValidation(ctx context.Context, addr string, gate readinessGate, startBackground func()) (server.Config, error) {
	cfg, err := controlPlaneServerConfig(addr)
	if err != nil {
		return server.Config{}, err
	}
	if err := startAfterReadiness(ctx, gate, startBackground); err != nil {
		return server.Config{}, err
	}
	return cfg, nil
}

// ---------------------------------------------------------------------------
// Task 22: bounded dependency client and bounded server lifecycle config.
// ---------------------------------------------------------------------------

// Dependency-client deadlines for the control plane's one outbound HTTP
// client (chunk gateway adapters and the feed updater/signer): bounded
// connect/TLS-handshake/response-header/idle transport plus an overall
// per-request Timeout, never the bare http.DefaultClient. depRequestTimeout
// exceeds the chunk store's internal 30s per-request context deadlines so
// those stay authoritative and keep their context.DeadlineExceeded signal.
const (
	depConnectTimeout        = 10 * time.Second
	depTLSHandshakeTimeout   = 10 * time.Second
	depResponseHeaderTimeout = 30 * time.Second
	depIdleConnTimeout       = 90 * time.Second
	depRequestTimeout        = 60 * time.Second
)

// buildDependencyHTTPClient constructs THE bounded HTTP client for this
// process, built once and injected into every dependency adapter (never the bare
// http.DefaultClient). The standard transport is cloned so Proxy and other Go
// defaults are preserved.
func buildDependencyHTTPClient() *http.Client {
	base := http.DefaultTransport.(*http.Transport).Clone()
	base.DialContext = (&net.Dialer{Timeout: depConnectTimeout, KeepAlive: 30 * time.Second}).DialContext
	base.TLSHandshakeTimeout = depTLSHandshakeTimeout
	base.ResponseHeaderTimeout = depResponseHeaderTimeout
	base.IdleConnTimeout = depIdleConnTimeout
	return &http.Client{Transport: base, Timeout: depRequestTimeout}
}

// Control-plane public server lifecycle defaults. These bound the browser/
// API router: small JSON/HTML exchanges, so every timeout is positive and
// strict; each is overridable with a CONTROLPLANE_*_TIMEOUT env. The internal
// feed-signing listener keeps its own fixed strict timeouts.
const (
	defaultControlPlaneReadHeaderTimeout = 5 * time.Second
	defaultControlPlaneReadTimeout       = 15 * time.Second
	defaultControlPlaneWriteTimeout      = 30 * time.Second
	defaultControlPlaneIdleTimeout       = 2 * time.Minute
	defaultControlPlaneShutdownTimeout   = 5 * time.Second
)

const (
	envControlPlaneReadHeaderTimeout = "CONTROLPLANE_READ_HEADER_TIMEOUT"
	envControlPlaneReadTimeout       = "CONTROLPLANE_READ_TIMEOUT"
	envControlPlaneWriteTimeout      = "CONTROLPLANE_WRITE_TIMEOUT"
	envControlPlaneIdleTimeout       = "CONTROLPLANE_IDLE_TIMEOUT"
	envControlPlaneShutdownTimeout   = "CONTROLPLANE_SHUTDOWN_TIMEOUT"
)

// controlPlaneServerConfig builds the bounded public-server configuration from
// strict env parsing: malformed or non-positive values fail closed with a
// data-free error naming only the variable, before any listener opens.
func controlPlaneServerConfig(addr string) (server.Config, error) {
	readHeader, err := serverTimeoutFromEnv(envControlPlaneReadHeaderTimeout, defaultControlPlaneReadHeaderTimeout)
	if err != nil {
		return server.Config{}, err
	}
	read, err := serverTimeoutFromEnv(envControlPlaneReadTimeout, defaultControlPlaneReadTimeout)
	if err != nil {
		return server.Config{}, err
	}
	write, err := serverTimeoutFromEnv(envControlPlaneWriteTimeout, defaultControlPlaneWriteTimeout)
	if err != nil {
		return server.Config{}, err
	}
	idle, err := serverTimeoutFromEnv(envControlPlaneIdleTimeout, defaultControlPlaneIdleTimeout)
	if err != nil {
		return server.Config{}, err
	}
	shutdown, err := serverTimeoutFromEnv(envControlPlaneShutdownTimeout, defaultControlPlaneShutdownTimeout)
	if err != nil {
		return server.Config{}, err
	}
	return server.Config{
		Address:           addr,
		ReadHeaderTimeout: readHeader,
		ReadTimeout:       read,
		WriteTimeout:      write,
		IdleTimeout:       idle,
		ShutdownTimeout:   shutdown,
	}, nil
}

// serverTimeoutFromEnv parses an optional duration env value strictly: an
// unset variable yields def, a malformed or non-positive value fails closed.
func serverTimeoutFromEnv(name string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration", name)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return d, nil
}

// controlPlaneDeps captures every external side-effect the startup assembler
// performs, so tests can inject spies that prove invalid values cause zero
// file, DB, or listening side effects before startup fails.
type controlPlaneDeps struct {
	newSessionManager      func(secret, issuer, audience string) (*auth.SessionTokenManager, error)
	loadMasterKey          func(path string) (*controlplane.FeedKeyCipher, error)
	parseRegistrySeed      func(seedHex string) (ed25519.PrivateKey, error)
	newRegistryIssuer      func(priv ed25519.PrivateKey, issuer, keyID string) (*auth.RegistryTokenIssuer, error)
	loadTLSKeyPair         func(certFile, keyFile string) (tls.Certificate, error)
	loadInternalTLSKeyPair func(certFile, keyFile string) (tls.Certificate, error)
	openStore              func(dbPath, lockRoot string) (*controlplane.Store, error)
	loadInternalSecret     func(path string) ([]byte, error)
	readSMTPPasswordFile   func(path string) (string, error)
	newSMTPSender          func(host, port, username, password, from string) (*controlplane.SMTPSender, error)
	newChainClient         func(chainpkg.Config, *http.Client) (*chainpkg.Client, error)
	dependencyHTTPClient   func() *http.Client
}

func defaultDeps() controlPlaneDeps {
	return controlPlaneDeps{
		newSessionManager: auth.NewSessionTokenManager,
		loadMasterKey:     controlplane.LoadMasterKeyFile,
		parseRegistrySeed: parseRegistrySeedHex,
		newRegistryIssuer: func(priv ed25519.PrivateKey, issuer, keyID string) (*auth.RegistryTokenIssuer, error) {
			return auth.NewRegistryTokenIssuer(priv, issuer, keyID)
		},
		loadTLSKeyPair:         credential.LoadTLSKeyPair,
		loadInternalTLSKeyPair: credential.LoadTLSKeyPair,
		openStore:              controlplane.OpenSQLiteWithLockRoot,
		loadInternalSecret:     credential.LoadSecretFile,
		readSMTPPasswordFile:   config.ReadSMTPPasswordFile,
		newSMTPSender:          controlplane.NewSMTPSender,
		newChainClient:         chainpkg.NewClientWithHTTPClient,
		dependencyHTTPClient:   buildDependencyHTTPClient,
	}
}

// controlPlaneComponents is the fully assembled, validated control plane.
type controlPlaneComponents struct {
	handler http.Handler
	// tlsCert is non-nil exactly when termination is direct and TLS must be
	// served with this preloaded certificate. It is parsed before the DB opens.
	tlsCert *tls.Certificate
	// reconciler, when non-nil, owns the provisioning outbox worker loop. It
	// is created only when a Publisher (documents+feeds+read-back) is
	// configured. Nil means no external publication is wired and no reconciler
	// runs.
	reconciler *controlplane.Reconciler
	// lifecycle, when non-nil, owns the user-funded purchase worker loop.
	lifecycle *controlplane.LifecycleWorker
	// internalHandler, when non-nil, is the constrained internal feed-signing
	// server served on its own dedicated listener (internalAddr), so it can
	// never inherit the public router's browser CSRF/session assumptions.
	internalHandler http.Handler
	internalAddr    string
	// internalTLS, when non-nil, is the already-parsed certificate for the
	// internal feed-signing listener (non-loopback internal binds require TLS).
	// It is loaded and validated BEFORE the database opens.
	internalTLS *tls.Certificate
	// stampGate is the SINGLE shared write gate created for this store (the
	// same instance installed on store.WriteGate and handed to the stamper
	// service); it is nil when no chunk backend / guarded stamper is wired.
	// Kept for tests to assert the wiring; production code does not read it
	// after setup.
	stampGate sync.Locker
	// stamperRuntime is the chunk-mode synchronous readiness and snapshot-loop
	// coordinator. It is nil in no-backend mode, which never uses the local
	// HTTP stamp service.
	stamperRuntime *controlplane.StamperRuntime
	// chunk is non-nil exactly when CHUNKSTORE_GATEWAYS selects the chunk
	// backend. It carries the assembled components so tests can prove the
	// single-stamper and single-feed-updater invariants; production code does
	// not read it after setup.
	chunk *chunkComponents
	// service is the assembled control-plane service. It is retained for
	// startup wiring tests; production code reaches it only through handler.
	service *controlplane.Service
}

// buildChainExecutor constructs the persisted chain executor for a configured
// postage chain. It performs no network access, signing, broadcast, or spend:
// chain.NewClient dials lazily and the signer only constructs when called.
func buildChainExecutor(cfg *config.ControlPlaneConfig, store *controlplane.Store, service *controlplane.Service, newClient func(chainpkg.Config, *http.Client) (*chainpkg.Client, error), httpClient *http.Client) (*controlplane.ChainExecutor, *chainpkg.Client, error) {
	if cfg.ChainRPCURL == "" {
		return nil, nil, nil
	}
	rpcURL, err := url.Parse(cfg.ChainRPCURL)
	if err != nil {
		return nil, nil, errors.New("chain configuration: invalid rpc url")
	}
	explorerURL, err := url.Parse(cfg.ChainExplorerURL)
	if err != nil {
		return nil, nil, errors.New("chain configuration: invalid explorer url")
	}
	client, err := newClient(chainpkg.Config{
		ChainID:         cfg.ChainID,
		Name:            cfg.ChainName,
		RPCURL:          rpcURL,
		BZZToken:        cfg.ChainBZZToken,
		PostageContract: cfg.ChainPostageContract,
		ExplorerURL:     explorerURL,
		NativeSymbol:    cfg.ChainNativeSymbol,
		BlockTime:       cfg.ChainBlockTime,
		QuoteTTL:        cfg.ChainQuoteTTL,
		GasMarginBPS:    cfg.ChainGasMarginBPS,
		ReceiptTimeout:  cfg.ChainReceiptTimeout,
	}, httpClient)
	if err != nil {
		return nil, nil, err
	}
	transactions, err := controlplane.NewPostageTransactions(controlplane.ChainTransactionConfig{
		ChainID:         new(big.Int).SetUint64(cfg.ChainID),
		BZZToken:        cfg.ChainBZZToken,
		PostageContract: cfg.ChainPostageContract,
	})
	if err != nil {
		return nil, nil, err
	}
	exec, err := controlplane.NewChainExecutor(store, service, transactions, client, controlplane.ChainExecutorConfig{
		ChainID:         cfg.ChainID,
		BZZToken:        cfg.ChainBZZToken,
		PostageContract: cfg.ChainPostageContract,
		BatchCreated:    client,
		GasMarginBPS:    cfg.ChainGasMarginBPS,
	})
	if err != nil {
		return nil, nil, err
	}
	return exec, client, nil
}

// assembleProductionControlPlane is the one production control-plane graph
// constructor. main and the assembly acceptance tests use this exact helper;
// keeping the graph here prevents a second, test-shaped graph from drifting
// from the process that is actually served.
//
// It assembles every component strictly in dependency order:
// session manager → master-key file → registry seed → TLS keypair (direct) →
// database → service → optional legacy migration → publisher → HTTP handler.
// Every invalid value returns an error BEFORE the database is opened (the only
// persistent side effect), so a misconfiguration never touches storage or
// listens. Errors contain no secret material and no file paths.
func assembleProductionControlPlane(cfg *config.ControlPlaneConfig, deps controlPlaneDeps) (*controlPlaneComponents, error) {
	if deps.newSessionManager == nil || deps.loadMasterKey == nil || deps.parseRegistrySeed == nil ||
		deps.newRegistryIssuer == nil || deps.loadTLSKeyPair == nil || deps.loadInternalTLSKeyPair == nil ||
		deps.openStore == nil || deps.loadInternalSecret == nil || deps.readSMTPPasswordFile == nil ||
		deps.newSMTPSender == nil || deps.newChainClient == nil || deps.dependencyHTTPClient == nil {
		return nil, errors.New("startup dependencies must be fully supplied")
	}

	tokens, err := deps.newSessionManager(cfg.SessionSecret, auth.DefaultSessionIssuer, auth.DefaultSessionAudience)
	if err != nil {
		return nil, err
	}

	// The master-key file is required in every mode and always loaded before
	// the database — there is no development-only plaintext feed-key path.
	feedKeyCipher, err := deps.loadMasterKey(cfg.MasterKeyFile)
	if err != nil {
		return nil, err
	}

	// The internal feed-signing credential is loaded and validated BEFORE the
	// database opens (Task 8 ordering: every secret and config value is
	// settled before any SQLite side effect). It is mounted from a secure file
	// and never supplied directly in env/flags/JSON. The local byte copy is
	// wiped after the internal server is constructed.
	var internalSecret []byte
	if cfg.InternalSecretFile != "" {
		internalSecret, err = deps.loadInternalSecret(cfg.InternalSecretFile)
		if err != nil {
			return nil, err
		}
		if err := credential.ValidateSecret(internalSecret); err != nil {
			return nil, err
		}
	}

	// A non-loopback internal feed-signing listener requires TLS (config
	// validation enforces the prerequisite); the cert/key pair is loaded and
	// validated BEFORE the database opens, so a malformed pair can never touch
	// SQLite. Errors are data-free.
	var internalTLS *tls.Certificate
	if cfg.InternalTLSCertFile != "" {
		cert, err := deps.loadInternalTLSKeyPair(cfg.InternalTLSCertFile, cfg.InternalTLSKeyFile)
		if err != nil {
			return nil, errors.New("failed to load the internal TLS certificate and private key pair")
		}
		internalTLS = &cert
	}

	registryPriv, err := deps.parseRegistrySeed(cfg.RegistryEd25519Key)
	if err != nil {
		return nil, err
	}
	registryTokens, err := deps.newRegistryIssuer(registryPriv, auth.RegistryIssuer, cfg.RegistryKeyID)
	if err != nil {
		return nil, err
	}

	// Direct termination: parse the TLS keypair now, before any DB side
	// effect. trusted-proxy termination does not need a local certificate.
	var tlsCert *tls.Certificate
	if cfg.TLSTermination == config.TLSTermDirect {
		cert, err := deps.loadTLSKeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			// Data-free: never leak the certificate/key file paths.
			return nil, errors.New("failed to load the TLS certificate and private key pair")
		}
		tlsCert = &cert
	}

	// SMTP invite delivery is resolved strictly BEFORE the database opens so a
	// bad password file or a sender construction failure causes zero persistent
	// side effects, and a configured email mode can never silently degrade to
	// manual delivery. The emailed accept link requires a canonical external
	// origin, so a configured SMTP block without one fails closed here. The
	// external origin is derived from the already-validated canonical origin
	// (scheme+host only), so no trailing slash or path is ever concatenated.
	var mailer controlplane.InviteMailer
	var externalOrigin *url.URL
	origin := cfg.ExternalOrigin()
	if origin != "" {
		externalOrigin, err = url.Parse(origin)
		if err != nil {
			return nil, errors.New("external URL must have a canonical origin")
		}
	}
	if cfg.SMTPConfigured() {
		if externalOrigin == nil {
			return nil, errors.New("SMTP invite delivery requires a canonical external origin (set CONTROLPLANE_EXTERNAL_URL)")
		}
		password := cfg.SMTPPass
		if cfg.SMTPPassFile != "" {
			password, err = deps.readSMTPPasswordFile(cfg.SMTPPassFile)
			if err != nil {
				// Data-free: never echo the password-file path or content.
				return nil, errors.New("failed to read the SMTP password file")
			}
		}
		var sender *controlplane.SMTPSender
		sender, err = deps.newSMTPSender(cfg.SMTPHost, cfg.SMTPPort, cfg.SMTPUser, password, cfg.SMTPFrom)
		if err != nil {
			return nil, err
		}
		mailer = sender
	}

	store, err := deps.openStore(cfg.DBPath, cfg.DBLockRoot)
	if err != nil {
		return nil, err
	}
	// The opened store owns this process's database lock and is the only
	// persistent side effect of assembly. It MUST be closed on every later
	// failure so the process-lifetime lock is released; on success the store is
	// kept open for the process lifetime and this deferred close is disarmed.
	releaseStore := true
	defer func() {
		if releaseStore {
			_ = store.Close()
		}
	}()

	service := &controlplane.Service{
		Store:          store,
		Tokens:         tokens,
		RegistryTokens: registryTokens,
		RegistryDomain: cfg.RegistryDomain,
		ENSSuffix:      cfg.ENSSuffix,
		FeedKeys:       feedKeyCipher,
		SessionTTL:     cfg.SessionTTL,
		Mailer:         mailer,
		ExternalURL:    externalOrigin,
	}

	// Construction-only chain execution wiring: when the postage-chain block is
	// configured, assemble the durable executor over the existing bounded
	// JSON-RPC client and pinned ABI signer. No worker starts and no endpoint
	// is exposed; lifecycle tasks call the executor explicitly.
	chainExecutor, chainClient, err := buildChainExecutor(cfg, store, service, deps.newChainClient, deps.dependencyHTTPClient())
	if err != nil {
		return nil, err
	}
	service.ChainExecutor = chainExecutor
	var chainQuotes *controlplane.ChainQuoteSource
	if chainClient != nil {
		service.Postage = chainClient
		service.Funding = chainClient
		chainQuotes = controlplane.NewChainQuoteSource(chainClient, cfg.ChainBZZToken, cfg.ChainPostageContract, cfg.ChainBlockTime, cfg.ChainQuoteTTL, cfg.ChainGasMarginBPS)
		service.Quotes = chainQuotes
		service.TopUpQuotes = chainQuotes
		service.BlockTime = cfg.ChainBlockTime
	}

	// Legacy plaintext feed keys are read and encrypted ONLY under the
	// validated explicit opt-in (CONTROLPLANE_MIGRATE_LEGACY_KEYS=true, already
	// parsed into the config before any file or DB work).
	if cfg.LegacyKeyMigration {
		if _, err := service.MigrateLegacyFeedKeys(context.Background()); err != nil {
			return nil, err
		}
	}

	// The chunk-network backend is the sole production backend: when
	// CHUNKSTORE_GATEWAYS is configured, wireChunkBackend builds the ONE shared
	// stamper.Service + WriteGate for this database, the feed updater, the
	// Publisher and the FeedSigner, all before any reconciler or listener
	// starts. With no gateway configured the control plane still serves auth and
	// persistence but publishes no policy feeds.
	var chunk *chunkComponents
	if cfg.ChunkGateways != "" {
		c, err := wireChunkBackend(cfg, store, service)
		if err != nil {
			return nil, err
		}
		chunk = c
		service.RepoIndex = c.repoIndex
		service.Stamps = c.stamps
	}
	if err := validateStorageServiceWiring(service, chainClient, chunk); err != nil {
		return nil, err
	}

	// Task 23 telemetry: ONE instrumentation instance (the publication-queue
	// gauges source is the Service's own OutboxStats) and the JSON request
	// logger, wired onto the public router. The internal feed-signing
	// listener intentionally gets NO request telemetry: it is a
	// machine-to-machine side channel and stays as thin as it is today. The
	// same logger and instrumentation feed the snapshot loop's fixed error
	// reporter, so a stamp failure is observable without a request.
	metrics := observability.New()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// Chunk mode builds exactly ONE Snapshotter over the one Service and sink.
	// The runtime owns synchronous readiness and the one snapshot loop; its
	// OnError reporter is never nil and is data-free (fixed log + no-label
	// metric). The no-backend mode has no local stamper and so no
	// runtime.
	if chunk != nil {
		rt, err := controlplane.NewStamperRuntime(chunk.stamps, chunk.snapshot, store, chunk.maxTail, stamper.SnapshotOptions{
			OnError: controlplane.SnapshotLoopOnError(logger, metrics),
		})
		if err != nil {
			return nil, fmt.Errorf("build stamper runtime: %w", err)
		}
		chunk.runtime = rt
	}

	if err := metrics.RegisterOutbox(service); err != nil {
		return nil, fmt.Errorf("register outbox metrics source: %w", err)
	}
	handler := controlplane.NewHTTPServerWithConfig(service, auth.SubjectResolver{Tokens: tokens}, cfg)
	if hs, ok := handler.(*controlplane.HTTPServer); ok {
		hs.Metrics = metrics
		hs.Logger = logger
		hs.EnableDashboard()
	}

	comps := &controlPlaneComponents{handler: handler, tlsCert: tlsCert, chunk: chunk, service: service}
	if chunk != nil {
		comps.stamperRuntime = chunk.runtime
	}
	// Wire the provisioning reconciler against the validated, already-open
	// store and the configured chunk object store / feed updater / feed
	// resolver. Construction fails closed: a Publisher missing read-back
	// capability aborts startup rather than running a worker that could mark
	// unverified jobs complete. The reconciler opens no database and performs
	// no I/O at construction.
	if service.Publisher != nil && service.Publisher.Documents != nil && service.Publisher.Feeds != nil && service.Publisher.FeedsReader != nil {
		r, err := service.NewReconciler()
		if err != nil {
			return nil, err
		}
		comps.reconciler = r
	}
	// The lifecycle worker purchases the one batch a registry identity may
	// ever own, then leaves publication to the reconciler. It is wired only
	// when the chain executor, the chunk publisher/read-back path, and the
	// quote/funding readers exist; otherwise creation would strand in
	// awaiting_funds or publishing.
	if chainExecutor != nil && chainClient != nil && comps.reconciler != nil {
		worker, err := controlplane.NewLifecycleWorker(store, chainExecutor, chainQuotes, chainClient, controlplane.LifecycleWorkerConfig{})
		if err != nil {
			return nil, err
		}
		comps.lifecycle = worker
		service.LifecycleProvisioningAvailable = true
	}

	// The internal feed signer signs repository-state feed commits for the
	// registry data plane and is served on its own dedicated listener. It is
	// wired exactly when the chunk-network backend is configured, and it
	// depends on that backend's feed updater/resolver plus the pre-validated
	// internal secret. Both CONTROLPLANE_INTERNAL_ADDR and the secret file must
	// be present, or startup fails closed before any listener binds.
	if chunk != nil {
		// Config validation has already required the internal addr + secret
		// pair when feed signing is enabled, so this is a defensive guard only.
		if cfg.InternalAddr == "" || len(internalSecret) == 0 {
			return nil, errors.New("control-plane chunk-network feed signing requires CONTROLPLANE_INTERNAL_ADDR and CONTROLPLANE_INTERNAL_SECRET_FILE")
		}
		signer := chunk.signer
		internal, err := controlplane.NewInternalFeedServer(signer, &controlplane.PublicationBinder{Store: store}, internalSecret, nil)
		if err != nil {
			return nil, err
		}

		// The internal stamps route is installed with the guarded chunk
		// stamper: there is exactly ONE stamper.Service per database, and it is
		// the chunk one.
		internal.Stamps = chunk.stamps
		comps.stampGate = chunk.gate

		for i := range internalSecret {
			internalSecret[i] = 0
		}
		comps.internalHandler = internal
		comps.internalAddr = cfg.InternalAddr
		comps.internalTLS = internalTLS
	}
	// Assembly succeeded: keep the store (and its database lock) open for the
	// process lifetime.
	releaseStore = false
	return comps, nil
}

// prepareControlPlane remains a narrow compatibility wrapper for the
// startup-order tests. It is deliberately not a second assembly path.
func prepareControlPlane(cfg *config.ControlPlaneConfig, deps controlPlaneDeps) (*controlPlaneComponents, error) {
	return assembleProductionControlPlane(cfg, deps)
}

// validateStorageServiceWiring fails startup on a partially wired storage
// service. A configured chain must expose every reader and quote source an
// explicit purchase/top-up needs, and chunk mode must install the exact ONE
// repo-index/stamper instances it assembled.
func validateStorageServiceWiring(service *controlplane.Service, chainClient *chainpkg.Client, chunk *chunkComponents) error {
	if service == nil {
		return errors.New("storage wiring: service is required")
	}
	if chainClient != nil {
		if service.ChainExecutor == nil || service.Postage == nil || service.Funding == nil ||
			service.Quotes == nil || service.TopUpQuotes == nil || service.BlockTime <= 0 {
			return errors.New("storage wiring: configured chain is only partially wired")
		}
	} else if service.ChainExecutor != nil || service.Postage != nil || service.Funding != nil ||
		service.Quotes != nil || service.TopUpQuotes != nil || service.BlockTime > 0 {
		return errors.New("storage wiring: chain lifecycle dependencies have no configured chain")
	}
	if chunk != nil {
		if chunk.repoIndex == nil || chunk.stamps == nil || service.RepoIndex != chunk.repoIndex || service.Stamps != chunk.stamps {
			return errors.New("storage wiring: chunk backend is only partially wired")
		}
	} else if service.RepoIndex != nil || service.Stamps != nil {
		return errors.New("storage wiring: chunk lifecycle dependencies have no configured backend")
	}
	return nil
}

func envOrDefault(name string, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

// envRequiredSecret returns the value of a required environment variable,
// failing loudly if it is missing or empty. Used for secrets that must never
// have a default.
func envRequiredSecret(name string) (string, error) {
	value := os.Getenv(name)
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("%s is required and must not be empty", name)
	}
	return value, nil
}

// masterKeyFileFromEnv resolves the required CONTROLPLANE_MASTER_KEY_FILE
// path. The value is preserved byte-for-byte (whitespace is a legitimate part
// of a path); only blank values are rejected, and the error names the variable
// never its value, so no path material reaches logs.
func masterKeyFileFromEnv() (string, error) {
	return envRequiredSecret("CONTROLPLANE_MASTER_KEY_FILE")
}

// parseRegistrySeedHex decodes an Ed25519 signing seed from a 64-char hex
// string into a private key. It fails closed on missing, malformed, or
// wrong-length input and never returns or logs the seed value itself.
func parseRegistrySeedHex(seedHex string) (ed25519.PrivateKey, error) {
	seedHex = strings.TrimSpace(seedHex)
	if seedHex == "" {
		return nil, errors.New("CONTROLPLANE_REGISTRY_ED25519_KEY is required: set a stable 64-character hex Ed25519 seed")
	}
	seed, err := hex.DecodeString(seedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("CONTROLPLANE_REGISTRY_ED25519_KEY must be exactly %d hex characters", ed25519.SeedSize*2)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}
