package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/credential"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/policy"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/registryassembly"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/server"
	"github.com/uncloud-registry/registry/internal/staging"
)

func main() {
	addr := envOrDefault("REGISTRY_ADDR", ":8080")
	// The bounded server configuration is validated BEFORE any security-
	// sensitive config or durable side effect: a malformed timeout must fail
	// startup before the handler (and its staging store) is constructed.
	srvCfg, err := registryServerConfig(addr)
	if err != nil {
		log.Fatal(err)
	}
	handler, err := buildHandler()
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("registry listening on %s", addr)
	// The server lifecycle owns the listener and the graceful shutdown: on
	// signal it drains in-flight requests (bounded by the configured
	// ShutdownTimeout) and THEN runs this cleanup, which closes the durable
	// staging (spool root + SQLite) — joining the Task 18 staging cleanup
	// worker first (the handler's Close cancels and joins the loop before
	// releasing the shared store), so no cleanup pass can race the close.
	closeHandler := func() error { return nil }
	if c, ok := handler.(io.Closer); ok {
		closeHandler = c.Close
	}
	if err := server.Run(ctx, srvCfg, handler, server.WithCleanup(closeHandler)); err != nil {
		log.Fatal(err)
	}
}

func buildHandler() (http.Handler, error) {
	switch envOrDefault("REGISTRY_BACKEND", "memory") {
	case "memory":
		return buildMemoryHandler()
	case "chunk":
		return buildProductionChunkHandler()
	default:
		return nil, fmt.Errorf("unsupported REGISTRY_BACKEND %q", os.Getenv("REGISTRY_BACKEND"))
	}
}

func buildMemoryHandler() (http.Handler, error) {
	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	authRealm := envOrDefault("REGISTRY_AUTH_REALM", "https://auth.uncloud-registry.com/token")
	authenticator, err := buildAuthenticator()
	if err != nil {
		return nil, err
	}
	metrics, logger := buildTelemetry()
	store := staging.NewMemoryStore()
	if err := metrics.RegisterStaging(store); err != nil {
		return nil, fmt.Errorf("register staging metrics source: %w", err)
	}

	handler := registry.NewHandler(
		resolve.RegistryResolver{
			Registries: resolve.StaticRegistryIdentityResolver{Hosts: map[string]resolve.RegistryIdentity{}},
			Docs:       docs,
			Feeds:      feeds,
		},
		docs,
		docs,
		policy.PullAuthorizer{Policies: policy.AuthPolicyResolver{Docs: docs, Feeds: feeds}},
		policy.PushAuthorizer{
			AuthPolicies:  policy.AuthPolicyResolver{Docs: docs, Feeds: feeds},
			StampPolicies: policy.StampPolicyResolver{Docs: docs, Feeds: feeds},
		},
		authenticator,
		store,
		publish.Publisher{
			Builder: publish.DefaultBuilder{},
			Objects: docs,
			Feeds:   feeds,
		},
		nil,
		authRealm,
	)
	// Task 23 telemetry: the request middleware and the operational endpoints
	// (/livez, /readyz, /metrics) come from the handler itself.
	if rh, ok := handler.(*registry.Handler); ok {
		rh.Metrics = metrics
		rh.Logger = logger
		rh.PingChallenge = envOrDefault("REGISTRY_PING_CHALLENGE", "") == "true"
	}
	return handler, nil
}

// buildTelemetry constructs the process's OBSERVABILITY surface: one
// instrumentation instance (registered at most once — the /metrics registry
// is a fresh instance per process) and the JSON request logger. The logger
// emits only the bounded request vocabulary; no handler ever writes request
// bodies, tokens, digests, refs, or identifiers into it.
func buildTelemetry() (*observability.Instrumentation, *slog.Logger) {
	metrics := observability.New()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return metrics, logger
}

// buildStagingService constructs the durable Task 15 staging service from a
// fully validated RegistryConfig, applies the atomic quota + stream buffer,
// and returns it as the registry-facing RegistryStore together with its
// /metrics stats source (the same concrete service). It is only called AFTER
// every security-sensitive configuration and credential has validated, so an
// invalid config can never open a database or sidecar.
func buildStagingService(rc config.RegistryConfig) (staging.RegistryStore, observability.StagingStatsSource, error) {
	svc, err := staging.NewService(context.Background(), rc.StagingRoot, rc.StagingDB)
	if err != nil {
		return nil, nil, err
	}
	svc.SetLimits(staging.Limits{
		MaxUploadBytes:       rc.MaxUploadBytes,
		MaxRepositoryBytes:   rc.MaxRepositoryBytes,
		MaxTotalStagingBytes: rc.MaxTotalStagingBytes,
	})
	svc.SetStreamBuffer(rc.StreamBufferBytes)
	return svc, svc, nil
}

// stagingServiceConstructor builds the durable Task 15 staging service from a
// fully validated RegistryConfig and returns it as the registry-facing
// RegistryStore together with its /metrics stats source. It is a narrow,
// package-level seam so a test can observe the service an injected wrapper
// returns without altering production behavior.
type stagingServiceConstructor func(config.RegistryConfig) (staging.RegistryStore, observability.StagingStatsSource, error)

// releaseStaging releases a staging service that a failed startup opened but
// never handed to the handler. Production releases the concrete durable service
// through io.Closer (closing the spool descriptor and the pinned SQLite
// connections). It is deliberately NOT injectable: it is fixed inside the
// shared production constructor so the entrypoint cannot diverge from the
// release the test proves. A test observes release by having the staging-
// constructor seam return a close-recording wrapper around the real service;
// releaseStaging then closes that wrapper (recording) which delegates to the
// real service.
func releaseStaging(store staging.RegistryStore) {
	if ic, ok := store.(io.Closer); ok {
		_ = ic.Close()
	}
}

// buildChunkHandler builds the production chunk-gateway handler using the real
// durable staging service constructor.
func buildChunkHandler() (http.Handler, error) {
	return buildProductionChunkHandler()
}

// buildProductionChunkHandler is the single production chunk-mode assembly
// used by main and the production-assembly acceptance test. Keeping this
// constructor package-level lets the test exercise the exact handler graph
// main serves without reproducing it with test-only wiring.
func buildProductionChunkHandler() (http.Handler, error) {
	return buildChunkHandlerWithStaging(buildStagingService)
}

// buildChunkHandlerWithStaging is the production constructor with ONLY the
// staging service constructor injected (a narrow seam so a test can wrap the
// real service and observe release). The startup-failure release hook is FIXED
// (releaseStaging), never injected, so mutating the production entrypoint
// cannot bypass the release the test asserts. Production always passes
// buildStagingService, so behavior is unchanged; tests pass an observing
// wrapper (see TestBuildChunkHandlerClosesStagingOnLaterConfigFailure).
func buildChunkHandlerWithStaging(newStaging stagingServiceConstructor) (http.Handler, error) {
	// REGISTRY_BACKEND=chunk selects the chunk-gateway production backend, which
	// requires at least one configured gateway. Fail closed BEFORE any
	// listener/client when CHUNKSTORE_GATEWAYS is absent (including
	// whitespace-only).
	if !chunkBackendConfigured() {
		return nil, fmt.Errorf("CHUNKSTORE_GATEWAYS is required when REGISTRY_BACKEND=chunk")
	}
	// Task 23 telemetry is process-global: one instrumentation instance and
	// one JSON request logger, wired to the handler and the cleanup loop.
	metrics, logger := buildTelemetry()
	// Task 22: ONE bounded dependency client is constructed for this process
	// and injected into every control-plane/registry adapter — never the bare
	// http.DefaultClient (its zero timeouts would let a stalled dependency
	// block a request forever).
	depClient := buildDependencyHTTPClient()
	// Repository-state commits go exclusively through the control plane's
	// internal feed signer. The registry process NEVER holds or accepts the
	// feed-owner signing key: no feed-owner private key is read here, and there
	// is no local signer. Fail closed if the control-plane URL or the shared
	// internal credential is not configured, and require an unambiguous
	// control-plane RegistryID for every resolved host.
	//
	// The connection is loaded BEFORE the storage backend because the write path
	// reuses the SAME origin, credential and bounded client the feed
	// committer/binder use.
	var (
		cpURL          string
		internalSecret []byte
		cpHTTPClient   *http.Client
		cpErr          error
	)
	cpURL, internalSecret, cpHTTPClient, cpErr = loadControlPlaneClientConfig()
	// Storage backend: the chunk-gateway backend (see newChunkBackend for the
	// read layering it wires).
	backend, err := newChunkBackend(chunkControlPlane{url: cpURL, secret: internalSecret, client: cpHTTPClient})
	if err != nil {
		return nil, err
	}
	docs := backend.docs
	objects := backend.objects
	feeds := backend.feeds
	authRealm := envOrDefault("REGISTRY_AUTH_REALM", "https://auth.uncloud-registry.com/token")
	authenticator, err := buildAuthenticator()
	if err != nil {
		return nil, err
	}
	// Control-plane configuration errors surface HERE, after the backend and
	// the authenticator, preserving the original wiring's side-effect order.
	if cpErr != nil {
		return nil, cpErr
	}

	// The controlplane resolution mode needs the same control-plane origin,
	// credential, and bounded client the committer/binder use. Build the
	// resolver after they are loaded so the three control-plane clients can
	// never drift onto different origins or credentials.
	registryResolver, err := buildRegistryIdentityResolver(depClient, cpURL, internalSecret, cpHTTPClient)
	if err != nil {
		return nil, err
	}
	if err := requireRegistryIDs(registryResolver); err != nil {
		return nil, err
	}

	committer := &publish.ControlPlaneCommitter{
		BaseURL:    cpURL,
		Secret:     internalSecret,
		HTTPClient: cpHTTPClient,
	}
	binder := &publish.ControlPlaneOperationBinder{
		BaseURL:    cpURL,
		Secret:     internalSecret,
		HTTPClient: cpHTTPClient,
	}

	// Durable bounded uploads (Task 16): the staging config is validated
	// BEFORE any database is opened or any listener exposed, and the durable
	// Task 15 service enforces the atomic per-upload/repo/total quotas inside
	// BEGIN IMMEDIATE transactions.
	stageCfg, err := config.LoadRegistryConfig()
	if err != nil {
		return nil, fmt.Errorf("registry staging config: %w", err)
	}
	stageStore, stageStats, err := newStaging(stageCfg)
	if err != nil {
		return nil, fmt.Errorf("staging service: %w", err)
	}
	// A subsequent constructor/config failure AFTER the durable service has been
	// opened must release it (closing the spool + SQLite). Guard every error
	// return below so a failed startup never leaks an open staging service;
	// once the handler owns the store (wrapped in cancelOnCloseStore) the
	// handler's Close is the sole owner and this deferred close is disabled.
	stageOwnedByHandler := false
	defer func() {
		if !stageOwnedByHandler {
			releaseStaging(stageStore)
		}
	}()

	// Shared production resolver used by both the handler and the cleanup's
	// committed-repository-state provider (so cleanup never unpins a blob a
	// committed publication still references).
	resolver := resolve.RegistryResolver{
		Registries: registryResolver,
		Docs:       docs,
		Feeds:      feeds,
	}

	// Task 18: bounded periodic cleanup of expired staging. The cleanup removes
	// expired staging entries; on the chunk backend its unpin step is a no-op
	// (chunk content lives until its postage batch expires). It refuses to
	// unpin or remove any blob still referenced by committed repository state.
	// The loop honors context cancellation. The staging store handed to the
	// handler is wrapped so that closing the handler cancels the loop BEFORE
	// the underlying staging service (spool + SQLite) is released.
	//
	// Cleanup is gated to STATIC resolution only (dynamic-resolution option 2):
	// the committed-state guard needs the full static identity list up front,
	// which controlplane resolution cannot enumerate at startup. Under
	// controlplane resolution the loop is NOT started — staged uploads still
	// expire via the upload-time checks, but the periodic reaper is off.
	if _, isStatic := registryResolver.(resolve.StaticRegistryIdentityResolver); isStatic && backend.cleanupEnabled {
		// Validate the cheap, config-driven cleanup settings FIRST, before
		// constructing the cleanup over the durable staging service. This keeps
		// startup failures deterministic and, in particular, lets a bad
		// REGISTRY_CLEANUP_BATCH/INTERVAL fail closed BEFORE the concrete
		// staging service is threaded into the cleanup — so the startup-failure
		// release guard still runs on the opened service (and a test can observe
		// it through the staging-constructor seam).
		interval, err := cleanupIntervalFromEnv()
		if err != nil {
			return nil, err
		}
		batch, err := cleanupBatchFromEnv()
		if err != nil {
			return nil, err
		}
		cleanup, err := buildCleanup(stageStore, objects, resolver)
		if err != nil {
			return nil, fmt.Errorf("staging cleanup: %w", err)
		}
		cleanupCtx, cancelCleanup := context.WithCancel(context.Background())
		cleanupDone := runCleanupLoop(cleanupCtx, cleanup, interval, batch, func(res staging.CleanupResult, passErr error) {
			if metrics != nil {
				if passErr != nil {
					metrics.ObserveCleanupPass(false)
					return
				}
				metrics.ObserveCleanupPass(true)
				metrics.ObserveCleanupResult(res.Examined, res.Expired, res.Removed, res.Unpinned, res.Failed)
			}
		})
		closeSvc := func() error { return nil }
		if ic, ok := stageStore.(io.Closer); ok {
			closeSvc = ic.Close
		}
		stageStore = &cancelOnCloseStore{RegistryStore: stageStore, cancel: cancelCleanup, done: cleanupDone, close: func() error {
			err1 := closeSvc()
			var err2 error
			if backend.close != nil {
				err2 = backend.close()
			}
			return errors.Join(err1, err2)
		}}
	} else if backend.close != nil {
		closeSvc := func() error { return nil }
		if ic, ok := stageStore.(io.Closer); ok {
			closeSvc = ic.Close
		}
		stageStore = &cancelOnCloseStore{RegistryStore: stageStore, close: func() error {
			err1 := closeSvc()
			err2 := backend.close()
			return errors.Join(err1, err2)
		}}
	}

	assembled, err := registryassembly.Assemble(registryassembly.Config{
		Resolver:       resolver,
		Objects:        objects,
		Uploader:       objects,
		PullAuthorizer: policy.PullAuthorizer{Policies: policy.AuthPolicyResolver{Docs: docs, Feeds: feeds}},
		PushAuthorizer: policy.PushAuthorizer{AuthPolicies: policy.AuthPolicyResolver{Docs: docs, Feeds: feeds}, StampPolicies: policy.StampPolicyResolver{Docs: docs, Feeds: feeds}},
		Authenticator:  authenticator,
		Staging:        stageStore,
		Publisher:      publish.Publisher{Builder: publish.DefaultBuilder{}, Objects: objects, Commits: committer},
		Preflight:      binder,
		AuthRealm:      authRealm,
		MaxUploadBytes: stageCfg.MaxUploadBytes,
		SessionTTL:     stageCfg.UploadTTL,
		Metrics:        metrics,
		Logger:         logger,
		BeeProbe:       backend.probe,
	})
	if err != nil {
		return nil, err
	}
	handler := assembled.Handler
	rh := handler
	rh.PingChallenge = envOrDefault("REGISTRY_PING_CHALLENGE", "") == "true"
	// Task 23 telemetry + readiness wiring: the request middleware, the
	// operational endpoints, the staged-bytes/sessions gauges (durable
	// staging source), and the storage readiness probe (the passive
	// gateway-health check in chunk mode).
	if err := metrics.RegisterStaging(stageStats); err != nil {
		return nil, fmt.Errorf("register staging metrics source: %w", err)
	}
	// The handler now owns the (cancelOnCloseStore-wrapped) staging store via
	// its Close; disable the startup-failure deferred close.
	stageOwnedByHandler = true
	return handler, nil
}

// ---------------------------------------------------------------------------
// Task 18: periodic staging cleanup wiring.
// ---------------------------------------------------------------------------

// registryIdentities extracts the static host -> RegistryIdentity map as a
// slice. The staging cleanup requires exactly such a static map (see
// requireRegistryIDs); anything else cannot scope a repo to a feed owner and
// fails closed.
func registryIdentities(r resolve.RegistryIdentityResolver) ([]resolve.RegistryIdentity, error) {
	static, ok := r.(resolve.StaticRegistryIdentityResolver)
	if !ok {
		return nil, errors.New("staging cleanup requires a static registry identity map")
	}
	ids := make([]resolve.RegistryIdentity, 0, len(static.Hosts))
	for _, id := range static.Hosts {
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, errors.New("staging cleanup requires at least one mapped registry identity")
	}
	return ids, nil
}

// buildCleanup constructs the staging Cleanup over the durable service held by
// stageStore, unpinning through the chunk object store and gating eligibility on
// the committed repository state so a published blob is never unpinned.
func buildCleanup(stageStore staging.RegistryStore, unpin staging.Unpinner, resolver resolve.RegistryResolver) (*staging.Cleanup, error) {
	identities, err := registryIdentities(resolver.Registries)
	if err != nil {
		return nil, err
	}
	committed := &committedRefProvider{resolver: resolver, identities: identities}
	return staging.NewCleanup(stageStore, unpin, committed)
}

// Env knobs for the periodic cleanup loop.
const (
	envCleanupInterval      = "REGISTRY_CLEANUP_INTERVAL"
	envCleanupBatch         = "REGISTRY_CLEANUP_BATCH"
	defaultCleanupInterval  = 5 * time.Minute
	defaultCleanupBatchSize = 100
	// maxCleanupBatchSize is the documented finite upper bound on a per-pass
	// cleanup batch. A single pass is a tightly-bounded, non-overlapping unit
	// of work and the periodic loop is the only writer, so unbounded values
	// serve no purpose and would only enlarge the shutdown-join window (and the
	// per-pass committed-state revalidation cost). Any configured batch above
	// this fails closed rather than being silently clamped.
	maxCleanupBatchSize = 10000
	// cleanupShutdownTimeout bounds the graceful shutdown join: after
	// cancelling the loop, the handler Close waits up to this long for an
	// in-flight cleanup pass to finish before releasing the staging store, so
	// the SQLite/spool close can never race a pass that is mid-transaction.
)

// cleanupShutdownTimeout bounds the graceful shutdown join: after cancelling
// the loop, the handler Close waits up to this long for an in-flight cleanup
// pass to finish before releasing the staging store, so the SQLite/spool close
// can never race a pass that is mid-transaction. A worker that exceeds the
// bound is NOT conceded: Close returns a shutdown error WITHOUT releasing the
// shared staging resources, and a later Close retries the join. Declared as a
// var so tests may shrink the window (exactly 5s in production).
var cleanupShutdownTimeout = 5 * time.Second

// errCleanupWorkerBusy is the shutdown error returned when the cleanup worker
// is still running past the join deadline — the shared staging store is left
// open (never closed under an in-flight pass) for a retried Close.
var errCleanupWorkerBusy = errors.New("staging cleanup worker still running during shutdown")

// cleanupIntervalFromEnv reads the cleanup loop interval (a positive duration)
// strictly; an unset value uses the default and a malformed value fails closed.
func cleanupIntervalFromEnv() (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(envCleanupInterval))
	if raw == "" {
		return defaultCleanupInterval, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", envCleanupInterval)
	}
	return d, nil
}

// cleanupBatchFromEnv reads the per-pass candidate batch bound strictly: an
// unset value uses the default, a positive value within the documented finite
// maximum is honored, and a non-positive or over-the-maximum value FAILS
// CLOSED (never silently clamped, never read as a default).
func cleanupBatchFromEnv() (int, error) {
	raw := strings.TrimSpace(os.Getenv(envCleanupBatch))
	if raw == "" {
		return defaultCleanupBatchSize, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", envCleanupBatch)
	}
	if n > maxCleanupBatchSize {
		return 0, fmt.Errorf("%s must not exceed %d", envCleanupBatch, maxCleanupBatchSize)
	}
	return n, nil
}

// cleanupPassAbortedClass is the FIXED (data-free) classification the periodic
// cleanup loop logs when a pass fails closed (a committed-state provider
// failure or other dependency error). The raw error is never written to the
// log: an error chain may accrue data-free wrapping, and a fixed classification
// guarantees a future data-bearing leaf can never reach the logs.
const cleanupPassAbortedClass = "staging cleanup: pass aborted (committed-state or dependency failure)"

// runCleanupLoop runs one bounded cleanup pass per interval until ctx is
// canceled. It logs the per-class COUNTS only when work was examined, and on a
// failed pass logs only the FIXED cleanupPassAbortedClass classification —
// never the raw error (the cleanup is data-free end to end). It is safe to
// call once per process. It returns a channel closed exactly when the loop
// goroutine has fully exited (no pass is still in flight), so a caller can
// cancel and JOIN the loop before releasing the underlying staging store.
// An optional observer receives every pass result (or the pass error) for
// metrics; it is invoked with a zero value only for nil passes.
func runCleanupLoop(ctx context.Context, cleanup *staging.Cleanup, interval time.Duration, batch int, observe ...func(res staging.CleanupResult, passErr error)) <-chan struct{} {
	done := make(chan struct{})
	if cleanup == nil {
		close(done)
		return done
	}
	observer := func(staging.CleanupResult, error) {}
	if len(observe) > 0 && observe[0] != nil {
		observer = observe[0]
	}
	if interval <= 0 {
		interval = defaultCleanupInterval
	}
	if batch <= 0 {
		batch = defaultCleanupBatchSize
	}
	if batch > maxCleanupBatchSize {
		batch = maxCleanupBatchSize
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				res, err := cleanup.RunOnce(ctx, time.Now(), batch)
				observer(res, err)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					log.Print(cleanupPassAbortedClass)
					continue
				}
				if res.Examined > 0 {
					log.Printf("staging cleanup: examined=%d expired=%d removed=%d unpinned=%d failed=%d",
						res.Examined, res.Expired, res.Removed, res.Unpinned, res.Failed)
				}
			}
		}
	}()
	return done
}

// cancelOnCloseStore wraps the durable staging store so that closing the
// handler (registry.Handler.Close closes h.Staging when it is an io.Closer)
// cancels the periodic cleanup loop and then JOINS it (bounded) BEFORE the
// underlying staging service (spool + database) is released. Cancellation
// alone is not a work-completion signal: a pass already mid-transaction keeps
// running until it observes ctx — so the close waits on the loop's done
// channel (up to cleanupShutdownTimeout) to ensure no in-flight pass races the
// SQLite/spool teardown. If the worker does not exit within the deadline the
// close FAILS CLOSED: it returns errCleanupWorkerBusy WITHOUT releasing the
// shared staging resources, so a pathological/uncooperative pass can never be
// force-closed underneath; a retried Close re-joins and releases once the
// worker yields. The registry-facing RegistryStore contract is otherwise
// unchanged.
type cancelOnCloseStore struct {
	staging.RegistryStore
	cancel func()
	done   <-chan struct{}
	close  func() error
}

func (s *cancelOnCloseStore) Close() error {
	if s.cancel != nil {
		s.cancel()
	}
	// Join the cleanup loop: a canceled context does not mean a pass has
	// finished, and releasing the store while one is mid-SQL would be unsafe.
	if s.done != nil {
		timer := time.NewTimer(cleanupShutdownTimeout)
		defer timer.Stop()
		select {
		case <-s.done:
			// The worker has fully exited: it is now safe to release the
			// shared staging store (spool + SQLite) underneath it.
		case <-timer.C:
			// The worker did NOT exit within the join deadline. NEVER concede
			// and close the shared staging resources while it may still be
			// touching them: return a shutdown error so the caller retries
			// Close once the worker yields. Close is retry-safe — this call
			// performs no release, and a later Close re-joins.
			return errCleanupWorkerBusy
		}
	}
	if s.close != nil {
		return s.close()
	}
	return nil
}

// loadControlPlaneClientConfig loads the shared control-plane connection used
// by the feed committer/binder, the dynamic registry-identity resolver and the
// chunk-mode HTTP stamp client, so none of them can drift onto different
// origins or credentials. It fails closed on a missing URL or credential file,
// exactly as the original wiring always has; the CALLER decides when to
// surface the error so the storage backend still validates its own config
// first. Errors never include the URL or secret.
func loadControlPlaneClientConfig() (string, []byte, *http.Client, error) {
	cpURL := strings.TrimSpace(os.Getenv("CONTROLPLANE_URL"))
	if cpURL == "" {
		return "", nil, nil, fmt.Errorf("CONTROLPLANE_URL is required when REGISTRY_BACKEND=chunk (repository feed commits are signed by the control plane)")
	}
	secretPath, err := envRequired("CONTROLPLANE_INTERNAL_SECRET_FILE")
	if err != nil {
		return "", nil, nil, fmt.Errorf("registry-to-control-plane credential: %w", err)
	}
	internalSecret, err := credential.LoadSecretFile(secretPath)
	if err != nil {
		return "", nil, nil, err
	}
	if err := credential.ValidateSecret(internalSecret); err != nil {
		return "", nil, nil, err
	}
	cpHTTPClient, err := buildControlPlaneHTTPClient(cpURL)
	if err != nil {
		return "", nil, nil, err
	}
	return cpURL, internalSecret, cpHTTPClient, nil
}

// buildControlPlaneHTTPClient builds the DEDICATED HTTP client the registry
// uses to reach the control-plane internal feed-signing listener. It NEVER
// mutates the process-global http.DefaultTransport: a private self-hosted
// control plane is reached over an https URL authenticated by a PRIVATE CA
// bundle, loaded and validated BEFORE the registry listener starts.
//
// The origin itself is validated by publish.ParseControlPlaneOrigin — the SAME
// validator the request-time committer uses — so the two call sites cannot
// drift: plaintext http is allowed only for a loopback host, and userinfo, path
// (beyond "/"), query, fragment, and malformed/scoped forms are all rejected.
//
// TLS trust is strictly controlled:
//   - Plaintext http (provably loopback after origin validation) requires NO
//     trust mode; if either CONTROLPLANE_CA_BUNDLE_FILE or
//     CONTROLPLANE_USE_SYSTEM_ROOTS is set, startup FAILS rather than
//     silently ignoring an HTTPS-only trust setting on a plaintext origin.
//   - An https control-plane URL requires EXACTLY ONE explicit trust mode: a
//     non-empty CONTROLPLANE_CA_BUNDLE_FILE, XOR CONTROLPLANE_USE_SYSTEM_ROOTS=1.
//     Missing BOTH fails startup (never silently falling back to the process
//     root pool); having BOTH fails startup (never silently preferring one).
//     CONTROLPLANE_USE_SYSTEM_ROOTS accepts only "1", "0", or unset — any other
//     value (e.g. "true", "yes") fails startup rather than being read as false.
//
// For an https origin the TLS config carries a dedicated transport clone, the
// chosen root pool, MinVersion TLS1.2, and ServerName pinned from the exact
// origin host (defeats host spoofing). Errors carry no URL/data/path content.
func buildControlPlaneHTTPClient(cpURL string) (*http.Client, error) {
	origin, err := publish.ParseControlPlaneOrigin(cpURL)
	if err != nil {
		return nil, fmt.Errorf("CONTROLPLANE_URL: %w", err)
	}

	base := http.DefaultTransport.(*http.Transport).Clone()
	// The control-plane client carries the SAME bounded deadlines as every
	// other dependency client in this process (connect/TLS-handshake/
	// response-header/idle plus an overall per-request timeout), so a stalled
	// control plane can never block a registry operation forever.
	applyDependencyTimeouts(base)

	caBundle := strings.TrimSpace(os.Getenv("CONTROLPLANE_CA_BUNDLE_FILE"))
	useSystemRoots, boolErr := parseSystemRootsEnv()
	if boolErr != nil {
		return nil, boolErr
	}

	if !origin.IsHTTPS() {
		// Provably loopback after origin validation. A CA bundle or system-roots
		// trust setting is MEANINGLESS on plaintext http: fail startup rather
		// than silently ignore an operator's HTTPS-only trust configuration.
		if caBundle != "" || useSystemRoots {
			return nil, errors.New("CONTROLPLANE_CA_BUNDLE_FILE and CONTROLPLANE_USE_SYSTEM_ROOTS are HTTPS-only settings and are rejected on a plaintext http control-plane URL")
		}
		return &http.Client{Transport: base, Timeout: depRequestTimeout}, nil
	}

	// An https origin requires EXACTLY ONE explicit trust mode.
	if caBundle != "" && useSystemRoots {
		return nil, errors.New("CONTROLPLANE_CA_BUNDLE_FILE and CONTROLPLANE_USE_SYSTEM_ROOTS are mutually exclusive: an https control-plane URL requires exactly one explicit trust mode")
	}
	if caBundle == "" && !useSystemRoots {
		return nil, errors.New("the https control-plane URL requires exactly one explicit trust mode: set CONTROLPLANE_CA_BUNDLE_FILE or CONTROLPLANE_USE_SYSTEM_ROOTS=1")
	}

	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: origin.Hostname(), // from the EXACT origin host, never from SNI spoofing
	}
	switch {
	case caBundle != "":
		pool, err := credential.LoadCACertPool(caBundle)
		if err != nil {
			return nil, err
		}
		tlsConfig.RootCAs = pool
	default:
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			return nil, errors.New("failed to load the system root CA pool")
		}
		tlsConfig.RootCAs = pool
	}
	base.TLSClientConfig = tlsConfig
	return &http.Client{Transport: base, Timeout: depRequestTimeout}, nil
}

// parseSystemRootsEnv reads CONTROLPLANE_USE_SYSTEM_ROOTS into a strict boolean.
// Only "1", "0", or an unset value are accepted; any other form (e.g. "true",
// "yes", "on") fails closed rather than being silently read as false, so an
// operator typo can never silently disable explicit system-roots trust.
func parseSystemRootsEnv() (bool, error) {
	switch strings.TrimSpace(os.Getenv("CONTROLPLANE_USE_SYSTEM_ROOTS")) {
	case "", "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, errors.New("CONTROLPLANE_USE_SYSTEM_ROOTS must be 1, 0, or unset")
	}
}

// requireRegistryIDs fails closed unless every host the registry resolver can
// serve resolves to an unambiguous positive control-plane RegistryID. Chunk
// feed commits are routed by RegistryID; silently assigning or defaulting an ID
// would route a commit to the wrong registry. Multi-host static mappings remain
// supported (each host carries its own ID); ENS resolution (which yields only a
// feed-owner, never a control-plane RegistryID) is therefore rejected in chunk backend mode.
func requireRegistryIDs(resolver resolve.RegistryIdentityResolver) error {
	switch resolver.(type) {
	case publish.ControlPlaneRegistryIdentityResolver:
		// Dynamic resolution: the control plane is the single source of truth
		// for host → (owner, RegistryID). The ID is authoritative at resolve
		// time, so there is nothing to pre-validate here — the resolver rejects
		// a non-positive ID when it decodes the response.
		return nil
	case resolve.StaticRegistryIdentityResolver:
		static := resolver.(resolve.StaticRegistryIdentityResolver)
		for host, identity := range static.Hosts {
			if identity.RegistryID <= 0 {
				return fmt.Errorf("chunk-backend repository feed commands require a positive registryID for host %q; configure REGISTRY_ID_MAP", host)
			}
		}
		if len(static.Hosts) == 0 {
			return fmt.Errorf("chunk-backend repository feed commits require at least one host mapped to a registryID (REGISTRY_ID_MAP)")
		}
		return nil
	default:
		return fmt.Errorf("chunk-backend repository feed commits require an explicit host→registryID map (REGISTRY_ID_MAP); resolution mode must be static or controlplane")
	}
}

// ---------------------------------------------------------------------------
// Task 22: bounded dependency clients and bounded server lifecycle config.
// ---------------------------------------------------------------------------

// Dependency-client deadlines shared by EVERY outbound dependency client this
// process builds (chunk gateway adapters, ENS RPC, and the control-plane
// signer client): connect/TLS-handshake/response-header/idle transport bounds
// plus an overall per-request Timeout. depRequestTimeout deliberately EXCEEDS
// the per-request context deadlines the chunk store imposes internally (30s),
// so those deadlines stay authoritative and keep their
// context.DeadlineExceeded signal; paths without an internal deadline are
// bounded by the transport response-header timeout and Timeout instead.
const (
	depConnectTimeout        = 10 * time.Second
	depTLSHandshakeTimeout   = 10 * time.Second
	depResponseHeaderTimeout = 30 * time.Second
	depIdleConnTimeout       = 90 * time.Second
	depRequestTimeout        = 60 * time.Second
)

// buildDependencyHTTPClient constructs THE bounded HTTP client for this
// process, used by every chunk gateway and ENS adapter (and as the base for the
// control-plane client). It is built ONCE per process — never the bare
// http.DefaultClient, whose zero timeouts would let a stalled dependency block
// a request forever. The standard transport is cloned so Proxy and other Go
// defaults are preserved.
func buildDependencyHTTPClient() *http.Client {
	base := http.DefaultTransport.(*http.Transport).Clone()
	applyDependencyTimeouts(base)
	return &http.Client{Transport: base, Timeout: depRequestTimeout}
}

// applyDependencyTimeouts sets the bounded transport deadlines on an already
// cloned transport.
func applyDependencyTimeouts(t *http.Transport) {
	t.DialContext = (&net.Dialer{Timeout: depConnectTimeout, KeepAlive: 30 * time.Second}).DialContext
	t.TLSHandshakeTimeout = depTLSHandshakeTimeout
	t.ResponseHeaderTimeout = depResponseHeaderTimeout
	t.IdleConnTimeout = depIdleConnTimeout
}

// Registry server lifecycle defaults. Read and Write timeouts default to ZERO
// (Go's no-deadline semantics) deliberately: registry blob uploads and
// downloads stream for minutes on slow links, and bodies are bounded by the
// staging quotas and verified descriptor sizes rather than a wall-clock
// deadline; ReadHeaderTimeout, IdleTimeout, and ShutdownTimeout stay bounded
// and positive. Every value is overridable with a REGISTRY_*_TIMEOUT env.
const (
	defaultRegistryReadHeaderTimeout = 5 * time.Second
	defaultRegistryReadTimeout       = 0
	defaultRegistryWriteTimeout      = 0
	defaultRegistryIdleTimeout       = 2 * time.Minute
	defaultRegistryShutdownTimeout   = 30 * time.Second
)

const (
	envRegistryReadHeaderTimeout = "REGISTRY_READ_HEADER_TIMEOUT"
	envRegistryReadTimeout       = "REGISTRY_READ_TIMEOUT"
	envRegistryWriteTimeout      = "REGISTRY_WRITE_TIMEOUT"
	envRegistryIdleTimeout       = "REGISTRY_IDLE_TIMEOUT"
	envRegistryShutdownTimeout   = "REGISTRY_SHUTDOWN_TIMEOUT"
)

// registryServerConfig builds the bounded server configuration from strict
// env parsing: malformed or (where required) non-positive values fail closed
// with a data-free error naming only the variable. It runs BEFORE any
// security-sensitive configuration or durable side effect, so a bad timeout
// can never open a database or a listener.
func registryServerConfig(addr string) (server.Config, error) {
	readHeader, err := serverTimeoutFromEnv(envRegistryReadHeaderTimeout, defaultRegistryReadHeaderTimeout, true)
	if err != nil {
		return server.Config{}, err
	}
	read, err := serverTimeoutFromEnv(envRegistryReadTimeout, defaultRegistryReadTimeout, false)
	if err != nil {
		return server.Config{}, err
	}
	write, err := serverTimeoutFromEnv(envRegistryWriteTimeout, defaultRegistryWriteTimeout, false)
	if err != nil {
		return server.Config{}, err
	}
	idle, err := serverTimeoutFromEnv(envRegistryIdleTimeout, defaultRegistryIdleTimeout, true)
	if err != nil {
		return server.Config{}, err
	}
	shutdown, err := serverTimeoutFromEnv(envRegistryShutdownTimeout, defaultRegistryShutdownTimeout, true)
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

// serverTimeoutFromEnv parses an optional duration env value strictly. An
// unset variable yields def; a malformed value fails closed; a negative value
// always fails closed; and requirePositive additionally rejects zero (used
// for the fields that must stay bounded, while read/write timeouts may be
// explicitly disabled with zero).
func serverTimeoutFromEnv(name string, def time.Duration, requirePositive bool) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration", name)
	}
	if d < 0 {
		return 0, fmt.Errorf("%s must not be negative", name)
	}
	if requirePositive && d == 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return d, nil
}

func envOrDefault(name string, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

// envRequired returns a nonblank env value or an error. It is used for
// settings whose absence must fail startup: fail-closed registry
// authentication never falls back to an optional or shared-secret mode.
func envRequired(name string) (string, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return "", fmt.Errorf("%s must be set", name)
	}
	return value, nil
}

// buildAuthenticator constructs the fail-closed registry token verifier from
// REQUIRED production configuration:
//
//   - REGISTRY_TOKEN_PUBLIC_KEYS_FILE: strict JWKS file (Ed25519 OKP keys
//     only; see auth.LoadJWKSFromFile). Startup fails when absent, unreadable,
//     malformed, empty, or containing anything but Ed25519 public keys.
//   - REGISTRY_TOKEN_ISSUER: the exact issuer every registry token must carry.
//   - REGISTRY_TOKEN_AUDIENCE: a STRICT comma-separated allowlist of exact
//     registry hosts (auth.ParseAudienceAllowlist). Blank elements, surrounding
//     or interior whitespace, duplicates, wildcards, and malformed hosts fail
//     startup, as does an empty list. Each allowed host gets exact
//     singleton-audience verification via auth.MultiServiceVerifier: the
//     resolved request service must be in the allowlist (hosts outside it fail
//     before any token verification), and a token must carry exactly that
//     service in its service claim and single audience. This supports at least
//     two owner-map hosts in one process with host-specific tokens.
//     Must be unset in REGISTRY_RESOLUTION_MODE=controlplane, where the
//     verifier binds each token to the exact host resolved for the request.
//
// Supported production platforms for keys-file loading: macOS and Linux. On
// every other platform auth.LoadJWKSFromFile fails closed with
// auth.ErrJWKSFileLoadingUnsupported (it never opens or reads the keys file
// through a weaker fallback), so startup aborts here — the registry does not
// silently run with a racy Lstat-then-open load on any GOOS.
//
// The required settings, and the audience in static mode, are consumed by the
// verifier. Key material is never logged or included in errors.
func buildAuthenticator() (registry.Authenticator, error) {
	jwksPath, err := envRequired("REGISTRY_TOKEN_PUBLIC_KEYS_FILE")
	if err != nil {
		return nil, fmt.Errorf("registry token verification configuration: %w", err)
	}
	issuer, err := envRequired("REGISTRY_TOKEN_ISSUER")
	if err != nil {
		return nil, fmt.Errorf("registry token verification configuration: %w", err)
	}
	if envOrDefault("REGISTRY_RESOLUTION_MODE", "static") == "controlplane" {
		if os.Getenv("REGISTRY_TOKEN_AUDIENCE") != "" {
			return nil, fmt.Errorf("registry token verification configuration: REGISTRY_TOKEN_AUDIENCE must be unset when REGISTRY_RESOLUTION_MODE=controlplane (hosts come from the control plane)")
		}
		keys, err := auth.LoadJWKSFromFile(jwksPath)
		if err != nil {
			return nil, err
		}
		verifier, err := auth.NewResolvedServiceVerifier(keys, issuer)
		if err != nil {
			return nil, fmt.Errorf("registry token verification configuration: %w", err)
		}
		return registry.BearerAuthenticator{Tokens: verifier}, nil
	}
	// Read the RAW value: envRequired would trim surrounding whitespace, which
	// must instead reach ParseAudienceAllowlist so it can be rejected (the
	// strict list contract also covers the empty/blank cases).
	audiences, err := auth.ParseAudienceAllowlist(os.Getenv("REGISTRY_TOKEN_AUDIENCE"))
	if err != nil {
		return nil, fmt.Errorf("registry token verification configuration: %w", err)
	}
	keys, err := auth.LoadJWKSFromFile(jwksPath)
	if err != nil {
		return nil, err
	}
	verifier, err := auth.NewMultiServiceVerifier(keys, issuer, audiences)
	if err != nil {
		return nil, fmt.Errorf("registry token verification configuration: %w", err)
	}
	return registry.BearerAuthenticator{Tokens: verifier}, nil
}

func parseRegistryOwners(raw string) map[string]string {
	owners := map[string]string{}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) != 2 {
			continue
		}
		host := strings.TrimSpace(parts[0])
		owner := strings.TrimSpace(parts[1])
		if host == "" || owner == "" {
			continue
		}
		owners[host] = owner
	}
	return owners
}

func buildRegistryIdentityResolver(depClient *http.Client, cpURL string, internalSecret []byte, cpClient *http.Client) (resolve.RegistryIdentityResolver, error) {
	switch envOrDefault("REGISTRY_RESOLUTION_MODE", "static") {
	case "static":
		return staticRegistryIdentityResolverFromEnv(), nil
	case "ens":
		rpcURL := strings.TrimSpace(os.Getenv("ETH_RPC_URL"))
		if rpcURL == "" {
			return nil, fmt.Errorf("ETH_RPC_URL is required when REGISTRY_RESOLUTION_MODE=ens")
		}
		suffix := strings.TrimSpace(os.Getenv("REGISTRY_ENS_SUFFIX"))
		if suffix == "" {
			return nil, fmt.Errorf("REGISTRY_ENS_SUFFIX is required when REGISTRY_RESOLUTION_MODE=ens")
		}
		resolver := resolve.ENSRegistryIdentityResolver{
			DomainSuffix: suffix,
			RPCURL:       rpcURL,
			HTTPClient:   depClient,
		}
		if addr := strings.TrimSpace(os.Getenv("ENS_REGISTRY_ADDRESS")); addr != "" {
			resolver.ENSRegistryAddr = common.HexToAddress(addr)
		}
		return resolver, nil
	case "controlplane":
		// Dynamic resolution reuses the control-plane origin, shared internal
		// credential, and bounded client already loaded for feed commits.
		return publish.ControlPlaneRegistryIdentityResolver{
			BaseURL:    cpURL,
			Secret:     internalSecret,
			HTTPClient: cpClient,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported REGISTRY_RESOLUTION_MODE %q", os.Getenv("REGISTRY_RESOLUTION_MODE"))
	}
}

func staticRegistryIdentityResolverFromEnv() resolve.RegistryIdentityResolver {
	owners := parseRegistryOwners(os.Getenv("REGISTRY_OWNER_MAP"))
	ids := parseRegistryIDs(os.Getenv("REGISTRY_ID_MAP"))
	hosts := make(map[string]resolve.RegistryIdentity, len(owners))
	for host, owner := range owners {
		regID := ids[host]
		hosts[host] = resolve.RegistryIdentity{
			Host:       host,
			Owner:      owner,
			RegistryID: regID,
		}
	}
	return resolve.StaticRegistryIdentityResolver{Hosts: hosts}
}

// parseRegistryIDs parses a CSV "host=id" map naming each host's unambiguous
// control-plane RegistryID. Every value must be canonical positive decimal text
// so a malformed or non-positive value cannot silently become a zero/assigned
// ID; the caller (chunk backend) then fails closed unless every served host has one.
func parseRegistryIDs(raw string) map[string]int64 {
	ids := map[string]int64{}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		parts := strings.SplitN(item, "=", 2)
		if len(parts) != 2 {
			continue
		}
		host := strings.TrimSpace(parts[0])
		if host == "" {
			continue
		}
		idText := strings.TrimSpace(parts[1])
		id, err := strconv.ParseInt(idText, 10, 64)
		if err != nil || id <= 0 {
			// A malformed or non-positive id can never be used as a registry ID;
			// leave the host unmapped so fail-closed validation catches it.
			continue
		}
		ids[host] = id
	}
	return ids
}
