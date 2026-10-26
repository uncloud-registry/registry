package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/staging"
)

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 2): the chunk backend is the sole
// production backend, so the periodic staging reaper (which shipped cleanup
// settings drive) must actually run for it. These tests restore focused
// coverage for the four lifecycle contracts that the 3.11 removal dropped:
//   - expiry cleanup end to end through the production handler wiring,
//   - bounded committed-state reads (data-free, fail-closed),
//   - post-open constructor-failure cleanup (release the opened staging svc),
//   - handler shutdown joining the cleanup worker.
// The chunk backend unpins through the no-op Unpinner and gates on the
// committed-state provider; no real Bee node or gateway write is involved.
// ---------------------------------------------------------------------------

// chunkCommittedProver intentionally retains the read-only gateway fixture:
// cleanup tests need to inject oversized/corrupt committed documents without
// modeling Bee's write contract; writes are covered by internal/beeharness.
//
// chunkCommittedProver builds a committedRefProvider backed by the chunk
// gateway fixture: documents and feeds are read over the HTTP gateway from the
// in-memory chunk store, exactly as newChunkBackend wires production reads.
func chunkCommittedProver(t *testing.T, f *chunkGatewayFixture, owner string) *committedRefProvider {
	t.Helper()
	gws, err := chunkstore.GatewaysFromEnv()
	if err != nil {
		t.Fatalf("GatewaysFromEnv: %v", err)
	}
	store := chunkstore.NewGateways(gws, chunkstore.DefaultConfig())
	docs := &docstore.Files{Getter: store}
	feeds := &docstore.FeedReader{Store: store, LookupTimeout: 10 * time.Second}
	identity := resolve.RegistryIdentity{Host: wiringHost, Owner: owner, RegistryID: 7}
	resolver := resolve.RegistryResolver{
		Registries: resolve.StaticRegistryIdentityResolver{Hosts: map[string]resolve.RegistryIdentity{
			wiringHost: identity,
		}},
		Docs:  docs,
		Feeds: feeds,
	}
	return &committedRefProvider{resolver: resolver, identities: []resolve.RegistryIdentity{identity}}
}

// TestCommittedRefsOversizedRepoStateFailsClosedBounded proves the chunk
// committed-state provider read is BOUNDED and data-free: an oversized
// repository-state document (its authenticated size exceeds the document bound)
// fails closed with the overflow classification before the body is buffered,
// and never leaks the body marker into the returned error.
func TestCommittedRefsOversizedRepoStateFailsClosedBounded(t *testing.T) {
	signer, owner := newChunkSecpSigner(t)
	f := newChunkGatewayFixture(t)
	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)

	// A repo-state document larger than the 8 MiB document bound, prefixed with
	// a unique marker so a leak would be detectable.
	oversized := append([]byte(cleanupDataLeakMarker), make([]byte, defaultMaxDocumentBound+1)...)
	ref := seedObject(t, f.mem, oversized)

	stateRef := spec.RepoStateFeedRef(owner.Hex(), "backend/api")
	topic := chordTopic(t, stateRef, owner.Hex())
	seedFeed(t, f.mem, signer, owner, topic, ref)

	prov := chunkCommittedProver(t, f, owner.Hex())
	_, err := prov.CommittedRefs(context.Background(), "backend/api")
	if err == nil {
		t.Fatal("an oversized repo-state document must fail closed")
	}
	if !errors.Is(err, docstore.ErrObjectTooLarge) {
		t.Fatalf("oversized repo-state read must fail with the bounded-read classification, got: %v", err)
	}
	if strings.Contains(err.Error(), cleanupDataLeakMarker) {
		t.Fatalf("the oversized document body leaked into the error: %v", err)
	}
}

// recordingStagingStore wraps the real durable staging service with a Close
// that records release in released, then delegates to the real service's Close.
// The production release hook (releaseStaging) is FIXED inside the shared
// constructor and closes whatever the constructor returned; returning this
// wrapper from the staging-constructor seam is how the test observes that the
// fixed production release actually ran (rather than injecting a release).
type recordingStagingStore struct {
	staging.RegistryStore
	released *bool
}

func (r *recordingStagingStore) Close() error {
	*r.released = true
	if ic, ok := r.RegistryStore.(io.Closer); ok {
		return ic.Close()
	}
	return nil
}

// TestBuildChunkHandlerClosesStagingOnLaterConfigFailure proves a chunk-mode
// startup that fails AFTER the durable staging service has been opened (here,
// an invalid REGISTRY_CLEANUP_BATCH) fails closed with the specific error AND
// that the FIXED production release actually runs on the opened service (spool +
// pinned SQLite handles) instead of leaking it, and never returns a working
// handler.
//
// The only injectable seam is the staging-constructor (buildChunkHandlerWithStaging):
// the test injects the REAL buildStagingService wrapped in a close-recording
// store. The startup-failure release hook is NOT injectable — the production
// constructor always closes through the fixed releaseStaging. The invalid
// cleanup batch is validated BEFORE the cleanup is constructed over the service
// (see buildChunkHandlerWithStaging), so the wrapper is never threaded into
// staging.NewCleanup; it exists purely to observe the fixed release. So if the
// deferred guard's release call is removed (a compile-safe mutation) the
// wrapper's Close is never invoked and the assertion fails; mutating the
// entrypoint cannot bypass it.
func TestBuildChunkHandlerClosesStagingOnLaterConfigFailure(t *testing.T) {
	f := newChunkGatewayFixture(t)
	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
	t.Setenv("REGISTRY_OWNER_MAP", wiringHost+"="+wiringOwner)
	t.Setenv("REGISTRY_ID_MAP", wiringHost+"=7")
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", wiringHost)
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:1")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	setupRegistryStagingEnv(t)
	// A post-open config failure: the staging service opens first (cleanup is
	// now enabled), then the strict batch env parse fails closed.
	t.Setenv(envCleanupBatch, "0")

	var (
		opened   bool
		released bool
	)
	newStaging := func(rc config.RegistryConfig) (staging.RegistryStore, observability.StagingStatsSource, error) {
		store, stats, err := buildStagingService(rc)
		if err != nil {
			return nil, nil, err
		}
		opened = true
		return &recordingStagingStore{RegistryStore: store, released: &released}, stats, nil
	}

	if _, err := buildChunkHandlerWithStaging(newStaging); err == nil {
		t.Fatal("an invalid cleanup batch must fail registry startup closed")
	} else if !strings.Contains(err.Error(), envCleanupBatch) {
		t.Fatalf("post-open failure must surface the batch config error, got: %v", err)
	}
	if !opened {
		t.Fatal("the staging service was never opened before the config failure")
	}
	if !released {
		t.Fatal("the failed constructor leaked the opened staging service: it was never released")
	}
}

// TestChunkHandlerCleanupReapsExpiredAndCloseJoins proves the production chunk
// handler wiring enables the periodic reaper end to end AND that closing the
// handler joins the cleanup worker: an expired finalized blob is unpinned
// (no-op) and removed, and Handler.Close returns cleanly (the worker joined)
// with no leaked staging service.
func TestChunkHandlerCleanupReapsExpiredAndCloseJoins(t *testing.T) {
	f := newChunkGatewayFixture(t)
	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
	t.Setenv("REGISTRY_OWNER_MAP", wiringHost+"="+wiringOwner)
	t.Setenv("REGISTRY_ID_MAP", wiringHost+"=7")
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", wiringHost)
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:1")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	setupRegistryStagingEnv(t)
	t.Setenv(envCleanupInterval, "20ms")
	t.Setenv(envCleanupBatch, "10")

	// A first cleanup pass runs only after the interval, so a moderate
	// interval lets this test seed the expired blob after the handler is built
	// without racing the reaper (which otherwise intermittently hits
	// SQLITE_BUSY or the schema's active-session trigger as the loop mutates
	// rows concurrently).
	t.Setenv(envCleanupInterval, "500ms")
	t.Setenv(envCleanupBatch, "10")

	h, err := buildChunkHandler()
	if err != nil {
		t.Fatalf("buildChunkHandler: %v", err)
	}
	hr, ok := h.(*registry.Handler)
	if !ok {
		t.Fatalf("expected *registry.Handler, got %T", h)
	}

	dbPath := os.Getenv("REGISTRY_STAGING_DB")
	seedExpiredFinalizedBlob(t, dbPath)
	seededID := strings.Repeat("7f", 32)

	// The reaper runs one bounded pass per interval; wait (bounded) until the
	// expired blob row is gone.
	deadline := time.Now().Add(15 * time.Second)
	for {
		if stagedBlobCount(t, dbPath, seededID) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the chunk cleanup loop never reaped the expired staged blob")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Closing the handler cancels and JOINS the cleanup worker before releasing
	// the staging store, so Close must return promptly and cleanly.
	done := make(chan error, 1)
	go func() { done <- hr.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Handler.Close: %v", err)
		}
	case <-time.After(cleanupShutdownTimeout + 5*time.Second):
		t.Fatal("Handler.Close did not join the cleanup worker")
	}
}

// stagedBlobCount returns the number of staged_blobs rows for id.
func stagedBlobCount(t *testing.T, dbPath, id string) int {
	t.Helper()
	// A bounded busy timeout tolerates the cleanup worker's brief write lock.
	db, err := sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open staging db: %v", err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`select count(*) from staged_blobs where upload_id = ?`, id).Scan(&n); err != nil {
		t.Fatalf("count staged_blobs: %v", err)
	}
	return n
}

// chordTopic extracts the feed topic bytes from a canonical feed:// ref of the
// given owner, so a test can seed that exact feed.
func chordTopic(t *testing.T, ref, ownerHex string) []byte {
	t.Helper()
	prefix := strings.ToLower("feed://" + strings.TrimPrefix(ownerHex, "0x") + "/")
	topicHex := strings.TrimPrefix(strings.ToLower(ref), prefix)
	raw, err := hex.DecodeString(topicHex)
	if err != nil {
		t.Fatalf("decode feed topic from %q: %v", ref, err)
	}
	return raw
}

// wiringOwner is the registry owner (0x-prefixed, 20 bytes) used by the
// handler-wiring tests' static identity maps.
const wiringOwner = "0x1234567890abcdef1234567890abcdef12345678"

// defaultMaxDocumentBound mirrors docstore's default document bound so the
// oversized fixture exceeds it without importing the unexported constant.
const defaultMaxDocumentBound = 8 << 20
