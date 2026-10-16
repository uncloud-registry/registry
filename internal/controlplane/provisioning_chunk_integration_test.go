package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 3): the legacy Bee integration tests that
// proved the REAL reconciler resolves authoritative feed content were removed
// with the Bee backend. Port them to the chunk backend: the reconciler uploads
// bootstrap policy objects through the real ChunkObjectStore, publishes through
// the real ChunkRegistryFeedUpdater (wrapped by BootstrapFeedUpdater), and the
// real docstore.FeedReader resolves the feed body back — only then is a
// registry 'ready'. No Bee node, no network: one shared chunkstore.Memory.
//
// Task 3.11 review round 2 (finding 3a): the stamper Service uses the EXACT
// production key source, FeedKeySource, with its fail-closed ready gate. The
// bootstrap path is allowed to stamp a still-provisioning registry only because
// the reconciler carries the unexported bootstrapStampCapability around its own
// publication. Before that capability existed this test could not pass with the
// production key source (the ready gate deadlocked bootstrap); the round-1 test
// hid that by substituting a gate-free provisioningKeySource. It no longer
// does.
// ---------------------------------------------------------------------------

// chunkProvisioningHarness wires a real file-backed store, the real chunk
// publisher (object store + bootstrap feed updater + feed reader over ONE
// shared in-memory chunk store), and a reconciler.
type chunkProvisioningHarness struct {
	store      *Store
	service    *Service
	mem        *chunkstore.Memory
	reader     *docstore.FeedReader
	updater    *ChunkRegistryFeedUpdater
	stampSvc   *stamper.Service
	reconciler *Reconciler
	ownerID    int64
	batch      string
	batchID    [32]byte
}

func newChunkProvisioningHarness(t *testing.T, path string) *chunkProvisioningHarness {
	t.Helper()
	store := mustOpenFileStore(t, path)

	mem := chunkstore.NewMemory()
	reader := &docstore.FeedReader{Store: mem, LookupTimeout: 10 * time.Second}

	gate := &sync.Mutex{}
	store.WriteGate = gate

	service := &Service{
		Store:          store,
		Tokens:         newTestSessionManager(t),
		RegistryDomain: "uncloud-registry.com",
		FeedKeys:       newTestFeedKeyCipher(t),
	}
	// EXACT production key source (with its ready gate), not a test stand-in.
	stampSvc := stamper.NewService(store.DB, stamper.Options{
		Keys:      &FeedKeySource{Service: service},
		WriteGate: gate,
	})
	objects := NewChunkObjectStore(store, mem, stampSvc)
	updater := &ChunkRegistryFeedUpdater{
		Keys:   service,
		Store:  store,
		Chunks: mem,
		Stamps: stampSvc,
		Reader: reader,
	}
	service.Publisher = &Publisher{
		Documents:   objects,
		Feeds:       &BootstrapFeedUpdater{Inner: updater, Store: store},
		FeedsReader: reader,
	}

	owner, _, err := service.RegisterUser(context.Background(), "chunk-owner@example.com", "password123")
	if err != nil {
		t.Fatalf("register owner: %v", err)
	}
	reconciler, err := service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	batch := refHex('c')
	raw, err := hex.DecodeString(batch)
	if err != nil {
		t.Fatalf("decode batch: %v", err)
	}
	var batchID [32]byte
	copy(batchID[:], raw)

	return &chunkProvisioningHarness{
		store: store, service: service, mem: mem, reader: reader, updater: updater,
		stampSvc: stampSvc, reconciler: reconciler, ownerID: owner.ID, batch: batch, batchID: batchID,
	}
}

// createRegistry creates a registry with the harness batch and registers that
// batch as owned by the new registry, so bootstrap uploads and feed writes are
// stamped with the registry's own key.
func (h *chunkProvisioningHarness) createRegistry(t *testing.T, slug string) CreatedRegistry {
	t.Helper()
	created, err := h.service.CreateRegistry(context.Background(), h.ownerID, slug, slug+".eth", true, h.batch)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, h.store.DB, h.batchID, created.Registry.ID, 20, &exp)
	return created
}

// TestProvisioningChunkFeedMappingCompletes proves the REAL production resolver
// + object store participate in reconciliation on the chunk backend: the
// reconciler uploads each policy via the chunk object store, the feed updater
// writes the object ref, and the real FeedReader reads the feed body back and
// resolves it to exactly the uploaded ref — only then is a registry 'ready'.
func TestProvisioningChunkFeedMappingCompletes(t *testing.T) {
	ctx := context.Background()
	h := newChunkProvisioningHarness(t, t.TempDir()+"/chunk_map.db")
	created := h.createRegistry(t, "chunkreg")

	if err := h.reconciler.RunOnce(ctx); err != nil {
		t.Fatalf("run once: %v", err)
	}

	reg, err := h.store.FindRegistryByID(ctx, created.Registry.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if reg.ProvisioningState != ProvisioningStateReady {
		t.Fatalf("expected ready after real chunk feed mapping, got %q", reg.ProvisioningState)
	}
	jobs, err := h.store.listJobsForRegistry(ctx, created.Registry.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected two jobs, got %d", len(jobs))
	}
	for _, j := range jobs {
		if j.State != PublicationStateSucceeded {
			t.Fatalf("job %s must succeed, got %s", j.Kind, j.State)
		}
		if j.ObjectRef == "" || j.FeedRef == "" {
			t.Fatalf("succeeded job must carry refs, got %+v", j)
		}
		// The uploaded object must be the exact policy bytes — read back via
		// the real chunk object store.
		got, err := h.service.Publisher.Documents.Get(ctx, j.ObjectRef)
		if err != nil {
			t.Fatalf("read back object: %v", err)
		}
		if !bytes.Equal(got, j.PayloadJSON) {
			t.Fatalf("object read-back must equal the payload")
		}
		// The feed the resolver reads must carry EXACTLY the uploaded ref.
		resolved, err := h.reader.ResolveFeed(ctx, j.FeedRef)
		if err != nil {
			t.Fatalf("resolve feed %s: %v", j.FeedRef, err)
		}
		if resolved != j.ObjectRef {
			t.Fatalf("feed %s must resolve to the uploaded ref %s, got %s", j.FeedRef, j.ObjectRef, resolved)
		}
	}
}

// TestProvisioningChunkResolverCatchesMisdirectedFeed proves the REAL chunk
// resolver refuses to complete when the feed resolves to a wrong ref (a
// mis-directed / overwritten feed), leaving the registry provisioning and the
// job retryable with the coarse "feed resolution mismatch" class.
func TestProvisioningChunkResolverCatchesMisdirectedFeed(t *testing.T) {
	ctx := context.Background()
	h := newChunkProvisioningHarness(t, t.TempDir()+"/chunk_misdirect.db")
	created := h.createRegistry(t, "chunkmisdr")

	// The no-op updater never writes; the resolver still reads what we seed.
	// The reconciler captures its updater at construction, so rebuild it after
	// swapping in the no-op.
	h.service.Publisher.Feeds = noopFeedUpdater{}
	reconciler, err := h.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	// Pre-seed the feeds the resolver reads with a WRONG (but valid 64-hex)
	// ref, simulating a mis-directed feed. Seeding is itself bootstrap-class
	// stamping against a still-provisioning registry, so it carries the same
	// narrowly scoped capability the reconciler uses; an ordinary request
	// context could not (see TestBootstrapStampCapabilityIsScoped).
	wrong := fmt.Sprintf("%064x", 999_999)
	for _, feed := range []string{
		authPolicyFeedRef(created.Registry),
		stampPolicyFeedRef(created.Registry),
	} {
		if err := h.updater.UpdateRegistryFeed(withBootstrapStamp(ctx, created.Registry.ID), created.Registry, feed, wrong, h.batch, true); err != nil {
			t.Fatalf("seed mis-directed feed %s: %v", feed, err)
		}
	}

	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatalf("run once: %v", err)
	}
	jobs, err := h.store.listJobsForRegistry(ctx, created.Registry.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	for _, j := range jobs {
		if j.State == PublicationStateSucceeded {
			t.Fatalf("a mis-directed feed must never succeed a job, got %+v", j)
		}
		if j.LastError != "feed resolution mismatch" {
			t.Fatalf("expected coarse feed resolution mismatch, got %q", j.LastError)
		}
	}
	reg, err := h.store.FindRegistryByID(ctx, created.Registry.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if reg.ProvisioningState == ProvisioningStateReady {
		t.Fatal("a mis-directed feed must never mark the registry ready")
	}
}

// TestBootstrapStampCapabilityIsScoped proves the ready gate stays fail-closed
// for every ordinary stamping request AND that the bootstrap capability is
// narrowly scoped: (a) an ordinary non-ready request fails with the data-free
// not-ready sentinel and burns no stamp slot; (b) a capability MINTED FOR A
// DIFFERENT provisioning registry does not authorize this one; (c) a FAILED
// registry is denied even with a capability bound to its own ID; and (d) only a
// capability bound to the SAME still-provisioning registry opens the gate. It
// exercises the real stamper.Service with the production FeedKeySource, so it is
// the negative half of finding 3a (round 3).
func TestBootstrapStampCapabilityIsScoped(t *testing.T) {
	ctx := context.Background()
	h := newChunkProvisioningHarness(t, t.TempDir()+"/chunk_cap.db")
	created := h.createRegistry(t, "chunkcap")
	item := stamper.Item{Addr: e32(11), ID: e32(22)}
	src := &FeedKeySource{Service: h.service}

	// A second still-PROVISIONING registry (no stamp batch needed: every denial
	// below happens before any stamp reservation).
	other, err := h.service.CreateRegistry(ctx, h.ownerID, "chunkcap2", "chunkcap2.eth", true, h.batch)
	if err != nil {
		t.Fatalf("create second registry: %v", err)
	}

	// 1. An ordinary (external-shaped) context keeps the gate closed at the key
	//    source itself.
	if _, err := src.SignerFor(ctx, created.Registry.ID); !errors.Is(err, errFeedKeySourceNotReady) {
		t.Fatalf("ordinary non-ready SignerFor = %v, want the not-ready sentinel", err)
	}

	// 2. An ordinary stamping request fails closed and burns no stamp slot.
	if _, err := h.stampSvc.StampMany(ctx, created.Registry.ID, h.batchID, []stamper.Item{item}); !errors.Is(err, errFeedKeySourceNotReady) {
		t.Fatalf("ordinary non-ready StampMany = %v, want the not-ready sentinel", err)
	}
	if n := countStampItems(t, h.store.DB, h.batchID); n != 0 {
		t.Fatalf("non-ready stamping reserved %d stamp_items, want 0", n)
	}

	// 3. A capability minted for a DIFFERENT provisioning registry must NOT
	//    authorize this one (the binding is checked against the request's ID).
	if _, err := src.SignerFor(withBootstrapStamp(ctx, other.Registry.ID), created.Registry.ID); !errors.Is(err, errFeedKeySourceNotReady) {
		t.Fatalf("capability for a different registry must be refused, got %v", err)
	}
	if _, err := src.SignerFor(withBootstrapStamp(ctx, created.Registry.ID), other.Registry.ID); !errors.Is(err, errFeedKeySourceNotReady) {
		t.Fatalf("capability for this registry must not authorize the other, got %v", err)
	}

	// 4. A FAILED registry is denied even with a capability bound to its own ID:
	//    only a still-provisioning registry may bootstrap-stamp.
	failed, err := h.service.CreateRegistry(ctx, h.ownerID, "chunkcap3", "chunkcap3.eth", true, h.batch)
	if err != nil {
		t.Fatalf("create failed registry: %v", err)
	}
	if err := h.store.MarkRegistryFailed(ctx, failed.Registry.ID); err != nil {
		t.Fatalf("mark registry failed: %v", err)
	}
	if _, err := src.SignerFor(withBootstrapStamp(ctx, failed.Registry.ID), failed.Registry.ID); !errors.Is(err, errFeedKeySourceNotReady) {
		t.Fatalf("a failed registry must be refused even with a capability, got %v", err)
	}

	// 5. The narrowly scoped bootstrap capability (unexported-typed, bound to
	//    THIS provisioning registry) opens the gate for exactly this registry.
	if _, err := src.SignerFor(withBootstrapStamp(ctx, created.Registry.ID), created.Registry.ID); err != nil {
		t.Fatalf("bootstrap-capability SignerFor must succeed, got %v", err)
	}
	raws, err := h.stampSvc.StampMany(withBootstrapStamp(ctx, created.Registry.ID), created.Registry.ID, h.batchID, []stamper.Item{item})
	if err != nil {
		t.Fatalf("bootstrap-capability StampMany must succeed, got %v", err)
	}
	if len(raws) != 1 {
		t.Fatalf("bootstrap-capability StampMany returned %d stamps, want 1", len(raws))
	}
	if n := countStampItems(t, h.store.DB, h.batchID); n != 1 {
		t.Fatalf("bootstrap-capability stamping reserved %d stamp_items, want 1", n)
	}
}
