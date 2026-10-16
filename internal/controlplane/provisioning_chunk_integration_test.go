package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// provisioningKeySource is FeedKeySource without the ready-state gate: it
// signs with a registry's own stored feed key while the registry is still
// 'provisioning'. The production ready gate (stamper_keys.go) would otherwise
// deadlock chunk-mode bootstrap — a registry cannot become ready until its
// bootstrap feed is signed, yet signing is refused until it is ready. The gate
// itself is proven in stamper_keys_test.go; here the real key encryption,
// decryption and signing are exercised end to end.
type provisioningKeySource struct{ svc *Service }

func (p provisioningKeySource) SignerFor(ctx context.Context, registryID int64) (crypto.Signer, error) {
	var signer crypto.Signer
	err := p.svc.WithDecryptedFeedKey(ctx, registryID, func(key []byte) error {
		priv, err := crypto.DecodeSecp256k1PrivateKey(key)
		if err != nil {
			return err
		}
		signer = crypto.NewDefaultSigner(priv)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return signer, nil
}

// ---------------------------------------------------------------------------
// Task 3.11 review round 1 (finding 3): the legacy Bee integration tests that
// proved the REAL reconciler resolves authoritative feed content were removed
// with the Bee backend. Port them to the chunk backend: the reconciler uploads
// bootstrap policy objects through the real ChunkObjectStore, publishes through
// the real ChunkRegistryFeedUpdater (wrapped by BootstrapFeedUpdater), and the
// real docstore.FeedReader resolves the feed body back — only then is a
// registry 'ready'. No Bee node, no network: one shared chunkstore.Memory.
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
	stampSvc := stamper.NewService(store.DB, stamper.Options{
		Keys:      provisioningKeySource{svc: service},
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
		reconciler: reconciler, ownerID: owner.ID, batch: batch, batchID: batchID,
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
	// ref, simulating a mis-directed feed.
	wrong := fmt.Sprintf("%064x", 999_999)
	for _, feed := range []string{
		authPolicyFeedRef(created.Registry),
		stampPolicyFeedRef(created.Registry),
	} {
		if err := h.updater.UpdateRegistryFeed(ctx, created.Registry, feed, wrong, h.batch, true); err != nil {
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
