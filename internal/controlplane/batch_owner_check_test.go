package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"
)

func seedOwnerMembership(t *testing.T, w *stampWorld) {
	t.Helper()
	if _, err := w.store.CreateMembership(context.Background(), Membership{
		RegistryID: w.registry.ID,
		UserID:     w.registry.OwnerUserID,
		Role:       "owner",
		CanPull:    true,
		CanPush:    true,
	}); err != nil {
		t.Fatalf("seed owner membership: %v", err)
	}
}

func fakesPublisher() *Publisher {
	return &Publisher{
		Documents:   &recordingScopedStore{},
		Feeds:       &MemoryRegistryFeedStore{Feeds: map[string]string{}},
		FeedsReader: &MemoryRegistryFeedStore{Feeds: map[string]string{}},
	}
}

// TestStampBatchOwnerCheck proves the production hook returns nil exactly for a
// stamp_batches row owned by the acting registry, and that unknown and foreign
// batches are indistinguishable.
func TestStampBatchOwnerCheck(t *testing.T) {
	w := newStampWorld(t)
	ctx := context.Background()
	var batchID [32]byte
	for i := range batchID {
		batchID[i] = byte(i + 1)
	}
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)

	check := StampBatchOwnerCheck(w.store)
	if err := check(ctx, w.registry.ID, hex.EncodeToString(batchID[:])); err != nil {
		t.Fatalf("a batch owned by the registry must pass: %v", err)
	}

	foreign := check(ctx, w.registry.ID+1, hex.EncodeToString(batchID[:]))
	if foreign == nil {
		t.Fatal("a batch owned by another registry must be refused")
	}
	unknown := check(ctx, w.registry.ID, randHexN(t, 32))
	if unknown == nil {
		t.Fatal("an unknown batch must be refused")
	}
	if foreign.Error() != unknown.Error() {
		t.Fatalf("foreign and unknown batches must give the SAME error: %q vs %q", foreign, unknown)
	}
	if err := check(ctx, w.registry.ID, "not-hex"); err == nil {
		t.Fatal("a malformed batch id must be refused")
	}
}

// TestUpdateRegistrySettingsRefusesUnownedBatch proves the hook runs BEFORE the
// store write and a failure aborts with a data-free error.
func TestUpdateRegistrySettingsRefusesUnownedBatch(t *testing.T) {
	w := newStampWorld(t)
	seedOwnerMembership(t, w)
	ctx := context.Background()

	called := false
	w.service.BatchOwnerCheck = func(_ context.Context, registryID int64, batchID string) error {
		called = true
		if registryID != w.registry.ID {
			t.Errorf("hook registryID = %d, want %d", registryID, w.registry.ID)
		}
		if batchID != "new-batch" {
			t.Errorf("hook batchID = %q, want new-batch", batchID)
		}
		return errors.New("batch not owned")
	}

	_, err := w.service.UpdateRegistrySettings(ctx, w.registry.OwnerUserID, w.registry.ID, true, "new-batch")
	if err == nil {
		t.Fatal("an unowned batch must be refused")
	}
	if !errors.Is(err, errBatchNotOwned) {
		t.Fatalf("error = %v, want the data-free errBatchNotOwned", err)
	}
	if !called {
		t.Fatal("the hook must be called before the store write")
	}
	got, err := w.store.FindRegistryByID(ctx, w.registry.ID)
	if err != nil {
		t.Fatalf("re-read registry: %v", err)
	}
	if got.DefaultStampBatchID != "batch-1" {
		t.Fatalf("store write must not happen before the hook passes: batch = %q", got.DefaultStampBatchID)
	}
}

// TestUpdateRegistrySettingsEmptyBatchRejected proves settings cannot erase the
// management batch without a verifiable stamp-policy revocation. Validation
// happens before the ownership hook or any store mutation.
func TestUpdateRegistrySettingsEmptyBatchRejected(t *testing.T) {
	w := newStampWorld(t)
	seedOwnerMembership(t, w)
	ctx := context.Background()
	w.service.BatchOwnerCheck = func(context.Context, int64, string) error {
		t.Fatal("the hook must not be called for an empty batch id")
		return nil
	}
	if _, err := w.service.UpdateRegistrySettings(ctx, w.registry.OwnerUserID, w.registry.ID, true, ""); !errors.Is(err, errDefaultStampBatchRequired) {
		t.Fatalf("empty batch = %v, want errDefaultStampBatchRequired", err)
	}
}

// TestUpdateRegistrySettingsHookNilUnchanged proves hook-nil behaviour is
// byte-for-byte the legacy path.
func TestUpdateRegistrySettingsHookNilUnchanged(t *testing.T) {
	w := newStampWorld(t)
	seedOwnerMembership(t, w)
	ctx := context.Background()
	if w.service.BatchOwnerCheck != nil {
		t.Fatal("precondition: the hook must be nil")
	}
	dash, err := w.service.UpdateRegistrySettings(ctx, w.registry.OwnerUserID, w.registry.ID, true, "batch-2")
	if err != nil {
		t.Fatalf("hook-nil settings update must succeed: %v", err)
	}
	if dash.Registry.DefaultStampBatchID != "batch-2" {
		t.Fatalf("hook-nil update must write the new batch, got %q", dash.Registry.DefaultStampBatchID)
	}
}

// TestCreateRegistryIgnoresCreationBatchWhenHookConfigured proves the
// creation-time batch argument is no longer part of the lifecycle: with the
// ownership hook configured, creation still succeeds but persists no batch and
// no bootstrap work, so a pre-purchase batch can never be smuggled in.
func TestCreateRegistryIgnoresCreationBatchWhenHookConfigured(t *testing.T) {
	w := newStampWorld(t)
	w.service.Publisher = fakesPublisher()
	w.service.BatchOwnerCheck = func(context.Context, int64, string) error { return nil }
	ctx := context.Background()

	before, err := w.store.ListRegistries(ctx)
	if err != nil {
		t.Fatalf("list registries: %v", err)
	}
	created, err := w.service.CreateRegistry(ctx, w.registry.OwnerUserID, "hookslug", "hook.eth", false, "batch-x")
	if err != nil {
		t.Fatalf("creation must succeed; the batch argument is ignored: %v", err)
	}
	if created.Registry.DefaultStampBatchID != "" {
		t.Fatalf("creation must not persist a batch, got %q", created.Registry.DefaultStampBatchID)
	}
	if created.Registry.ProvisioningState != LifecycleStateCreated {
		t.Fatalf("creation state = %q, want created", created.Registry.ProvisioningState)
	}
	after, err := w.store.ListRegistries(ctx)
	if err != nil {
		t.Fatalf("list registries: %v", err)
	}
	if len(after) != len(before)+1 {
		t.Fatalf("exactly one registry must be created, before=%d after=%d", len(before), len(after))
	}
	var jobs int
	if err := w.store.DB.QueryRow(`select count(*) from registry_publication_jobs where registry_id = ?`, created.Registry.ID).Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobs != 0 {
		t.Fatalf("creation must not enqueue publication jobs, got %d", jobs)
	}
}

// TestCreateRegistryHookNilStillCreates proves hook-nil creation is unchanged.
func TestCreateRegistryHookNilStillCreates(t *testing.T) {
	w := newStampWorld(t)
	w.service.Publisher = fakesPublisher()
	ctx := context.Background()
	created, err := w.service.CreateRegistry(ctx, w.registry.OwnerUserID, "hookslug2", "hook2.eth", false, "batch-x")
	if err != nil {
		t.Fatalf("hook-nil creation must succeed: %v", err)
	}
	if created.Registry.ID == 0 {
		t.Fatal("a registry must be created when the hook is nil")
	}
	if created.Registry.DefaultStampBatchID != "" || created.Registry.ProvisioningState != LifecycleStateCreated {
		t.Fatalf("hook-nil creation must persist no batch and start created, got %+v", created.Registry)
	}
}
