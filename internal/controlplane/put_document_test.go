package controlplane

import (
	"context"
	"testing"
)

// recordingScopedStore implements BOTH ObjectStore and the registry-scoped
// PutForRegistry seam, recording which one putDocument chose.
type recordingScopedStore struct {
	putCalled    bool
	putBatch     string
	scopedCalled bool
	scopedRegID  int64
	scopedBatch  string
	scopedData   []byte
}

func (s *recordingScopedStore) Put(_ context.Context, data []byte, batchID string) (string, error) {
	s.putCalled = true
	s.putBatch = batchID
	return "plain-ref", nil
}

func (s *recordingScopedStore) Get(_ context.Context, _ string) ([]byte, error) { return nil, nil }

func (s *recordingScopedStore) PutForRegistry(_ context.Context, registryID int64, data []byte, batchID string) (string, error) {
	s.scopedCalled = true
	s.scopedRegID = registryID
	s.scopedBatch = batchID
	s.scopedData = data
	return "scoped-ref", nil
}

// recordingLegacyStore implements only ObjectStore (no PutForRegistry).
type recordingLegacyStore struct {
	putCalled bool
	putBatch  string
	putData   []byte
}

func (s *recordingLegacyStore) Put(_ context.Context, data []byte, batchID string) (string, error) {
	s.putCalled = true
	s.putBatch = batchID
	s.putData = data
	return "legacy-ref", nil
}

func (s *recordingLegacyStore) Get(_ context.Context, _ string) ([]byte, error) { return nil, nil }

// TestPutDocumentPrefersRegistryScoped proves the scoped seam wins whenever the
// store implements it, and that plain Put is never called.
func TestPutDocumentPrefersRegistryScoped(t *testing.T) {
	ctx := context.Background()
	store := &recordingScopedStore{}
	reg := Registry{ID: 7, DefaultStampBatchID: "batch-scoped"}

	ref, err := putDocument(ctx, store, reg, []byte("payload"))
	if err != nil {
		t.Fatalf("putDocument: %v", err)
	}
	if ref != "scoped-ref" {
		t.Fatalf("ref = %q, want the scoped ref", ref)
	}
	if !store.scopedCalled {
		t.Fatal("PutForRegistry must be used when the store implements it")
	}
	if store.putCalled {
		t.Fatal("plain Put must NOT be used when PutForRegistry exists")
	}
	if store.scopedRegID != reg.ID {
		t.Fatalf("PutForRegistry registryID = %d, want %d", store.scopedRegID, reg.ID)
	}
	if store.scopedBatch != reg.DefaultStampBatchID {
		t.Fatalf("PutForRegistry batch = %q, want %q", store.scopedBatch, reg.DefaultStampBatchID)
	}
}

// TestPutDocumentFallsBackToPlainPut proves a legacy store (no PutForRegistry)
// behaves exactly as before: plain Put with the registry's default batch id.
func TestPutDocumentFallsBackToPlainPut(t *testing.T) {
	ctx := context.Background()
	store := &recordingLegacyStore{}
	reg := Registry{ID: 9, DefaultStampBatchID: "batch-legacy"}

	ref, err := putDocument(ctx, store, reg, []byte("payload"))
	if err != nil {
		t.Fatalf("putDocument: %v", err)
	}
	if ref != "legacy-ref" {
		t.Fatalf("ref = %q, want the legacy ref", ref)
	}
	if !store.putCalled {
		t.Fatal("plain Put must be used for a legacy store")
	}
	if store.putBatch != reg.DefaultStampBatchID {
		t.Fatalf("plain Put batch = %q, want the registry default %q", store.putBatch, reg.DefaultStampBatchID)
	}
}
