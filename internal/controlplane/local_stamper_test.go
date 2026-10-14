package controlplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

func TestLocalBatchStamperRoundTrip(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	var batchID [32]byte
	if _, err := rand.Read(batchID[:]); err != nil {
		t.Fatalf("rand batch: %v", err)
	}
	exp := time.Now().Add(24 * time.Hour)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, &exp)

	ls := LocalBatchStamper{Svc: w.stamper, RegistryID: w.registry.ID, BatchID: batchID}

	var addrBytes [32]byte
	if _, err := rand.Read(addrBytes[:]); err != nil {
		t.Fatalf("rand addr: %v", err)
	}
	addr := swarm.NewAddress(addrBytes[:])
	items := []chunkstore.Item{{Addr: addr, ID: addr}}

	stamps, err := ls.StampMany(ctx, items)
	if err != nil {
		t.Fatalf("StampMany: %v", err)
	}
	if len(stamps) != 1 {
		t.Fatalf("got %d stamps, want 1", len(stamps))
	}
	raw, err := stamps[0].MarshalBinary()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(raw) != postage.StampSize {
		t.Fatalf("stamp length = %d, want %d", len(raw), postage.StampSize)
	}
	var ps postage.Stamp
	if err := ps.UnmarshalBinary(raw); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !bytes.Equal(ps.BatchID(), batchID[:]) {
		t.Fatal("stamp batch id mismatch")
	}
	owner, err := postage.RecoverBatchOwner(addr, &ps)
	if err != nil {
		t.Fatalf("recover owner: %v", err)
	}
	if !bytes.Equal(owner, w.owner) {
		t.Fatal("recovered owner does not match the registry signer owner")
	}

	// Single Stamp delegates to StampMany.
	single, err := ls.Stamp(ctx, addr, addr)
	if err != nil {
		t.Fatalf("Stamp: %v", err)
	}
	if single == nil {
		t.Fatal("Stamp returned a nil stamp")
	}
}

func TestLocalBatchStamperNoServiceFails(t *testing.T) {
	ls := LocalBatchStamper{}
	_, err := ls.StampMany(context.Background(), []chunkstore.Item{{}})
	if err == nil {
		t.Fatal("expected an error with no stamper service")
	}
}
