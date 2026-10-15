package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
)

// seedSecondRegistry creates a second fully-keyed registry in the world so a
// batch's owning registry can be told apart from every other registry.
func seedSecondRegistry(t *testing.T, store *Store, ownerUserID int64) Registry {
	t.Helper()
	raw, ownerHex := newFeedKeyAndOwner(t)
	reg, err := store.CreateRegistry(context.Background(), Registry{
		Slug: "stampreg2", Host: "stampreg2.test", ENSName: "stampreg2.eth",
		OwnerUserID: ownerUserID, FeedOwnerAddress: ownerHex,
		DefaultStampBatchID: "batch-2", AnonymousPull: true,
	}, newTestFeedKeyCipherForStore(t), raw)
	if err != nil {
		t.Fatalf("create second registry: %v", err)
	}
	return reg
}

// newFeedKeyAndOwner generates a fresh feed key and its "0x"-prefixed Ethereum
// address, matching the fixture pattern newStampWorld uses for the first
// registry.
func newFeedKeyAndOwner(t *testing.T) (raw []byte, ownerHex string) {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	raw, err = crypto.EncodeSecp256k1PrivateKey(key)
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}
	addr, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	return raw, "0x" + hex.EncodeToString(addr)
}

func TestFindRegistryByStampBatchResolvesOwner(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	second := seedSecondRegistry(t, w.store, w.registry.OwnerUserID)
	var batchA, batchB [32]byte
	for i := range batchA {
		batchA[i] = byte(i + 1)
		batchB[i] = byte(0x80 + i)
	}
	insertStampBatch(t, w.store.DB, batchA, w.registry.ID, 20, nil)
	insertStampBatch(t, w.store.DB, batchB, second.ID, 20, nil)

	got, err := w.store.FindRegistryByStampBatch(ctx, batchA)
	if err != nil {
		t.Fatalf("FindRegistryByStampBatch: %v", err)
	}
	if got.ID != w.registry.ID || got.FeedOwnerAddress != w.registry.FeedOwnerAddress {
		t.Fatalf("batch A resolved to registry %+v, want the owning registry", got)
	}
	gotB, err := w.store.FindRegistryByStampBatch(ctx, batchB)
	if err != nil {
		t.Fatalf("FindRegistryByStampBatch B: %v", err)
	}
	if gotB.ID != second.ID {
		t.Fatalf("batch B resolved to registry %d, want the foreign owner %d", gotB.ID, second.ID)
	}
	if got.ID == gotB.ID {
		t.Fatal("two differently-owned batches must not resolve to the same registry")
	}
}

func TestFindRegistryByStampBatchUnknownIsDataFree(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	var unknown [32]byte
	unknown[0] = 0x5A

	_, err := w.store.FindRegistryByStampBatch(ctx, unknown)
	if !errors.Is(err, ErrUnknownStampBatch) {
		t.Fatalf("unknown batch err = %v, want ErrUnknownStampBatch", err)
	}
	if err == nil {
		t.Fatal("unknown batch must fail")
	}
	for _, leak := range []string{hex.EncodeToString(unknown[:]), "sql", "no rows"} {
		if strings.Contains(err.Error(), leak) {
			t.Fatalf("error leaks %q: %v", leak, err)
		}
	}
}

func TestFindRegistryByStampBatchCancellationDiscoverable(t *testing.T) {
	w := newStampWorld(t)
	var batch [32]byte
	batch[0] = 1
	insertStampBatch(t, w.store.DB, batch, w.registry.ID, 20, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := w.store.FindRegistryByStampBatch(ctx, batch)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lookup err = %v, want context.Canceled", err)
	}
}

func TestFindRegistryByStampBatchNilStoreFailsClosed(t *testing.T) {
	var store *Store
	if _, err := store.FindRegistryByStampBatch(context.Background(), [32]byte{}); err == nil {
		t.Fatal("a typed-nil store must fail closed, not panic")
	}
}
