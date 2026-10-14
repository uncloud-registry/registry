package controlplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// verifyingChunkStore wraps a Memory and, before storing every chunk, verifies
// that the chunk's postage stamp recovers to the expected registry owner
// address. It counts Gets and Puts so a test can assert zero side effects.
type verifyingChunkStore struct {
	inner    *chunkstore.Memory
	ownerHex string
	mu       sync.Mutex
	gets     int
	puts     int
}

func newVerifyingChunkStore(ownerHex string) *verifyingChunkStore {
	return &verifyingChunkStore{inner: chunkstore.NewMemory(), ownerHex: ownerHex}
}

func (v *verifyingChunkStore) Put(_ context.Context, ch swarm.Chunk) error {
	v.mu.Lock()
	v.puts++
	v.mu.Unlock()
	if ch.Stamp() == nil {
		return errors.New("verifying store: chunk has no stamp")
	}
	owner, err := postage.RecoverBatchOwner(ch.Address(), ch.Stamp())
	if err != nil {
		return fmt.Errorf("verifying store: recover batch owner: %w", err)
	}
	if hex.EncodeToString(owner) != v.ownerHex {
		return errors.New("verifying store: stamp owner does not match the registry owner")
	}
	return v.inner.Put(context.Background(), ch)
}

func (v *verifyingChunkStore) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	v.mu.Lock()
	v.gets++
	v.mu.Unlock()
	return v.inner.Get(context.Background(), a)
}

func (v *verifyingChunkStore) counts() (gets, puts int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.gets, v.puts
}

func TestChunkObjectStoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	for _, size := range []int{1, 5000, 100 * 1024} {
		data := make([]byte, size)
		if _, err := rand.Read(data); err != nil {
			t.Fatalf("rand %d bytes: %v", size, err)
		}
		ref, err := objects.Put(ctx, data, w.batch)
		if err != nil {
			t.Fatalf("put %d bytes: %v", size, err)
		}
		if len(ref) != 64 || !isHexString(ref) {
			t.Fatalf("put %d bytes: ref = %q, want 64 hex", size, ref)
		}
		got, err := objects.Get(ctx, ref)
		if err != nil {
			t.Fatalf("get %d bytes: %v", size, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("round trip %d bytes: got %d bytes, want %d", size, len(got), len(data))
		}
		// ReadBounded at the exact size succeeds; below it must fail closed.
		at, err := objects.ReadBounded(ctx, ref, int64(size))
		if err != nil {
			t.Fatalf("bounded read at size %d: %v", size, err)
		}
		if !bytes.Equal(at, data) {
			t.Fatalf("bounded read at size %d returned different bytes", size)
		}
		if _, err := objects.ReadBounded(ctx, ref, int64(size-1)); err == nil {
			t.Fatalf("bounded read below size %d must fail", size)
		}
	}
}

func TestChunkObjectStoreAbsentRefNotFound(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	_, err := objects.Get(ctx, randHexN(t, 32))
	if !errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("absent ref: err = %v, want ErrDocumentNotFound", err)
	}
}

func TestChunkObjectStoreUnknownBatchPreSideEffectZeroPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	_, err := objects.Put(ctx, []byte("payload"), strings.Repeat("ab", 32))
	if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
		t.Fatalf("unknown batch: err = %v, want ErrUploaderPreSideEffect", err)
	}
	if _, puts := vs.counts(); puts != 0 {
		t.Fatalf("unknown batch must do zero puts, got %d", puts)
	}
}

func TestChunkObjectStoreMalformedBatchPreSideEffectZeroPuts(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	_, err := objects.Put(ctx, []byte("payload"), "nothex")
	if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
		t.Fatalf("malformed batch: err = %v, want ErrUploaderPreSideEffect", err)
	}
	if _, puts := vs.counts(); puts != 0 {
		t.Fatalf("malformed batch must do zero puts, got %d", puts)
	}
}

func TestChunkObjectStoreStamperFailureNoRef(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	vs := newVerifyingChunkStore(w.owner)
	// A stamper Service with no key source fails every StampMany call after the
	// batch ownership check, so the put fails during stamping.
	keyless := stamper.NewService(w.store.DB, stamper.Options{})
	objects := NewChunkObjectStore(w.store, vs, keyless)

	data := make([]byte, 4096)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("rand: %v", err)
	}
	ref, err := objects.Put(ctx, data, w.batch)
	if err == nil {
		t.Fatal("a stamper failure must fail the put")
	}
	if ref != "" {
		t.Fatalf("a failed put must not return a ref, got %q", ref)
	}
}

func TestChunkObjectStorePutForRegistryRefusesAnotherRegistrysBatch(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t) // batch w.batch belongs to w.registry
	vs := newVerifyingChunkStore(w.owner)
	objects := NewChunkObjectStore(w.store, vs, w.stamper)

	other := w.registry.ID + 1000
	_, err := objects.PutForRegistry(ctx, other, []byte("payload"), w.batch)
	if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
		t.Fatalf("another registry's batch: err = %v, want ErrUploaderPreSideEffect", err)
	}
	if _, puts := vs.counts(); puts != 0 {
		t.Fatalf("refused upload must do zero puts, got %d", puts)
	}
	ref, err := objects.PutForRegistry(ctx, w.registry.ID, []byte("payload"), w.batch)
	if err != nil || len(ref) != 64 {
		t.Fatalf("own batch: ref=%q err=%v", ref, err)
	}
}

func TestChunkObjectStoreNilDependenciesFailClosed(t *testing.T) {
	ctx := context.Background()
	w := newChunkFeedWorld(t)
	var typedNil *chunkstore.Memory
	for name, o := range map[string]*ChunkObjectStore{
		"nil chunks":  NewChunkObjectStore(w.store, nil, w.stamper),
		"typed nil":   NewChunkObjectStore(w.store, typedNil, w.stamper),
		"nil stamper": NewChunkObjectStore(w.store, chunkstore.NewMemory(), nil),
		"nil store":   NewChunkObjectStore(nil, chunkstore.NewMemory(), w.stamper),
	} {
		if _, err := o.Put(ctx, []byte("x"), w.batch); !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("%s: Put err = %v, want ErrUploaderPreSideEffect", name, err)
		}
		if _, err := o.PutForRegistry(ctx, w.registry.ID, []byte("x"), w.batch); !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("%s: PutForRegistry err = %v, want ErrUploaderPreSideEffect", name, err)
		}
		if name == "nil chunks" || name == "typed nil" {
			if _, err := o.Get(ctx, strings.Repeat("ab", 32)); err == nil {
				t.Fatalf("%s: Get must fail closed", name)
			}
			if _, err := o.ReadBounded(ctx, strings.Repeat("ab", 32), 100); err == nil {
				t.Fatalf("%s: ReadBounded must fail closed", name)
			}
		}
	}
}

func TestChunkObjectStoreCancelledLookupKeepsContextClass(t *testing.T) {
	w := newChunkFeedWorld(t)
	objects := NewChunkObjectStore(w.store, chunkstore.NewMemory(), w.stamper)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := objects.Put(ctx, []byte("x"), w.batch)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lookup: err = %v, want context.Canceled", err)
	}
}
