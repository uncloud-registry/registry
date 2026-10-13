package stamper

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// fakeKeySource is a test KeySource over one secp256k1 key. It records how many
// times SignerFor is asked and can be told to fail on a given call, so tests can
// prove the signer is fetched per call and never cached.
type fakeKeySource struct {
	mu             sync.Mutex
	key            *ecdsa.PrivateKey
	base           crypto.Signer
	owner          []byte
	signerForCalls int
	lastRegistryID int64
	failSignerFor  int // 1-based SignerFor call to fail; 0 = never

	signCalls    int
	failSign     int // 1-based global Sign call to fail; 0 = never
	cancelAtSign int // 1-based global Sign call that cancels the ctx; 0 = never
	cancel       context.CancelFunc
}

func newFakeKeySource(t *testing.T) *fakeKeySource {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate secp256k1 key: %v", err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	return &fakeKeySource{key: key, base: crypto.NewDefaultSigner(key), owner: owner}
}

func (f *fakeKeySource) SignerFor(_ context.Context, registryID int64) (crypto.Signer, error) {
	f.mu.Lock()
	f.signerForCalls++
	n := f.signerForCalls
	f.lastRegistryID = registryID
	fail := f.failSignerFor
	f.mu.Unlock()
	if fail != 0 && n == fail {
		return nil, errors.New("injected key-source failure")
	}
	return &fakeSigner{Signer: f.base, ks: f}, nil
}

func (f *fakeKeySource) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.signerForCalls
}

func (f *fakeKeySource) signs() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.signCalls
}

// fakeSigner wraps a real signer to inject failures and record Sign calls.
type fakeSigner struct {
	crypto.Signer
	ks *fakeKeySource
}

func (f *fakeSigner) Sign(data []byte) ([]byte, error) {
	f.ks.mu.Lock()
	f.ks.signCalls++
	n := f.ks.signCalls
	fail := f.ks.failSign
	cancelAt := f.ks.cancelAtSign
	cancel := f.ks.cancel
	f.ks.mu.Unlock()
	if fail != 0 && n == fail {
		return nil, errors.New("injected sign failure")
	}
	if cancelAt != 0 && n == cancelAt && cancel != nil {
		cancel()
	}
	return f.ks.base.Sign(data)
}

// validateStamp applies the full Bee oracle to one serialised stamp.
func validateStamp(raw []byte, a [32]byte, owner, batchID []byte, depth, bucketDepth uint8) error {
	if len(raw) != postage.StampSize {
		return fmt.Errorf("stamp length %d, want %d", len(raw), postage.StampSize)
	}
	var s postage.Stamp
	if err := s.UnmarshalBinary(raw); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}
	if !bytes.Equal(s.BatchID(), batchID) {
		return errors.New("batch ID mismatch")
	}
	rec, err := postage.RecoverBatchOwner(swarm.NewAddress(a[:]), &s)
	if err != nil {
		return fmt.Errorf("recover owner: %w", err)
	}
	if !bytes.Equal(rec, owner) {
		return errors.New("recovered owner mismatch")
	}
	if err := s.Valid(swarm.NewAddress(a[:]), owner, depth, bucketDepth, true); err != nil {
		return fmt.Errorf("stamp.Valid: %w", err)
	}
	return nil
}

// stampSlots decodes the (bucket, index) of each stamp.
func stampSlots(t *testing.T, stamps [][]byte) [][2]uint32 {
	t.Helper()
	out := make([][2]uint32, len(stamps))
	for i, raw := range stamps {
		var s postage.Stamp
		if err := s.UnmarshalBinary(raw); err != nil {
			t.Fatalf("stamp %d unmarshal: %v", i, err)
		}
		b, idx := postage.BucketIndexFromBytes(s.Index())
		out[i] = [2]uint32{b, idx}
	}
	return out
}

func insertRegistry(t *testing.T, db *sql.DB, id int64) {
	t.Helper()
	if _, err := db.Exec(`insert into registries (id) values (?)`, id); err != nil {
		t.Fatalf("insert registry %d: %v", id, err)
	}
}

// TestStampManyOracle is the primary oracle: every stamp we issue must verify
// with Bee's own postage package for both CAC and SOC-style items.
func TestStampManyOracle(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1000)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{Keys: ks})
	ctx := context.Background()

	rng := rand.New(rand.NewSource(2_000_000))
	const n = 200
	items := make([]Item, n)
	addrs := make([][32]byte, n)
	for i := 0; i < n; i++ {
		var a [32]byte
		_, _ = rng.Read(a[:])
		addrs[i] = a
		if i%4 == 0 {
			var id [32]byte
			_, _ = rng.Read(id[:])
			id[0], id[1] = a[0], a[1]
			id[2] ^= 0xff // ensure id != addr for the SOC-style case
			items[i] = Item{Addr: a, ID: id}
		} else {
			items[i] = cac(a)
		}
	}

	stamps, err := svc.StampMany(ctx, 1, batchID, items)
	if err != nil {
		t.Fatalf("StampMany: %v", err)
	}
	if len(stamps) != n {
		t.Fatalf("got %d stamps, want %d", len(stamps), n)
	}
	for i, raw := range stamps {
		if err := validateStamp(raw, addrs[i], ks.owner, batchID[:], 20, 16); err != nil {
			t.Fatalf("oracle item %d: %v", i, err)
		}
	}
}

// pair is one (request address, identity address) fed to both stampers.
type pair struct{ addr, id [32]byte }

// crossCheckPairs builds 300 pairs over a small set of addresses that collide in
// a few buckets, with repeated IDs (reuse) and SOC pairs (same addr, distinct
// id). Each bucket stays well under the depth-20 bound of 16 distinct IDs.
func crossCheckPairs() []pair {
	var base []pair
	for _, b := range []uint16{0x1122, 0x3344, 0x5566, 0x7788} {
		for tag := 1; tag <= 12; tag++ {
			a := addr(b, uint16(tag))
			base = append(base, pair{addr: a, id: a}) // CAC
		}
		a := addr(b, 1) // SOC: same addr as tag 1, distinct identity address.
		var id [32]byte
		id[0], id[1], id[2] = byte(b>>8), byte(b), 0xee
		base = append(base, pair{addr: a, id: id})
	}
	out := make([]pair, 0, 300)
	for i := 0; i < 300; i++ {
		out = append(out, base[i%len(base)])
	}
	return out
}

// memStore is a minimal in-memory storage.Store for Bee's stamper. It is keyed
// by Namespace()+"/"+ID() and stores item.Marshal() bytes; Get unmarshals into
// the passed item. The other methods are simple stubs.
type memStore struct {
	mu sync.Mutex
	m  map[string][]byte
}

func newMemStore() *memStore { return &memStore{m: map[string][]byte{}} }

func memKey(k storage.Key) string { return k.Namespace() + "/" + k.ID() }

func (s *memStore) Get(it storage.Item) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.m[memKey(it)]
	if !ok {
		return storage.ErrNotFound
	}
	return it.Unmarshal(b)
}

func (s *memStore) Put(it storage.Item) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := it.Marshal()
	if err != nil {
		return err
	}
	s.m[memKey(it)] = b
	return nil
}

func (s *memStore) Has(k storage.Key) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[memKey(k)]
	return ok, nil
}

func (s *memStore) GetSize(k storage.Key) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.m[memKey(k)]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return len(b), nil
}

func (s *memStore) Iterate(storage.Query, storage.IterateFn) error { return nil }

func (s *memStore) Count(storage.Key) (int, error) { return 0, nil }

func (s *memStore) Delete(it storage.Item) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, memKey(it))
	return nil
}

func (s *memStore) Close() error { return nil }

// TestStampManyBeeCrossCheck feeds the SAME ordered list to a real Bee stamper
// and to StampMany and requires the (bucket, within-bucket index) sequence to be
// identical at every position.
func TestStampManyBeeCrossCheck(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1001)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{Keys: ks})
	ctx := context.Background()

	issuer := postage.NewStampIssuer("t", "", batchID[:], big.NewInt(1), 20, 16, 0, true)
	beeStamper := postage.NewStamper(newMemStore(), issuer, crypto.NewDefaultSigner(ks.key))

	pairs := crossCheckPairs()
	items := make([]Item, len(pairs))
	for i, p := range pairs {
		items[i] = Item{Addr: p.addr, ID: p.id}
	}
	ourStamps, err := svc.StampMany(ctx, 1, batchID, items)
	if err != nil {
		t.Fatalf("StampMany: %v", err)
	}
	if len(ourStamps) != len(pairs) {
		t.Fatalf("got %d stamps, want %d", len(ourStamps), len(pairs))
	}

	for i, p := range pairs {
		beeStamp, err := beeStamper.Stamp(swarm.NewAddress(p.addr[:]), swarm.NewAddress(p.id[:]))
		if err != nil {
			t.Fatalf("bee stamp %d: %v", i, err)
		}
		var ours postage.Stamp
		if err := ours.UnmarshalBinary(ourStamps[i]); err != nil {
			t.Fatalf("our stamp %d unmarshal: %v", i, err)
		}
		ourBucket, ourIdx := postage.BucketIndexFromBytes(ours.Index())
		beeBucket, beeIdx := postage.BucketIndexFromBytes(beeStamp.Index())
		if ourBucket != beeBucket || ourIdx != beeIdx {
			t.Fatalf("position %d: ours (bucket=%d idx=%d) != bee (bucket=%d idx=%d)",
				i, ourBucket, ourIdx, beeBucket, beeIdx)
		}
	}
}

// TestStampManyBeeCrossCheckBucketFull pins the bucket-full position to Bee's
// own stamper on a depth-17 immutable batch (2 slots per bucket).
func TestStampManyBeeCrossCheckBucketFull(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1002)
	insertBatchRow(t, db, batchID, 17, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{Keys: ks})
	ctx := context.Background()

	issuer := postage.NewStampIssuer("t", "", batchID[:], big.NewInt(1), 17, 16, 0, true)
	beeStamper := postage.NewStamper(newMemStore(), issuer, crypto.NewDefaultSigner(ks.key))

	items := []Item{
		{Addr: addr(0x0a0b, 1), ID: i32(1)},
		{Addr: addr(0x0a0b, 2), ID: i32(2)},
		{Addr: addr(0x0a0b, 3), ID: i32(3)},
	}
	beeFullAt, ourFullAt := -1, -1
	for i, it := range items {
		_, beeErr := beeStamper.Stamp(swarm.NewAddress(it.Addr[:]), swarm.NewAddress(it.ID[:]))
		_, ourErr := svc.StampMany(ctx, 1, batchID, []Item{it})
		if beeFullAt == -1 && errors.Is(beeErr, postage.ErrBucketFull) {
			beeFullAt = i
		}
		if ourFullAt == -1 && errors.Is(ourErr, ErrBucketFull) {
			ourFullAt = i
		}
		if !errors.Is(beeErr, postage.ErrBucketFull) && beeErr != nil {
			t.Fatalf("bee stamp %d: %v", i, beeErr)
		}
		if !errors.Is(ourErr, ErrBucketFull) && ourErr != nil {
			t.Fatalf("our stamp %d: %v", i, ourErr)
		}
	}
	if beeFullAt != 2 {
		t.Fatalf("bee bucket-full position = %d, want 2", beeFullAt)
	}
	if beeFullAt != ourFullAt {
		t.Fatalf("bucket-full position mismatch: bee=%d our=%d", beeFullAt, ourFullAt)
	}
}

// TestStampManyReuseKeepsIndexLaterTimestamp covers reuse and the monotonic
// timestamp guard under a frozen clock.
func TestStampManyReuseKeepsIndexLaterTimestamp(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1003)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	fixed := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return fixed }})
	ctx := context.Background()

	item := cac(addr(0x1234, 1))
	first, err := svc.StampMany(ctx, 1, batchID, []Item{item})
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := svc.StampMany(ctx, 1, batchID, []Item{item})
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	var s1, s2 postage.Stamp
	if err := s1.UnmarshalBinary(first[0]); err != nil {
		t.Fatal(err)
	}
	if err := s2.UnmarshalBinary(second[0]); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(s1.Index(), s2.Index()) {
		t.Fatalf("reused item changed index: %x -> %x", s1.Index(), s2.Index())
	}
	ts1 := postage.TimestampFromBytes(s1.Timestamp())
	ts2 := postage.TimestampFromBytes(s2.Timestamp())
	if ts2 <= ts1 {
		t.Fatalf("reused timestamp not strictly later: %d <= %d", ts2, ts1)
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("reuse wrote a row: count=%d", n)
	}

	// One call, frozen clock: distinct items must still get distinct, strictly
	// increasing timestamps.
	items := []Item{cac(addr(0x2001, 1)), cac(addr(0x2002, 1)), cac(addr(0x2003, 1))}
	third, err := svc.StampMany(ctx, 1, batchID, items)
	if err != nil {
		t.Fatalf("third: %v", err)
	}
	var prev uint64
	for i, raw := range third {
		var s postage.Stamp
		if err := s.UnmarshalBinary(raw); err != nil {
			t.Fatal(err)
		}
		ts := postage.TimestampFromBytes(s.Timestamp())
		if i > 0 && ts <= prev {
			t.Fatalf("timestamps not strictly increasing at %d: %d <= %d", i, ts, prev)
		}
		prev = ts
	}
}

// TestStampManyOwnershipAndLimits covers ownership, item limits and the nil key
// source, always checking that nothing is reserved and the key source is not
// consulted when it must not be.
func TestStampManyOwnershipAndLimits(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()

	t.Run("wrong-registry", func(t *testing.T) {
		batchID := i32(1010)
		insertBatchRow(t, db, batchID, 20, nil) // registry_id = 1
		insertRegistry(t, db, 2)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks})
		_, err := svc.StampMany(ctx, 2, batchID, []Item{cac(addr(0, 1))})
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("got %v, want ErrForbidden", err)
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("forbidden call reserved %d rows", n)
		}
		if ks.calls() != 0 {
			t.Fatalf("key source called %d times on a forbidden batch", ks.calls())
		}
	})

	t.Run("unknown-batch", func(t *testing.T) {
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks})
		_, err := svc.StampMany(ctx, 1, i32(1011), []Item{cac(addr(0, 1))})
		if !errors.Is(err, ErrBatchUnknown) {
			t.Fatalf("got %v, want ErrBatchUnknown", err)
		}
		if ks.calls() != 0 {
			t.Fatalf("key source called %d times for an unknown batch", ks.calls())
		}
	})

	t.Run("expired", func(t *testing.T) {
		batchID := i32(1012)
		past := time.Now().Add(-time.Hour)
		insertBatchRow(t, db, batchID, 20, &past)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks})
		_, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0, 1))})
		if !errors.Is(err, ErrBatchExpired) {
			t.Fatalf("got %v, want ErrBatchExpired", err)
		}
		if ks.signs() != 0 {
			t.Fatalf("expired batch was signed %d times", ks.signs())
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("expired batch reserved %d rows", n)
		}
	})

	t.Run("too-many-items", func(t *testing.T) {
		batchID := i32(1013)
		insertBatchRow(t, db, batchID, 20, nil)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks})
		items := make([]Item, MaxItemsPerRequest+1)
		_, err := svc.StampMany(ctx, 1, batchID, items)
		if !errors.Is(err, ErrTooManyItems) {
			t.Fatalf("got %v, want ErrTooManyItems", err)
		}
		if ks.calls() != 0 {
			t.Fatalf("key source called %d times for too many items", ks.calls())
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("too-many call reserved %d rows", n)
		}
	})

	t.Run("zero-items", func(t *testing.T) {
		batchID := i32(1014)
		insertBatchRow(t, db, batchID, 20, nil)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks})
		stamps, err := svc.StampMany(ctx, 1, batchID, nil)
		if err != nil {
			t.Fatalf("zero items: %v", err)
		}
		if stamps == nil || len(stamps) != 0 {
			t.Fatalf("zero items: got %#v, want empty non-nil slice", stamps)
		}
	})

	t.Run("nil-key-source", func(t *testing.T) {
		batchID := i32(1015)
		insertBatchRow(t, db, batchID, 20, nil)
		svc := NewService(db, Options{})
		_, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0, 1))})
		if err == nil {
			t.Fatal("expected an error for a nil key source")
		}
		if n := countRows(t, db, batchID); n != 0 {
			t.Fatalf("nil key source reserved %d rows", n)
		}
	})
}

// TestStampManySigningFailureBurnsSlots injects a Sign failure after the
// reservation committed and proves the slots stay burned while a retry reuses
// the same indexes.
func TestStampManySigningFailureBurnsSlots(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	items := []Item{
		{Addr: addr(0x3001, 1), ID: i32(5001)},
		{Addr: addr(0x3001, 2), ID: i32(5002)},
		{Addr: addr(0x3002, 1), ID: i32(5003)},
	}

	// Injected deterministic clocks, never wall-clock: the retry must get a later
	// timestamp than the clean run even if the system clock is adjusted backwards
	// between the two Services.
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cleanBatch := i32(1020)
	insertBatchRow(t, db, cleanBatch, 20, nil)
	clean := NewService(db, Options{Keys: newFakeKeySource(t), Now: func() time.Time { return base }})
	cleanStamps, err := clean.StampMany(ctx, 1, cleanBatch, items)
	if err != nil {
		t.Fatalf("clean run: %v", err)
	}
	want := stampSlots(t, cleanStamps)

	failBatch := i32(1021)
	insertBatchRow(t, db, failBatch, 20, nil)
	ks := newFakeKeySource(t)
	ks.failSign = 2
	svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return base.Add(2 * time.Second) }})
	stamps, err := svc.StampMany(ctx, 1, failBatch, items)
	if err == nil {
		t.Fatal("expected the injected sign failure to surface")
	}
	if stamps != nil {
		t.Fatalf("sign failure returned %d stamps, want none", len(stamps))
	}
	if n := countRows(t, db, failBatch); n != len(items) {
		t.Fatalf("sign failure left %d rows, want %d burned", n, len(items))
	}

	ks.failSign = 0
	retry, err := svc.StampMany(ctx, 1, failBatch, items)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	got := stampSlots(t, retry)
	if len(got) != len(want) {
		t.Fatalf("retry returned %d stamps, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("retry slot %d = %v, want %v", i, got[i], want[i])
		}
	}
	if n := countRows(t, db, failBatch); n != len(items) {
		t.Fatalf("retry wrote a row: count=%d want %d", n, len(items))
	}
	// New timestamps: the fail Service's injected clock is later than the clean
	// Service's, so this does not depend on wall-clock time.
	var cleanTS, retryTS postage.Stamp
	if err := cleanTS.UnmarshalBinary(cleanStamps[0]); err != nil {
		t.Fatal(err)
	}
	if err := retryTS.UnmarshalBinary(retry[0]); err != nil {
		t.Fatal(err)
	}
	if postage.TimestampFromBytes(retryTS.Timestamp()) <= postage.TimestampFromBytes(cleanTS.Timestamp()) {
		t.Fatal("retry did not get a later timestamp")
	}

	// No slot was skipped: a new id in bucket 0x3001 continues after the two
	// burned slots.
	next, err := svc.StampMany(ctx, 1, failBatch, []Item{{Addr: addr(0x3001, 3), ID: i32(5004)}})
	if err != nil {
		t.Fatalf("next id: %v", err)
	}
	slots := stampSlots(t, next)
	if slots[0] != [2]uint32{0x3001, 2} {
		t.Fatalf("next id slot = %v, want {0x3001 2}", slots[0])
	}
}

// TestStampManySignerForFailureReservesNothing covers a key source that fails
// after the ownership check.
func TestStampManySignerForFailureReservesNothing(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1022)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	ks.failSignerFor = 1
	svc := NewService(db, Options{Keys: ks})

	_, err := svc.StampMany(context.Background(), 1, batchID, []Item{cac(addr(0x4001, 1))})
	if err == nil {
		t.Fatal("expected the key-source failure to surface")
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("key-source failure reserved %d rows", n)
	}
	if ks.signs() != 0 {
		t.Fatalf("key-source failure still signed %d times", ks.signs())
	}
}

// TestStampManyCtxCancelBetweenSigns cancels the context from inside the signer
// and proves the call stops, burns the slots and reuses the same indexes later.
func TestStampManyCtxCancelBetweenSigns(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	items := []Item{
		{Addr: addr(0x5001, 1), ID: i32(6001)},
		{Addr: addr(0x5001, 2), ID: i32(6002)},
		{Addr: addr(0x5001, 3), ID: i32(6003)},
		{Addr: addr(0x5001, 4), ID: i32(6004)},
	}

	cleanBatch := i32(1030)
	insertBatchRow(t, db, cleanBatch, 20, nil)
	clean := NewService(db, Options{Keys: newFakeKeySource(t)})
	cleanStamps, err := clean.StampMany(ctx, 1, cleanBatch, items)
	if err != nil {
		t.Fatalf("clean run: %v", err)
	}
	want := stampSlots(t, cleanStamps)

	batchID := i32(1031)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	cctx, cancel := context.WithCancel(context.Background())
	ks.cancelAtSign = 3
	ks.cancel = cancel
	svc := NewService(db, Options{Keys: ks})

	stamps, err := svc.StampMany(cctx, 1, batchID, items)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if stamps != nil {
		t.Fatalf("cancelled call returned %d stamps, want none", len(stamps))
	}
	if n := countRows(t, db, batchID); n != len(items) {
		t.Fatalf("cancelled call left %d rows, want %d burned", n, len(items))
	}

	ks.cancelAtSign = 0
	ks.cancel = nil
	retry, err := svc.StampMany(ctx, 1, batchID, items)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	got := stampSlots(t, retry)
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("retry slot %d = %v, want %v", i, got[i], want[i])
		}
	}
}

// TestStampManySignerNotCached proves the signer is fetched per call and never
// stored on the Service.
func TestStampManySignerNotCached(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1040)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{Keys: ks})
	ctx := context.Background()

	if _, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0x6001, 1))}); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if ks.calls() != 1 {
		t.Fatalf("SignerFor calls after first call = %d, want 1", ks.calls())
	}
	if _, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0x6002, 1))}); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if ks.calls() != 2 {
		t.Fatalf("SignerFor calls after second call = %d, want 2 (signer was cached)", ks.calls())
	}

	// A source that revokes on its second call leaves the second call with
	// nothing reserved.
	ks2 := newFakeKeySource(t)
	ks2.failSignerFor = 2
	svc2 := NewService(db, Options{Keys: ks2})
	if _, err := svc2.StampMany(ctx, 1, batchID, []Item{cac(addr(0x6003, 1))}); err != nil {
		t.Fatalf("revoking source first call: %v", err)
	}
	before := countRows(t, db, batchID)
	if _, err := svc2.StampMany(ctx, 1, batchID, []Item{cac(addr(0x6004, 1))}); err == nil {
		t.Fatal("expected the revoked key source to fail the second call")
	}
	if n := countRows(t, db, batchID); n != before {
		t.Fatalf("revoked second call reserved rows: before=%d after=%d", before, n)
	}
}

// TestStampManyConcurrentRace hammers StampMany from many goroutines on one
// batch; every slot must be unique and every stamp must pass the oracle.
func TestStampManyConcurrentRace(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1050)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{Keys: ks})
	ctx := context.Background()

	const (
		goroutines = 8
		calls      = 50
		perCall    = 20
	)
	var counter int64
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	slotsCh := make(chan [][2]uint32, goroutines)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			got := make([][2]uint32, 0, calls*perCall)
			for c := 0; c < calls; c++ {
				items := make([]Item, perCall)
				addrs := make([][32]byte, perCall)
				for i := range items {
					var a [32]byte
					_, _ = rng.Read(a[:24])
					n := atomic.AddInt64(&counter, 1)
					binary.BigEndian.PutUint64(a[24:], uint64(n))
					items[i] = cac(a)
					addrs[i] = a
				}
				stamps, err := svc.StampMany(ctx, 1, batchID, items)
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d call %d: %w", seed, c, err)
					return
				}
				for i, raw := range stamps {
					if err := validateStamp(raw, addrs[i], ks.owner, batchID[:], 20, 16); err != nil {
						errCh <- fmt.Errorf("goroutine %d call %d item %d: %w", seed, c, i, err)
						return
					}
					var s postage.Stamp
					if err := s.UnmarshalBinary(raw); err != nil {
						errCh <- err
						return
					}
					b, idx := postage.BucketIndexFromBytes(s.Index())
					got = append(got, [2]uint32{b, idx})
				}
			}
			slotsCh <- got
		}(int64(g + 1))
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent StampMany: %v", err)
	}
	close(slotsCh)

	seen := map[[2]uint32]struct{}{}
	var total int
	for got := range slotsCh {
		for _, s := range got {
			if _, dup := seen[s]; dup {
				t.Fatalf("slot %v handed out twice", s)
			}
			seen[s] = struct{}{}
			total++
		}
	}
	if total != goroutines*calls*perCall {
		t.Fatalf("got %d stamps, want %d", total, goroutines*calls*perCall)
	}
}

// TestStampManyConcurrentSameIDTimestampOrder pins per-batch issuance order.
// A commits a NEW reservation for X and pauses between its commit and its
// timestamp allocation; B then stamps the SAME X (a reuse). On the fixed code
// the timestamp is allocated under the per-batch mutex, so B blocks until A's
// timestamp is handed out and B is necessarily newer. On the old code A had
// already released the mutex when it paused, so B runs first and takes the
// SMALLER timestamp, which Bee's reserve (prev >= curr) then rejects.
func TestStampManyConcurrentSameIDTimestampOrder(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(1100)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	base := time.Unix(1_700_000_000, 0)
	svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return base }})
	ctx := context.Background()

	item := cac(addr(0x7001, 1))

	paused := make(chan struct{})
	resume := make(chan struct{})
	var hookCalls int32
	svc.beforeTimestampHook = func() {
		// Only the first caller (A) pauses; a later caller (B) must not block
		// here, so the old code's missing mutual exclusion is observable.
		if atomic.AddInt32(&hookCalls, 1) == 1 {
			close(paused)
			<-resume
		}
	}

	type result struct {
		ts  uint64
		idx [2]uint32
		err error
	}
	stamp := func() result {
		stamps, err := svc.StampMany(ctx, 1, batchID, []Item{item})
		if err != nil {
			return result{err: err}
		}
		var s postage.Stamp
		if err := s.UnmarshalBinary(stamps[0]); err != nil {
			return result{err: err}
		}
		b, idx := postage.BucketIndexFromBytes(s.Index())
		return result{ts: postage.TimestampFromBytes(s.Timestamp()), idx: [2]uint32{b, idx}}
	}

	aCh := make(chan result, 1)
	go func() { aCh <- stamp() }()

	select {
	case <-paused:
	case <-time.After(10 * time.Second):
		t.Fatal("A never reached the point between its commit and its timestamp allocation")
	}

	bCh := make(chan result, 1)
	go func() { bCh <- stamp() }()

	// B-start barrier: SignerFor runs right before Reserve, so a second call
	// proves B passed the ownership check and is about to contend for the batch.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ks.mu.Lock()
		n := ks.signerForCalls
		ks.mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("B never reached SignerFor")
		}
		time.Sleep(time.Millisecond)
	}

	// While A is paused on the fixed code it still holds the per-batch mutex,
	// so B cannot finish; on the old code B proceeds and finishes.
	select {
	case r := <-bCh:
		t.Fatalf("B completed while A held the batch mutex after its commit: %+v", r)
	case <-time.After(250 * time.Millisecond):
	}

	close(resume)
	var ra, rb result
	for i := 0; i < 2; i++ {
		select {
		case ra = <-aCh:
		case rb = <-bCh:
		case <-time.After(10 * time.Second):
			t.Fatal("A and B did not both finish within 10s after resume")
		}
	}
	if ra.err != nil || rb.err != nil {
		t.Fatalf("stamps: A err=%v B err=%v", ra.err, rb.err)
	}
	if ra.idx != rb.idx {
		t.Fatalf("reuse changed the slot: A=%v B=%v", ra.idx, rb.idx)
	}
	if rb.ts <= ra.ts {
		t.Fatalf("timestamp order violated: B=%d not newer than A=%d", rb.ts, ra.ts)
	}
}

// TestStampManyTimestampRange pins the clock-range guard: a clock at or before
// the Unix epoch, and a lastTS already at the int64 maximum, both fail with
// errTimestampRange after the commit, never wrapping or signing; the slots stay
// burned and a retry with a good clock reuses the same indexes.
func TestStampManyTimestampRange(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()

	t.Run("epoch-clock", func(t *testing.T) {
		batchID := i32(1110)
		insertBatchRow(t, db, batchID, 20, nil)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return time.Unix(0, 0) }})
		items := []Item{
			{Addr: addr(0x7101, 1), ID: i32(7001)},
			{Addr: addr(0x7101, 2), ID: i32(7002)},
		}
		if _, err := svc.StampMany(ctx, 1, batchID, items); !errors.Is(err, errTimestampRange) {
			t.Fatalf("got %v, want errTimestampRange", err)
		}
		if ks.signs() != 0 {
			t.Fatalf("range error still signed %d times", ks.signs())
		}
		if n := countRows(t, db, batchID); n != len(items) {
			t.Fatalf("range error left %d rows, want %d burned", n, len(items))
		}

		// A good clock retry reuses the burned indexes.
		svc.now = func() time.Time { return time.Unix(1_700_000_000, 0) }
		stamps, err := svc.StampMany(ctx, 1, batchID, items)
		if err != nil {
			t.Fatalf("retry with a good clock: %v", err)
		}
		got := stampSlots(t, stamps)
		if got[0] != [2]uint32{0x7101, 0} || got[1] != [2]uint32{0x7101, 1} {
			t.Fatalf("retry slots = %v, want [{0x7101 0} {0x7101 1}]", got)
		}
		if n := countRows(t, db, batchID); n != len(items) {
			t.Fatalf("retry wrote rows: count=%d want %d", n, len(items))
		}
	})

	t.Run("negative-clock", func(t *testing.T) {
		batchID := i32(1111)
		insertBatchRow(t, db, batchID, 20, nil)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return time.Unix(-1, 0) }})
		if _, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0x7102, 1))}); !errors.Is(err, errTimestampRange) {
			t.Fatalf("got %v, want errTimestampRange", err)
		}
		if ks.signs() != 0 {
			t.Fatalf("range error still signed %d times", ks.signs())
		}
		if n := countRows(t, db, batchID); n != 1 {
			t.Fatalf("range error left %d rows, want 1 burned", n)
		}
	})

	t.Run("lastTS-maxint", func(t *testing.T) {
		batchID := i32(1112)
		insertBatchRow(t, db, batchID, 20, nil)
		ks := newFakeKeySource(t)
		svc := NewService(db, Options{Keys: ks, Now: func() time.Time { return time.Unix(1_700_000_000, 0) }})
		svc.lastTS = math.MaxInt64
		if _, err := svc.StampMany(ctx, 1, batchID, []Item{cac(addr(0x7103, 1))}); !errors.Is(err, errTimestampRange) {
			t.Fatalf("got %v, want errTimestampRange", err)
		}
		if svc.lastTS != math.MaxInt64 {
			t.Fatalf("lastTS changed on wrap: %d", svc.lastTS)
		}
		if n := countRows(t, db, batchID); n != 1 {
			t.Fatalf("wrap error left %d rows, want 1 burned", n)
		}
	})
}
