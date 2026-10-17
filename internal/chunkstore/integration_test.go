//go:build integration

// TestGatewayRoundTrip is an opt-in end-to-end check against real Bee gateways.
//
// Run:
//
//	CHUNKSTORE_GATEWAYS=https://gw.example.com \
//	STAMP_BATCH_ID=<64 hex chars> \
//	STAMP_OWNER_KEY_FILE=/path/to/owner-key.hex \
//	go test -tags integration ./internal/chunkstore -run GatewayRoundTrip -v
//
// It requires a funded IMMUTABLE postage batch whose owner is the secp256k1 key
// in STAMP_OWNER_KEY_FILE (32-byte hex; a 0x prefix and surrounding whitespace
// are tolerated). Immutable batches are required because the issuer is built
// with immutableFlag=true, exactly as Bee does. Optional STAMP_BATCH_DEPTH
// (default 20) and STAMP_BUCKET_DEPTH (default 16).
package chunkstore

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/beeharness"
)

// stampStore is a minimal in-memory storage.Store for the postage stamper's
// StampItem bookkeeping. Bee's inmemstore would do, but it pulls
// github.com/armon/go-radix into go.mod, which this task must not change.
type stampStore struct {
	mu sync.Mutex
	m  map[string][]byte
}

func newStampStore() *stampStore { return &stampStore{m: map[string][]byte{}} }

func storeKey(k storage.Key) string { return k.Namespace() + "/" + k.ID() }

func (s *stampStore) Get(i storage.Item) error {
	s.mu.Lock()
	b, ok := s.m[storeKey(i)]
	s.mu.Unlock()
	if !ok {
		return storage.ErrNotFound
	}
	return i.Unmarshal(b)
}

func (s *stampStore) Put(i storage.Item) error {
	b, err := i.Marshal()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.m[storeKey(i)] = b
	s.mu.Unlock()
	return nil
}

func (s *stampStore) Has(k storage.Key) (bool, error) {
	s.mu.Lock()
	_, ok := s.m[storeKey(k)]
	s.mu.Unlock()
	return ok, nil
}

func (s *stampStore) GetSize(k storage.Key) (int, error) {
	s.mu.Lock()
	b, ok := s.m[storeKey(k)]
	s.mu.Unlock()
	if !ok {
		return 0, storage.ErrNotFound
	}
	return len(b), nil
}

func (s *stampStore) Count(k storage.Key) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := k.Namespace() + "/"
	n := 0
	for key := range s.m {
		if strings.HasPrefix(key, prefix) {
			n++
		}
	}
	return n, nil
}

func (s *stampStore) Delete(i storage.Item) error {
	s.mu.Lock()
	delete(s.m, storeKey(i))
	s.mu.Unlock()
	return nil
}

func (s *stampStore) Iterate(storage.Query, storage.IterateFn) error { return nil }

func (s *stampStore) Close() error { return nil }

var _ storage.Store = (*stampStore)(nil)

const (
	envBatchID      = "STAMP_BATCH_ID"
	envOwnerKeyFile = "STAMP_OWNER_KEY_FILE"
	envBatchDepth   = "STAMP_BATCH_DEPTH"
	envBucketDepth  = "STAMP_BUCKET_DEPTH"
)

// beeStampAdapter adapts Bee's two-address postage.Stamper to our Stamper. Bee
// signs addr (the gateway validates the signature against it) and keys its
// local StampItem slots by idAddr, which for a SOC is storage.IdentityAddress.
type beeStampAdapter struct {
	inner postage.Stamper
}

func (a beeStampAdapter) Stamp(_ context.Context, addr, idAddr swarm.Address) (swarm.Stamp, error) {
	return a.inner.Stamp(addr, idAddr)
}

func TestGatewayRoundTrip(t *testing.T) {
	var missing []string
	if os.Getenv(EnvGateways) == "" {
		missing = append(missing, EnvGateways)
	}
	if os.Getenv(envBatchID) == "" {
		missing = append(missing, envBatchID)
	}
	if os.Getenv(envOwnerKeyFile) == "" {
		missing = append(missing, envOwnerKeyFile)
	}
	if len(missing) > 0 {
		t.Skipf("integration: missing environment variable(s): %s", strings.Join(missing, ", "))
	}

	gateways, err := GatewaysFromEnv()
	if err != nil {
		t.Fatalf("%s: %s", EnvGateways, redact(err.Error()))
	}
	batchID, err := parseHex32(os.Getenv(envBatchID))
	if err != nil {
		t.Fatalf("%s: %v", envBatchID, err)
	}
	key, err := loadOwnerKey(os.Getenv(envOwnerKeyFile))
	if err != nil {
		t.Fatalf("%s: %v", envOwnerKeyFile, err)
	}
	batchDepth := parseDepth(t, envBatchDepth, 20)
	bucketDepth := parseDepth(t, envBucketDepth, 16)
	if bucketDepth >= batchDepth {
		t.Fatalf("bucket depth %d must be smaller than batch depth %d", bucketDepth, batchDepth)
	}

	issuer := postage.NewStampIssuer("chunkstore-integration", "integration", batchID, new(big.Int), batchDepth, bucketDepth, 0, true)
	signer := crypto.NewDefaultSigner(key)
	stamper := beeStampAdapter{inner: postage.NewStamper(newStampStore(), issuer, signer)}

	gws := NewGateways(gateways, Config{})
	putter := NewStampingPutter(gws, stamper)
	ctx := context.Background()

	// Three random content-addressed chunks.
	chunks := make([]swarm.Chunk, 0, 4)
	for i := 0; i < 3; i++ {
		ch, err := cac.New(randomBytes(t, 256))
		if err != nil {
			t.Fatalf("cac %d: %v", i, err)
		}
		chunks = append(chunks, ch)
	}

	// One signed single-owner chunk owned by the same key.
	wrapped, err := cac.New(randomBytes(t, 128))
	if err != nil {
		t.Fatalf("soc wrapped chunk: %v", err)
	}
	sch, err := soc.New(soc.ID(randomBytes(t, swarm.HashSize)), wrapped).Sign(signer)
	if err != nil {
		t.Fatalf("soc sign: %v", err)
	}
	chunks = append(chunks, sch)

	for i, ch := range chunks {
		if err := putter.Put(ctx, ch); err != nil {
			t.Fatalf("gateway round trip: put chunk %d: %s", i, redact(err.Error()))
		}
		got, err := gws.Get(ctx, ch.Address())
		if err != nil {
			t.Fatalf("gateway round trip: get chunk %d: %s", i, redact(err.Error()))
		}
		if !got.Address().Equal(ch.Address()) {
			t.Fatalf("chunk %d: address = %s, want %s", i, got.Address(), ch.Address())
		}
		if !bytes.Equal(got.Data(), ch.Data()) {
			t.Fatalf("chunk %d: returned %d bytes, want %d", i, len(got.Data()), len(ch.Data()))
		}
	}

	// Two revisions of one SOC identity: same owner and id, different payloads.
	// Bee signs the chunk address but keys slots by the identity address, so
	// the two stamps must land in different slots. A second revision may be
	// rejected by the gateway as already existing, so put only the first; the
	// identity check is on the stamps themselves.
	socID := randomBytes(t, swarm.HashSize)
	rev1 := signedSOCWith(t, signer, socID, randomBytes(t, 128))
	rev2 := signedSOCWith(t, signer, socID, randomBytes(t, 128))
	id1, err := storage.IdentityAddress(rev1)
	if err != nil {
		t.Fatalf("identity address revision 1: %s", redact(err.Error()))
	}
	id2, err := storage.IdentityAddress(rev2)
	if err != nil {
		t.Fatalf("identity address revision 2: %s", redact(err.Error()))
	}
	if id1.Equal(id2) {
		t.Fatal("precondition: revisions share an identity address")
	}
	st1, err := stamper.Stamp(ctx, rev1.Address(), id1)
	if err != nil {
		t.Fatalf("stamp revision 1: %s", redact(err.Error()))
	}
	st2, err := stamper.Stamp(ctx, rev2.Address(), id2)
	if err != nil {
		t.Fatalf("stamp revision 2: %s", redact(err.Error()))
	}
	if bytes.Equal(st1.Index(), st2.Index()) {
		t.Fatalf("revision stamps share index %x; identity address is not the slot key", st1.Index())
	}
	if err := putter.Put(ctx, rev1); err != nil {
		t.Fatalf("gateway round trip: put SOC revision 1: %s", redact(err.Error()))
	}

	absent, err := cac.New(randomBytes(t, 64))
	if err != nil {
		t.Fatalf("absent chunk: %v", err)
	}
	if _, err := gws.Get(ctx, absent.Address()); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("get unwritten address: want storage.ErrNotFound, got %s", redact(err.Error()))
	}
}

// TestHarnessGatewayRoundTrip runs the same production path as
// TestGatewayRoundTrip -- real postage.Stamper, NewGateways, NewStampingPutter
// -- against the in-process Bee harness instead of a funded gateway. It needs
// no network, secrets, or postage batch, so it is the local counterpart to the
// real-gateway opt-in test and carries no Bee economics claims.
func TestHarnessGatewayRoundTrip(t *testing.T) {
	key, err := crypto.DecodeSecp256k1PrivateKey(bytes.Repeat([]byte{0x5a}, 32))
	if err != nil {
		t.Fatalf("decode secp256k1 key: %v", err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("owner address: %v", err)
	}
	var batchID [32]byte
	for i := range batchID {
		batchID[i] = byte(i + 1)
	}
	h := beeharness.New(beeharness.Options{
		BatchID:    batchID,
		BatchOwner: common.BytesToAddress(owner),
	})
	defer h.Close()

	signer := crypto.NewDefaultSigner(key)
	issuer := postage.NewStampIssuer("harness-integration", "integration", batchID[:], new(big.Int), 20, 16, 0, true)
	stamper := beeStampAdapter{inner: postage.NewStamper(newStampStore(), issuer, signer)}

	gws := NewGateways([]*Gateway{NewGateway(h.URL(), nil)}, Config{})
	putter := NewStampingPutter(gws, stamper)
	ctx := context.Background()

	// Content-addressed chunk.
	ch, err := cac.New(randomBytes(t, 256))
	if err != nil {
		t.Fatalf("cac: %v", err)
	}
	if err := putter.Put(ctx, ch); err != nil {
		t.Fatalf("put CAC through harness: %v", err)
	}
	got, err := gws.Get(ctx, ch.Address())
	if err != nil {
		t.Fatalf("get CAC through harness: %v", err)
	}
	if !got.Address().Equal(ch.Address()) || !bytes.Equal(got.Data(), ch.Data()) {
		t.Fatal("CAC round trip through harness returned a different chunk")
	}

	// Signed single-owner chunk.
	wrapped, err := cac.New(randomBytes(t, 128))
	if err != nil {
		t.Fatalf("soc wrapped chunk: %v", err)
	}
	sch, err := soc.New(soc.ID(randomBytes(t, swarm.HashSize)), wrapped).Sign(signer)
	if err != nil {
		t.Fatalf("soc sign: %v", err)
	}
	if err := putter.Put(ctx, sch); err != nil {
		t.Fatalf("put SOC through harness: %v", err)
	}
	socGot, err := gws.Get(ctx, sch.Address())
	if err != nil {
		t.Fatalf("get SOC through harness: %v", err)
	}
	if !socGot.Address().Equal(sch.Address()) || !soc.Valid(socGot) {
		t.Fatal("SOC round trip through harness returned a different chunk")
	}

	for i, r := range h.Requests() {
		if r.Method != http.MethodPost {
			continue
		}
		if r.DeferredUpload != "false" {
			t.Fatalf("write %d (%s %s) deferred upload = %q, want false", i, r.Method, r.Path, r.DeferredUpload)
		}
	}
}

// signedSOCWith builds a signed SOC for a fixed owner key and id.
func signedSOCWith(t *testing.T, signer crypto.Signer, id, payload []byte) swarm.Chunk {
	t.Helper()
	wrapped, err := cac.New(payload)
	if err != nil {
		t.Fatalf("soc wrapped chunk: %v", err)
	}
	sch, err := soc.New(soc.ID(id), wrapped).Sign(signer)
	if err != nil {
		t.Fatalf("soc sign: %v", err)
	}
	return sch
}

// redactURL matches anything that looks like a gateway URL in diagnostics.
var redactURL = regexp.MustCompile(`https?://\S+`)

// redact replaces URL-like substrings so gateway error text never leaks a URL.
func redact(s string) string { return redactURL.ReplaceAllString(s, "<url>") }

// randomBytes returns n cryptographically random bytes.
func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random bytes: %v", err)
	}
	return b
}

// parseHex32 decodes exactly 32 bytes of hex, tolerating whitespace and 0x.
// The error never embeds the value.
func parseHex32(s string) ([]byte, error) {
	b, err := decodeHex(s)
	if err != nil {
		return nil, errors.New("must be 32 bytes of hex")
	}
	if len(b) != 32 {
		return nil, fmt.Errorf("must be 32 bytes, got %d", len(b))
	}
	return b, nil
}

// loadOwnerKey reads a 32-byte secp256k1 private key from a hex file. The error
// never echoes the file path contents.
func loadOwnerKey(path string) (*ecdsa.PrivateKey, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, errors.New("cannot stat key file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("owner key file is group/world-accessible; chmod 600 it")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("cannot read key file")
	}
	b, err := decodeHex(string(raw))
	if err != nil {
		return nil, errors.New("key file is not valid hex")
	}
	key, err := crypto.DecodeSecp256k1PrivateKey(b)
	if err != nil {
		return nil, errors.New("key is not a valid 32-byte secp256k1 key")
	}
	return key, nil
}

func decodeHex(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "0x")
	s = strings.TrimPrefix(s, "0X")
	return hex.DecodeString(s)
}

func parseDepth(t *testing.T, name string, def uint8) uint8 {
	t.Helper()
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 8)
	if err != nil {
		t.Fatalf("%s: must be an integer in [0,255]", name)
	}
	return uint8(n)
}
